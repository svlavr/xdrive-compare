package xdrive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"testing"
	"testing/synctest"
	"time"

	xerrors "github.com/xtls/xray-core/common/errors"
)

func withUploadClock(t *testing.T, run func(*testing.T)) {
	t.Helper()
	// The package logger drains a process-wide channel. Start its worker on
	// the real clock before requests inside the virtual-time test log events.
	xerrors.LogDebug(t.Context(), "testing bounded resumable initiation")
	synctest.Test(t, run)
}

func TestBoundedResumableInitiation(t *testing.T) {
	for _, name := range []string{"deadline_then_success", "two_deadlines", "parent_cancel", "parent_deadline", "bad_location", "transport_timeout", "permission", "quota", "deadline_then_quota"} {
		t.Run(name, func(t *testing.T) {
			withUploadClock(t, func(t *testing.T) {
				s := shortFixture(t, "stock").store
				mark := []byte(`{"description":"data:188","mimeType":"application/x-xdrive-data-188-10"}`)
				data := []byte("0123456789")
				typ := rawMediaType(dataTag(188), int64(len(data)))
				const id = "slot88"
				session := uploadURL + "/" + id + "?uploadType=resumable&upload_id=fixture"
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if name == "parent_deadline" {
					var stop context.CancelFunc
					ctx, stop = context.WithTimeout(ctx, 2*time.Second)
					defer stop()
				}
				var inits, puts int
				active := false
				s.clients[mediaLane] = &http.Client{Transport: shortTransport(func(r *http.Request) (*http.Response, error) {
					d, ok := r.Context().Deadline()
					want := driveUploadAttemptTimeout
					if name == "parent_deadline" {
						want = 2 * time.Second
					}
					if !ok || d.Sub(time.Now()) != want {
						t.Fatalf("physical request %s deadline %v, want %v", r.Method, d.Sub(time.Now()), want)
					}
					b, err := io.ReadAll(r.Body)
					if err != nil {
						return nil, err
					}
					switch r.Method {
					case http.MethodPatch:
						if active || puts != 0 {
							t.Fatal("overlapping or post-DATA INIT")
						}
						active = true
						defer func() { active = false }()
						inits++
						if inits > 2 || r.URL.Path != "/upload/drive/v3/files/"+id || r.URL.Query().Get("uploadType") != "resumable" ||
							r.URL.Query().Has("upload_id") || r.Header.Get("X-Upload-Content-Type") != typ ||
							r.Header.Get("X-Upload-Content-Length") != "10" || !bytes.Equal(b, mark) {
							t.Fatal("wrong INIT", inits)
						}
						resp := shortResponse(200, "application/json", "")
						resp.Header.Set("Location", session)
						switch {
						case name == "parent_cancel":
							cancel()
							<-r.Context().Done()
							return nil, r.Context().Err()
						case name == "parent_deadline" || name == "two_deadlines" || inits == 1 && (name == "deadline_then_success" || name == "deadline_then_quota"):
							<-r.Context().Done()
							return nil, r.Context().Err()
						case name == "bad_location":
							resp.Header.Set("Location", "https://invalid.example/upload/fixture")
						case name == "transport_timeout":
							return nil, context.DeadlineExceeded // HTTP client's unrelated deadline.
						case name == "permission":
							return shortResponse(403, "application/json", "{}"), nil
						case name == "quota" || name == "deadline_then_quota":
							resp = shortResponse(503, "application/json", "{}")
							resp.Header.Set("Retry-After", "1")
						}
						return resp, nil
					case http.MethodPut:
						puts++
						if name != "deadline_then_success" || r.URL.String() != session || inits != 2 || puts != 1 || !bytes.Equal(b, data) || r.Header.Get("Content-Range") != "bytes 0-9/10" {
							t.Fatal("unexpected media or session", inits, puts)
						}
						return shortResponse(200, "application/json", `{"id":"slot88"}`), nil
					}
					t.Fatal("unexpected request method")
					return nil, nil
				})}
				got, err := s.commitResumableUpdate(ctx, id, typ, mark, data)
				expected := 1
				if name == "two_deadlines" || name == "deadline_then_success" || name == "deadline_then_quota" {
					expected = 2
				}
				if inits != expected {
					t.Fatal("physical INIT count", inits, expected)
				}
				if name == "deadline_then_success" {
					if got != id || err != nil || puts != 1 {
						t.Fatal(got, err, puts)
					}
					return
				}
				if got != "" || err == nil || puts != 0 {
					t.Fatal(got, err, puts)
				}
				switch name {
				case "two_deadlines":
					if !errors.Is(err, errUploadInitDeadline) || ctx.Err() != nil {
						t.Fatal(err)
					}
				case "parent_deadline", "transport_timeout":
					if !errors.Is(err, context.DeadlineExceeded) || errors.Is(err, errUploadInitDeadline) {
						t.Fatal(err)
					}
				case "parent_cancel":
					if !errors.Is(err, context.Canceled) {
						t.Fatal(err)
					}
				case "bad_location":
					if !errors.Is(err, errDriveScope) {
						t.Fatal(err)
					}
				case "quota", "deadline_then_quota":
					if !s.cooling() {
						t.Fatal("native quota feedback lost")
					}
				}
			})
		})
	}
}
func TestBoundedInitKeepsChosenSessionForStatusAndSuffix(t *testing.T) {
	withUploadClock(t, func(t *testing.T) {
		s := shortFixture(t, "stock").store
		const id = "slot88"
		session := uploadURL + "/" + id + "?upload_id=selected"
		var inits, puts int
		s.clients[mediaLane] = &http.Client{Transport: shortTransport(func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPatch {
				inits++
				if inits == 1 {
					<-r.Context().Done()
					return nil, r.Context().Err()
				}
				resp := shortResponse(200, "application/json", "")
				resp.Header.Set("Location", session)
				return resp, nil
			}
			puts++
			if r.Method != http.MethodPut || r.URL.String() != session {
				t.Fatal("session changed during recovery")
			}
			var b []byte
			if r.Body != nil {
				b, _ = io.ReadAll(r.Body)
			}
			rng := r.Header.Get("Content-Range")
			switch puts {
			case 1:
				if rng != "bytes 0-5/6" || string(b) != "abcdef" {
					t.Fatal(rng, string(b))
				}
				return nil, io.ErrUnexpectedEOF
			case 2:
				if rng != "bytes */6" || len(b) != 0 {
					t.Fatal("missing offset probe", rng, string(b))
				}
				resp := shortResponse(308, "application/json", "")
				resp.Header.Set("Range", "bytes=0-2")
				return resp, nil
			case 3:
				if rng != "bytes 3-5/6" || string(b) != "def" {
					t.Fatal("wrong suffix", rng, string(b))
				}
				return shortResponse(200, "application/json", `{"id":"slot88"}`), nil
			}
			return nil, errors.New("extra session request")
		})}
		got, err := s.commitResumableUpdate(t.Context(), id, "application/octet-stream", []byte("{}"), []byte("abcdef"))
		if err != nil || got != id || inits != 2 || puts != 3 {
			t.Fatal(got, err, inits, puts)
		}
	})
}

func TestBoundedInitPreservesCommittedGenerationReadback(t *testing.T) {
	s := shortFixture(t, "joint")
	slot := s.slot(serverBank, 188)
	if err := slot.identify("slot88", true); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, driveUploadMinSize)
	var inits, puts, gets int
	s.store.clients[mediaLane] = &http.Client{Transport: shortTransport(func(r *http.Request) (*http.Response, error) {
		if r.Method == http.MethodPatch {
			inits++
			resp := shortResponse(200, "application/json", "")
			resp.Header.Set("Location", uploadURL+"/slot88?upload_id=selected")
			return resp, nil
		}
		puts++
		if puts == 1 {
			return nil, io.ErrUnexpectedEOF
		}
		if r.Header.Get("Content-Range") != fmt.Sprintf("bytes */%d", len(data)) {
			t.Fatal("expected same session status probe")
		}
		return shortResponse(404, "application/json", "{}"), nil
	})}
	s.store.clients[metadataLane] = &http.Client{Transport: shortTransport(func(r *http.Request) (*http.Response, error) {
		gets++
		if r.Method != http.MethodGet || r.URL.Path != "/drive/v3/files/slot88" {
			t.Fatal("missing exact file readback")
		}
		f := driveFile{ID: "slot88", Name: slot.key, Parents: []string{"folder"}, Size: int64(len(data)), Description: dataTag(188), MimeType: rawMediaType(dataTag(188), int64(len(data)))}
		b, _ := json.Marshal(f)
		return shortResponse(200, "application/json", string(b)), nil
	})}
	if err := s.put(t.Context(), slot, 188, "upload", data, ""); err != nil || inits != 1 || puts != 2 || gets != 1 {
		t.Fatal(err, inits, puts, gets)
	}
}
