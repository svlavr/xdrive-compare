package xdrive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestDriveResumableUpdate(t *testing.T) {
	for _, test := range []struct {
		name, location             string
		loseBefore, loseAfter      bool
		badRange, expired, wrongID bool
		wantSuccess                bool
		wantWrites, wantProbes     int
		wantCommits                int
	}{
		{name: "clean commit", wantSuccess: true, wantWrites: 1, wantCommits: 1},
		{name: "lost before commit", loseBefore: true, wantSuccess: true, wantWrites: 2, wantProbes: 1, wantCommits: 1},
		{name: "lost after commit", loseAfter: true, wantSuccess: true, wantWrites: 1, wantProbes: 1, wantCommits: 1},
		{name: "invalid range", loseBefore: true, badRange: true, wantWrites: 1, wantProbes: 1},
		{name: "expired session", loseBefore: true, expired: true, wantWrites: 1, wantProbes: 1},
		{name: "wrong completion ID", loseAfter: true, wrongID: true, wantWrites: 1, wantProbes: 1, wantCommits: 1},
		{name: "foreign host", location: "https://www.googleapis.com.invalid/upload/drive/v3/files/fixture_slot?upload_id=secret"},
		{name: "foreign slot", location: uploadURL + "/foreign_slot?upload_id=secret"},
		{name: "plaintext location", location: "http://www.googleapis.com/upload/drive/v3/files/fixture_slot?upload_id=secret"},
	} {
		t.Run(test.name, func(t *testing.T) {
			const id = "fixture_slot"
			const description = "data:305"
			payload := bytes.Repeat([]byte{1, 2, 3, 4}, 128<<10)
			mediaType := rawMediaType(description, int64(len(payload)))
			session := uploadURL + "/" + id + "?uploadType=resumable&upload_id=secret"
			location := session
			if test.location != "" {
				location = test.location
			}
			var starts, writes, probes, commits int
			var stored []byte
			transport := setupRoundTripper(func(req *http.Request) (*http.Response, error) {
				if req.URL.Host != "www.googleapis.com" || req.URL.Path != "/upload/drive/v3/files/"+id || req.URL.Scheme != "https" {
					t.Fatalf("unexpected Drive endpoint: %s", req.URL.Host+req.URL.Path)
				}
				if req.Header.Get("Authorization") != "Bearer fixture" {
					t.Fatal("resumable request did not use authenticated admission")
				}
				if req.Method == http.MethodPatch {
					starts++
					var meta driveFile
					if err := json.NewDecoder(req.Body).Decode(&meta); err != nil {
						t.Fatal(err)
					}
					if req.URL.Query().Get("uploadType") != "resumable" || meta.Description != description || meta.MimeType != mediaType ||
						req.Header.Get("X-Upload-Content-Length") != fmt.Sprint(len(payload)) || req.Header.Get("X-Upload-Content-Type") != mediaType {
						t.Fatalf("unexpected resumable init for %+v", meta)
					}
					resp := setupResponse(http.StatusOK, "")
					resp.Header.Set("Location", location)
					return resp, nil
				}
				if req.Method != http.MethodPut || req.URL.String() != session {
					t.Fatal("request left the original upload session")
				}
				complete := func() *http.Response {
					replyID := id
					if test.wrongID {
						replyID = "other"
					}
					return setupResponse(http.StatusOK, fmt.Sprintf(`{"id":%q}`, replyID))
				}
				if req.Header.Get("Content-Range") == fmt.Sprintf("bytes */%d", len(payload)) {
					probes++
					if req.ContentLength != 0 {
						t.Fatal("status probe sent a payload")
					}
					if test.expired {
						return setupResponse(http.StatusNotFound, session), nil
					}
					if commits != 0 {
						return complete(), nil
					}
					resp := setupResponse(http.StatusPermanentRedirect, "")
					if test.badRange {
						resp.Header.Set("Range", "bytes=1-123")
					} else {
						resp.Header.Set("Range", fmt.Sprintf("bytes=0-%d", len(stored)-1))
					}
					return resp, nil
				}
				writes++
				wantRange := fmt.Sprintf("bytes %d-%d/%d", len(stored), len(payload)-1, len(payload))
				if req.Header.Get("Content-Range") != wantRange || req.ContentLength != int64(len(payload)-len(stored)) {
					t.Fatalf("unexpected suffix request at %d: range %q, length %d", len(stored), req.Header.Get("Content-Range"), req.ContentLength)
				}
				data, err := io.ReadAll(req.Body)
				if err != nil || !bytes.Equal(data, payload[len(stored):]) {
					t.Fatalf("suffix differs from the publication at offset %d: %v", len(stored), err)
				}
				if writes == 1 && test.loseBefore {
					stored = append(stored, data[:256<<10+17]...)
					return nil, io.EOF
				}
				stored = append(stored, data...)
				commits++
				if writes == 1 && test.loseAfter {
					return nil, io.EOF
				}
				return complete(), nil
			})
			s := setupTestDrive(transport)
			s.clients[mediaLane] = &http.Client{Transport: transport, CheckRedirect: driveRedirect}
			got, err := s.commitFile(t.Context(), id, driveFile{Description: description}, payload, nil, nil)
			if starts != 1 || writes != test.wantWrites || probes != test.wantProbes || commits != test.wantCommits {
				t.Fatalf("init=%d writes=%d probes=%d commits=%d", starts, writes, probes, commits)
			}
			if test.wantSuccess && (err != nil || got != id || !bytes.Equal(stored, payload)) {
				t.Fatalf("publication completion mismatch: id=%q err=%v committed=%d bytes", got, err, len(stored))
			}
			if !test.wantSuccess && (err == nil || got != "" || strings.Contains(err.Error(), "secret")) {
				t.Fatalf("invalid state accepted, or session URI exposed: id=%q err=%v", got, err)
			}
		})
	}
}

func TestDriveResumableUpdateLeavesOtherMutationsMultipart(t *testing.T) {
	for _, test := range []struct {
		name, id, description, fileName, method string
		size                                    int
	}{
		{name: "small data", id: "fixture_slot", description: "data:1", method: http.MethodPatch, size: driveUploadMinSize - 1},
		{name: "first file", description: "data:0", fileName: "stream", method: http.MethodPost, size: driveUploadMinSize},
		{name: "receipt", id: "fixture_slot", description: "read:4", method: http.MethodPatch, size: driveUploadMinSize},
	} {
		t.Run(test.name, func(t *testing.T) {
			requests := 0
			transport := setupRoundTripper(func(req *http.Request) (*http.Response, error) {
				requests++
				if req.Method != test.method || req.URL.Query().Get("uploadType") != "multipart" ||
					!strings.HasPrefix(req.Header.Get("Content-Type"), "multipart/related;") {
					t.Fatal("ordinary mutation took the resumable path")
				}
				return setupResponse(http.StatusOK, `{"id":"fixture_slot"}`), nil
			})
			s := setupTestDrive(transport)
			s.clients[mediaLane] = &http.Client{Transport: transport}
			got, err := s.commitFile(t.Context(), test.id, driveFile{Description: test.description, Name: test.fileName}, make([]byte, test.size), nil, nil)
			if err != nil || got != "fixture_slot" || requests != 1 {
				t.Fatalf("ordinary mutation result: id=%q err=%v requests=%d", got, err, requests)
			}
		})
	}
}

func TestDriveResumableUpdateStartsTimeoutAfterAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const id = "fixture_slot"
		var requests int
		coolUntil := time.Now().Add(driveUploadAttemptTimeout + time.Second)
		transport := setupRoundTripper(func(req *http.Request) (*http.Response, error) {
			requests++
			if time.Now().Before(coolUntil) {
				t.Fatal("upload bypassed quota hold")
			}
			if deadline, ok := req.Context().Deadline(); !ok || deadline.Sub(time.Now()) != driveUploadAttemptTimeout {
				t.Fatal("upload did not get a fresh request deadline after admission")
			}
			if req.Method == http.MethodPatch {
				resp := setupResponse(http.StatusOK, "")
				resp.Header.Set("Location", uploadURL+"/"+id+"?upload_id=fixture")
				return resp, nil
			}
			return setupResponse(http.StatusOK, `{"id":"fixture_slot"}`), nil
		})
		s := setupTestDrive(transport)
		s.coolUntil = coolUntil
		s.clients[mediaLane] = &http.Client{Transport: transport}
		if got, err := s.commitFile(t.Context(), id, driveFile{Description: "data:1"}, make([]byte, driveUploadMinSize), nil, nil); err != nil || got != id || requests != 2 {
			t.Fatalf("resumable request after quota wait: id=%q err=%v requests=%d", got, err, requests)
		}
	})
}

func TestDriveResumableUpdateCanceledPayloadDoesNotProbe(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	const id = "fixture_slot"
	var requests int
	transport := setupRoundTripper(func(req *http.Request) (*http.Response, error) {
		requests++
		if req.Method == http.MethodPatch {
			resp := setupResponse(http.StatusOK, "")
			resp.Header.Set("Location", uploadURL+"/"+id+"?upload_id=secret")
			return resp, nil
		}
		cancel()
		return nil, req.Context().Err()
	})
	s := setupTestDrive(transport)
	s.clients[mediaLane] = &http.Client{Transport: transport}
	got, err := s.commitFile(ctx, id, driveFile{Description: "data:1"}, make([]byte, driveUploadMinSize), nil, nil)
	if got != "" || !errors.Is(err, context.Canceled) || strings.Contains(err.Error(), "secret") || requests != 2 {
		t.Fatalf("unexpected cancellation: id=%q err=%v requests=%d", got, err, requests)
	}
}
