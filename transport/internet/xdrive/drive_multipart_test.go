package xdrive

import (
	"bytes"
	"crypto/rand"
	"io"
	"mime"
	"slices"
	"testing"
)

func contiguousMultipart(metadata, data []byte, boundary string) []byte {
	return slices.Concat(
		[]byte("--"+boundary+"\r\nContent-Type: application/json; charset=UTF-8\r\n\r\n"), metadata,
		[]byte("\r\n--"+boundary+"\r\nContent-Type: application/octet-stream\r\n\r\n"),
		data, []byte("\r\n--"+boundary+"--\r\n"),
	)
}

func TestDriveMultipartBody(t *testing.T) {
	metadata := []byte(`{"description":"READ:17"}`)
	payload := []byte("\x00\xff\r\n--existing-boundary\r\n\x00")
	body, typ := multipartBody(metadata, payload)
	mediaType, params, err := mime.ParseMediaType(typ)
	if err != nil || mediaType != "multipart/related" || params["boundary"] == "" {
		t.Fatalf("invalid multipart Content-Type %q: %v", typ, err)
	}
	want := contiguousMultipart(metadata, payload, params["boundary"])
	for attempt := 0; attempt < 2; attempt++ {
		reader, length := driveBodyReader(body)
		head := make([]byte, 7)
		if _, err := io.ReadFull(reader, head); err != nil {
			t.Fatal(err)
		}
		tail, err := io.ReadAll(reader)
		if err != nil || length != int64(len(want)) || !bytes.Equal(append(head, tail...), want) {
			t.Fatalf("attempt %d: body/length mismatch, length %d, read error %v", attempt, length, err)
		}
	}
}

func BenchmarkDriveMultipartBody(b *testing.B) {
	metadata := []byte(`{"description":"D:17"}`)
	payload := make([]byte, 2<<20)
	if _, err := rand.Read(payload); err != nil {
		b.Fatal(err)
	}

	b.Run("baseline-contiguous", func(b *testing.B) {
		b.SetBytes(int64(len(payload)))
		b.ReportAllocs()
		for b.Loop() {
			var wire []byte
			for {
				boundary := rand.Text()
				wire = contiguousMultipart(metadata, payload, boundary)
				if bytes.Count(wire, []byte(boundary)) == 3 {
					break
				}
			}
			if _, err := io.Copy(io.Discard, bytes.NewReader(wire)); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("candidate-segmented", func(b *testing.B) {
		b.SetBytes(int64(len(payload)))
		b.ReportAllocs()
		for b.Loop() {
			parts, _ := multipartBody(metadata, payload)
			reader, expected := driveBodyReader(parts)
			if actual, err := io.Copy(io.Discard, reader); err != nil || actual != expected {
				b.Fatalf("length %d, want %d: %v", actual, expected, err)
			}
		}
	})
}
