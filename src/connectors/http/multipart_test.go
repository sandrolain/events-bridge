package main

import (
	"bytes"
	"mime/multipart"
	"strings"
	"testing"

	"github.com/valyala/fasthttp"
)

func multipartRequest(t *testing.T, names ...string) *fasthttp.Request {
	t.Helper()
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	for i, name := range names {
		part, err := writer.CreateFormFile("files", name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := part.Write([]byte{byte(i), 0xff}); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	req := new(fasthttp.Request)
	req.Header.SetContentType(writer.FormDataContentType())
	req.SetBody(body.Bytes())
	return req
}

func TestExtractMultipartFiles(t *testing.T) {
	req := multipartRequest(t, "reports/result.bin")
	files, err := extractMultipartFiles(req, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].Path != "result.bin" || !bytes.Equal(files[0].Data, []byte{0, 0xff}) {
		t.Fatalf("files = %+v, want sanitized basename and exact bytes", files)
	}
}

func TestExtractMultipartFilesRejectsUnsafeNamesAndOversize(t *testing.T) {
	for _, name := range []string{"../outside", "/absolute", "nested/../../outside"} {
		req := multipartRequest(t, name)
		files, err := extractMultipartFiles(req, 1024)
		if err != nil || len(files) != 1 || strings.Contains(files[0].Path, "..") || strings.HasPrefix(files[0].Path, "/") {
			t.Errorf("filename %q produced unsafe files=%+v, err=%v", name, files, err)
		}
	}
	req := multipartRequest(t, "duplicate", "duplicate")
	if _, err := extractMultipartFiles(req, 1024); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("duplicate error = %v", err)
	}
	req = multipartRequest(t, "large")
	if _, err := extractMultipartFiles(req, 1); err == nil {
		t.Fatal("accepted file larger than request limit")
	}
}
