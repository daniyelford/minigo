package storage

import (
	"errors"
	"strings"
	"testing"
)

func TestValidateKey(t *testing.T) {
	tests := []struct {
		name    string
		key     string
		wantErr bool
	}{
		{name: "valid key", key: "documents/report.pdf"},
		{name: "nested key", key: "audio/calls/2026/file.wav"},
		{name: "percent character", key: "files/100%/recording.wav"},
		{name: "question mark", key: "files/question?answer.wav"},
		{name: "hash character", key: "files/archive#1.wav"},
		{name: "encoded slash text", key: "files/%2F/report.wav"},

		{name: "empty key", key: "", wantErr: true},
		{name: "key too long", key: strings.Repeat("a", 1025), wantErr: true},
		{name: "maximum length key", key: strings.Repeat("a", 1024)},
		{name: "null byte", key: "documents/report\x00.pdf", wantErr: true},
		{name: "invalid UTF-8", key: string([]byte{0xff, 0xfe}), wantErr: true},

		{name: "path traversal", key: "../documents/report.pdf", wantErr: true},
		{name: "nested path traversal", key: "folder/../../secret.txt", wantErr: true},
		{name: "current directory segment", key: "folder/./report.txt", wantErr: true},
		{name: "absolute path", key: "/documents/report.pdf", wantErr: true},
		{name: "backslash", key: "folder\\report.pdf", wantErr: true},

		{name: "unicode key", key: "\u0641\u0627\u06cc\u0644/\u06af\u0632\u0627\u0631\u0634.pdf"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := ValidateKey(tt.key)

			if tt.wantErr {
				if !errors.Is(err, ErrInvalidKey) {
					t.Fatalf("expected ErrInvalidKey, got %v", err)
				}
				return
			}

			if err != nil {
				t.Fatalf("expected no error, got %v", err)
			}
		})
	}
}
