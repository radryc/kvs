package digest

import (
	"encoding/hex"
	"testing"
)

func TestContentHash(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		content []byte
		want    string
	}{
		{
			name:    "empty",
			content: nil,
			want:    "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
		},
		{
			name:    "hello",
			content: []byte("hello"),
			want:    "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824",
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := ContentHash(tt.content); got != tt.want {
				t.Fatalf("ContentHash(%q) = %q, want %q", tt.content, got, tt.want)
			}
		})
	}
}

func TestContentHashIsDeterministicAndHexEncoded(t *testing.T) {
	t.Parallel()

	content := []byte("the quick brown fox jumps over the lazy dog")
	first := ContentHash(content)
	second := ContentHash(content)

	if first != second {
		t.Fatalf("ContentHash not deterministic: %q != %q", first, second)
	}
	if len(first) != 64 {
		t.Fatalf("expected 64 hex characters, got %d", len(first))
	}
	if _, err := hex.DecodeString(first); err != nil {
		t.Fatalf("hash is not valid hex: %v", err)
	}
}

func TestContentHashDistinguishesContent(t *testing.T) {
	t.Parallel()

	if ContentHash([]byte("a")) == ContentHash([]byte("b")) {
		t.Fatal("expected different hashes for different content")
	}
}
