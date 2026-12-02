package grpcserver

import (
	"io"
	"log/slog"
	"testing"

	"google.golang.org/grpc"
)

func discardLogger() *slog.Logger { return slog.New(slog.NewJSONHandler(io.Discard, nil)) }

func TestNewWithAuthRequiresToken(t *testing.T) {
	store := newLocalStore(t)
	t.Setenv("KVS_AUTH_TOKEN", "")

	if _, _, err := NewWithAuth(store, Config{}); err == nil {
		t.Fatal("NewWithAuth accepted an empty token")
	}
	if _, _, err := NewWithAuthAndTLS(store, Config{}); err == nil {
		t.Fatal("NewWithAuthAndTLS accepted an empty token")
	}
}

func TestNewWithAuthAndTLSTLSError(t *testing.T) {
	store := newLocalStore(t)
	t.Setenv("STRATA_TLS_MODE", "bogus")
	if _, _, err := NewWithAuthAndTLS(store, Config{AuthToken: "token"}); err == nil {
		t.Fatal("NewWithAuthAndTLS accepted an invalid TLS mode")
	}
}

func TestRegisterIgnoresNilInputs(t *testing.T) {
	server := grpc.NewServer()
	defer server.Stop()
	store := newLocalStore(t)

	Register(nil, store, Config{})
	Register(server, nil, Config{})
	Register(server, store, Config{AuditLogger: discardLogger()})
}
