package grpcapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	kvsv1 "github.com/radryc/kvs/api/proto/kvs/v1"
	"github.com/radryc/kvs/internal/store/local"
	"github.com/radryc/kvs/pkg/kvsapi"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// stubStore embeds the kvsapi.Store interface so individual methods can be
// overridden. Calling an unoverridden method panics, which is fine because the
// tests only exercise the configured paths.
type stubStore struct {
	kvsapi.Store
	readFile    func(context.Context, string) ([]byte, error)
	stat        func(context.Context, string) (kvsapi.FileInfo, error)
	listDir     func(context.Context, string) ([]kvsapi.DirEntry, error)
	watch       func(context.Context, []string) (<-chan kvsapi.ChangeEvent, error)
	upsert      func(context.Context, kvsapi.MutationBatch) (kvsapi.BatchRevision, error)
	deletePaths func(context.Context, kvsapi.DeleteBatch) (kvsapi.BatchRevision, error)
	listVers    func(context.Context, string) ([]kvsapi.FileVersion, error)
	getVersion  func(context.Context, string, string) (kvsapi.VersionedFile, error)
}

func (s *stubStore) ReadFile(ctx context.Context, path string) ([]byte, error) {
	if s.readFile == nil {
		return nil, errors.New("stub: ReadFile not configured")
	}
	return s.readFile(ctx, path)
}

func (s *stubStore) Stat(ctx context.Context, path string) (kvsapi.FileInfo, error) {
	if s.stat == nil {
		return kvsapi.FileInfo{}, errors.New("stub: Stat not configured")
	}
	return s.stat(ctx, path)
}

func (s *stubStore) ListDir(ctx context.Context, path string) ([]kvsapi.DirEntry, error) {
	if s.listDir == nil {
		return nil, errors.New("stub: ListDir not configured")
	}
	return s.listDir(ctx, path)
}

func (s *stubStore) Watch(ctx context.Context, prefixes []string) (<-chan kvsapi.ChangeEvent, error) {
	if s.watch == nil {
		return nil, errors.New("stub: Watch not configured")
	}
	return s.watch(ctx, prefixes)
}

func (s *stubStore) UpsertFiles(ctx context.Context, batch kvsapi.MutationBatch) (kvsapi.BatchRevision, error) {
	if s.upsert == nil {
		return kvsapi.BatchRevision{}, errors.New("stub: UpsertFiles not configured")
	}
	return s.upsert(ctx, batch)
}

func (s *stubStore) DeletePaths(ctx context.Context, batch kvsapi.DeleteBatch) (kvsapi.BatchRevision, error) {
	if s.deletePaths == nil {
		return kvsapi.BatchRevision{}, errors.New("stub: DeletePaths not configured")
	}
	return s.deletePaths(ctx, batch)
}

func (s *stubStore) ListVersions(ctx context.Context, path string) ([]kvsapi.FileVersion, error) {
	if s.listVers == nil {
		return nil, errors.New("stub: ListVersions not configured")
	}
	return s.listVers(ctx, path)
}

func (s *stubStore) GetVersion(ctx context.Context, path, versionID string) (kvsapi.VersionedFile, error) {
	if s.getVersion == nil {
		return kvsapi.VersionedFile{}, errors.New("stub: GetVersion not configured")
	}
	return s.getVersion(ctx, path, versionID)
}

func newStubServer(store kvsapi.Store) *Server {
	return NewServer(store, Config{AuditLogger: slog.New(slog.NewJSONHandler(io.Discard, nil))})
}

func TestAuditHelpers(t *testing.T) {
	var nilAuditor *auditor
	nilAuditor.record(context.Background(), actionRead, "/x", "/m", time.Now(), nil)
	(&auditor{}).record(context.Background(), actionRead, "/x", "/m", time.Now(), errors.New("boom"))

	if got := auditPaths([]*kvsv1.PathWrite{nil, {LogicalPath: "  /a  "}, {LogicalPath: "  "}}); got != "/a" {
		t.Fatalf("auditPaths = %q, want /a", got)
	}
	if got := auditDeletePaths([]*kvsv1.PathDelete{nil, {LogicalPath: "  /b  "}, {LogicalPath: ""}}); got != "/b" {
		t.Fatalf("auditDeletePaths = %q, want /b", got)
	}

	paths := make([]string, 0, maxAuditPaths+1)
	for i := 0; i <= maxAuditPaths; i++ {
		paths = append(paths, "/p")
	}
	if got := joinAuditPaths(paths); !strings.HasSuffix(got, ",...") {
		t.Fatalf("joinAuditPaths truncation = %q", got)
	}
	if got := joinAuditPaths(nil); got != "" {
		t.Fatalf("joinAuditPaths(nil) = %q", got)
	}

	actionTests := map[string]string{
		"/kvs.v1.KVStore/ReadFile":         actionRead,
		"/kvs.v1.KVStore/ReadFileStream":   actionRead,
		"/kvs.v1.KVStore/Stat":             actionRead,
		"/kvs.v1.KVStore/ListDir":          actionRead,
		"/kvs.v1.KVStore/UpsertFiles":      actionWrite,
		"/kvs.v1.KVStore/PutFileStream":    actionWrite,
		"/kvs.v1.KVStore/DeletePaths":      actionDelete,
		"/kvs.v1.KVStore/ListVersions":     actionVersion,
		"/kvs.v1.KVStore/GetVersion":       actionVersion,
		"/kvs.v1.KVStore/GetVersionStream": actionVersion,
		"/kvs.v1.KVStore/Watch":            actionWatch,
		"/unknown/Method":                  "unknown",
	}
	for method, want := range actionTests {
		if got := actionForMethod(method); got != want {
			t.Fatalf("actionForMethod(%q) = %q, want %q", method, got, want)
		}
	}

	pathTests := []struct {
		req  any
		want string
	}{
		{req: &kvsv1.UpsertFilesRequest{Writes: []*kvsv1.PathWrite{{LogicalPath: "/u"}}}, want: "/u"},
		{req: &kvsv1.DeletePathsRequest{Deletes: []*kvsv1.PathDelete{{LogicalPath: "/d"}}}, want: "/d"},
		{req: &kvsv1.WatchRequest{Prefixes: []string{"/a", "/b"}}, want: "/a,/b"},
		{req: &kvsv1.ReadFileRequest{LogicalPath: " /r "}, want: "/r"},
		{req: &kvsv1.ListDirRequest{LogicalDir: " /l "}, want: "/l"},
		{req: struct{}{}, want: ""},
	}
	for _, tc := range pathTests {
		if got := requestLogicalPath(tc.req); got != tc.want {
			t.Fatalf("requestLogicalPath(%T) = %q, want %q", tc.req, got, tc.want)
		}
	}
}

func TestWithPrincipalDefaultsToAnonymous(t *testing.T) {
	if got := PrincipalFromContext(withPrincipal(context.Background(), "")); got != anonymousPrincipal {
		t.Fatalf("principal = %q, want %q", got, anonymousPrincipal)
	}
	if got := PrincipalFromContext(nil); got != anonymousPrincipal {
		t.Fatalf("nil context principal = %q, want %q", got, anonymousPrincipal)
	}
}

func TestNewServerErrorPaths(t *testing.T) {
	store, err := local.Open(local.Config{DataDir: t.TempDir(), MaxHotVersions: 1})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("NewServer did not panic on audit log error")
			}
		}()
		NewServer(store, Config{AuditLogPath: t.TempDir()})
	}()

	if _, err := NewServerWithAuth(store, Config{AuthToken: "token", AuditLogPath: t.TempDir()}); err == nil {
		t.Fatal("NewServerWithAuth accepted an unwritable audit log path")
	}

	if srv := newStubServer(&stubStore{}); srv == nil {
		t.Fatal("newStubServer returned nil")
	}
	srv := newStubServer(&stubStore{})
	if err := srv.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	var nilServer *Server
	if err := nilServer.Close(); err != nil {
		t.Fatalf("nil server close: %v", err)
	}
	(&Server{}).Close()
}

func TestTLSOptionsErrorPaths(t *testing.T) {
	t.Setenv("STRATA_TLS_MODE", "bogus")
	if _, err := TLSOptions(); err == nil {
		t.Fatal("TLSOptions accepted an invalid mode")
	}

	t.Setenv("STRATA_TLS_MODE", "required")
	t.Setenv("STRATA_TLS_CERT_FILE", "")
	t.Setenv("STRATA_TLS_KEY_FILE", "")
	t.Setenv("STRATA_TLS_CA_FILE", "")
	if _, err := TLSOptions(); err == nil {
		t.Fatal("TLSOptions accepted required mode without certificates")
	}
}

func TestToStatusMappings(t *testing.T) {
	if got := toStatus(nil); got != nil {
		t.Fatalf("toStatus(nil) = %v", got)
	}
	already := status.Error(codes.NotFound, "already")
	if _, ok := status.FromError(toStatus(already)); !ok {
		t.Fatal("toStatus did not preserve status error")
	}
	tests := []struct {
		err  error
		code codes.Code
	}{
		{err: kvsapi.ErrConflict, code: codes.Aborted},
		{err: fs.ErrNotExist, code: codes.NotFound},
		{err: errors.New("logical path is required"), code: codes.InvalidArgument},
		{err: errors.New("something else"), code: codes.Internal},
	}
	for _, tc := range tests {
		if got := status.Code(toStatus(tc.err)); got != tc.code {
			t.Fatalf("toStatus(%v) code = %s, want %s", tc.err, got, tc.code)
		}
	}
}

func TestHandlerInvalidArguments(t *testing.T) {
	srv := newStubServer(&stubStore{})
	ctx := context.Background()

	if _, err := srv.ReadFile(ctx, &kvsv1.ReadFileRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ReadFile empty path code = %v", status.Code(err))
	}
	if err := srv.ReadFileStream(&kvsv1.ReadFileRequest{}, &fakeReadStream{ctx: context.Background()}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ReadFileStream empty path code = %v", status.Code(err))
	}
	if _, err := srv.Stat(ctx, &kvsv1.StatRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("Stat empty path code = %v", status.Code(err))
	}
	if _, err := srv.ListDir(ctx, &kvsv1.ListDirRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ListDir empty dir code = %v", status.Code(err))
	}
	if _, err := srv.ListVersions(ctx, &kvsv1.ListVersionsRequest{}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ListVersions empty path code = %v", status.Code(err))
	}
	if _, err := srv.GetVersion(ctx, &kvsv1.GetVersionRequest{LogicalPath: "/a"}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("GetVersion empty version code = %v", status.Code(err))
	}
	if err := srv.GetVersionStream(&kvsv1.GetVersionRequest{}, &fakeReadStream{ctx: context.Background()}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("GetVersionStream empty args code = %v", status.Code(err))
	}
}

func TestHandlersMapStoreErrors(t *testing.T) {
	boom := status.Error(codes.Unavailable, "boom")
	store := &stubStore{
		readFile: func(context.Context, string) ([]byte, error) { return nil, boom },
		stat:     func(context.Context, string) (kvsapi.FileInfo, error) { return kvsapi.FileInfo{}, boom },
		listDir:  func(context.Context, string) ([]kvsapi.DirEntry, error) { return nil, boom },
		watch:    func(context.Context, []string) (<-chan kvsapi.ChangeEvent, error) { return nil, boom },
		upsert: func(context.Context, kvsapi.MutationBatch) (kvsapi.BatchRevision, error) {
			return kvsapi.BatchRevision{}, boom
		},
		deletePaths: func(context.Context, kvsapi.DeleteBatch) (kvsapi.BatchRevision, error) {
			return kvsapi.BatchRevision{}, boom
		},
		listVers: func(context.Context, string) ([]kvsapi.FileVersion, error) { return nil, boom },
		getVersion: func(context.Context, string, string) (kvsapi.VersionedFile, error) {
			return kvsapi.VersionedFile{}, boom
		},
	}
	srv := newStubServer(store)
	ctx := context.Background()

	if _, err := srv.ReadFile(ctx, &kvsv1.ReadFileRequest{LogicalPath: "/a"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("ReadFile error code = %v", status.Code(err))
	}
	if err := srv.ReadFileStream(&kvsv1.ReadFileRequest{LogicalPath: "/a"}, &fakeReadStream{ctx: ctx}); status.Code(err) != codes.Unavailable {
		t.Fatalf("ReadFileStream error code = %v", status.Code(err))
	}
	if _, err := srv.Stat(ctx, &kvsv1.StatRequest{LogicalPath: "/a"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("Stat error code = %v", status.Code(err))
	}
	if _, err := srv.ListDir(ctx, &kvsv1.ListDirRequest{LogicalDir: "/a"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("ListDir error code = %v", status.Code(err))
	}
	if _, err := srv.ListVersions(ctx, &kvsv1.ListVersionsRequest{LogicalPath: "/a"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("ListVersions error code = %v", status.Code(err))
	}
	if _, err := srv.GetVersion(ctx, &kvsv1.GetVersionRequest{LogicalPath: "/a", VersionId: "v"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("GetVersion error code = %v", status.Code(err))
	}
	if err := srv.GetVersionStream(&kvsv1.GetVersionRequest{LogicalPath: "/a", VersionId: "v"}, &fakeReadStream{ctx: ctx}); status.Code(err) != codes.Unavailable {
		t.Fatalf("GetVersionStream error code = %v", status.Code(err))
	}
	if _, err := srv.UpsertFiles(ctx, &kvsv1.UpsertFilesRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("UpsertFiles error code = %v", status.Code(err))
	}
	if _, err := srv.DeletePaths(ctx, &kvsv1.DeletePathsRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("DeletePaths error code = %v", status.Code(err))
	}
	if err := srv.Watch(&kvsv1.WatchRequest{}, &fakeWatchStream{fakeServerStream: &fakeServerStream{ctx: ctx}}); status.Code(err) != codes.Unavailable {
		t.Fatalf("Watch error code = %v", status.Code(err))
	}
}

func TestReadFileStatError(t *testing.T) {
	store := &stubStore{
		readFile: func(context.Context, string) ([]byte, error) { return []byte("payload"), nil },
		stat: func(context.Context, string) (kvsapi.FileInfo, error) {
			return kvsapi.FileInfo{}, errors.New("stat failed")
		},
	}
	srv := newStubServer(store)
	if _, err := srv.ReadFile(context.Background(), &kvsv1.ReadFileRequest{LogicalPath: "/a"}); status.Code(err) != codes.Internal {
		t.Fatalf("ReadFile stat error code = %v, want Internal", status.Code(err))
	}
}

func TestReadFileStreamVariants(t *testing.T) {
	ctx := context.Background()

	t.Run("no versions", func(t *testing.T) {
		store := &stubStore{
			readFile: func(context.Context, string) ([]byte, error) { return []byte("x"), nil },
			listVers: func(context.Context, string) ([]kvsapi.FileVersion, error) { return nil, nil },
		}
		srv := newStubServer(store)
		err := srv.ReadFileStream(&kvsv1.ReadFileRequest{LogicalPath: "/a"}, &fakeReadStream{ctx: ctx})
		if status.Code(err) != codes.NotFound {
			t.Fatalf("code = %v, want NotFound", status.Code(err))
		}
	})

	t.Run("list versions error", func(t *testing.T) {
		store := &stubStore{
			readFile: func(context.Context, string) ([]byte, error) { return []byte("x"), nil },
			listVers: func(context.Context, string) ([]kvsapi.FileVersion, error) {
				return nil, errors.New("list failed")
			},
		}
		srv := newStubServer(store)
		err := srv.ReadFileStream(&kvsv1.ReadFileRequest{LogicalPath: "/a"}, &fakeReadStream{ctx: ctx})
		if status.Code(err) != codes.Internal {
			t.Fatalf("code = %v, want Internal", status.Code(err))
		}
	})

	t.Run("send error", func(t *testing.T) {
		store := &stubStore{
			readFile: func(context.Context, string) ([]byte, error) { return []byte("payload"), nil },
			listVers: func(context.Context, string) ([]kvsapi.FileVersion, error) {
				return []kvsapi.FileVersion{{VersionID: "v1"}}, nil
			},
		}
		srv := newStubServer(store)
		err := srv.ReadFileStream(&kvsv1.ReadFileRequest{LogicalPath: "/a"}, &fakeReadStream{
			ctx:  ctx,
			send: func(*kvsv1.ReadFileStreamResponse) error { return errors.New("send failed") },
		})
		if err == nil {
			t.Fatal("expected send error")
		}
	})
}

type fakeReadStream struct {
	*fakeServerStream
	ctx  context.Context
	send func(*kvsv1.ReadFileStreamResponse) error
}

func newFakeReadStream() *fakeReadStream {
	return &fakeReadStream{ctx: context.Background()}
}

func (s *fakeReadStream) Context() context.Context {
	if s.ctx != nil {
		return s.ctx
	}
	return context.Background()
}

func (s *fakeReadStream) Send(resp *kvsv1.ReadFileStreamResponse) error {
	if s.send != nil {
		return s.send(resp)
	}
	return nil
}

type fakeWatchStream struct {
	*fakeServerStream
	send func(*kvsv1.WatchResponse) error
}

func (s *fakeWatchStream) Send(resp *kvsv1.WatchResponse) error {
	if s.send != nil {
		return s.send(resp)
	}
	return nil
}

type fakePutStream struct {
	*fakeServerStream
	recv func() (*kvsv1.PutFileStreamRequest, error)
	send func(*kvsv1.PutFileStreamResponse) error
}

func (s *fakePutStream) Recv() (*kvsv1.PutFileStreamRequest, error) {
	return s.recv()
}

func (s *fakePutStream) SendAndClose(resp *kvsv1.PutFileStreamResponse) error {
	if s.send != nil {
		return s.send(resp)
	}
	return nil
}

func TestWatchStreamBranches(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	store := &stubStore{watch: func(context.Context, []string) (<-chan kvsapi.ChangeEvent, error) {
		return make(chan kvsapi.ChangeEvent), nil
	}}
	srv := newStubServer(store)
	if err := srv.Watch(&kvsv1.WatchRequest{}, &fakeWatchStream{fakeServerStream: &fakeServerStream{ctx: ctx}}); err != nil {
		t.Fatalf("cancelled watch: %v", err)
	}

	closed := make(chan kvsapi.ChangeEvent)
	close(closed)
	store.watch = func(context.Context, []string) (<-chan kvsapi.ChangeEvent, error) { return closed, nil }
	if err := srv.Watch(&kvsv1.WatchRequest{}, &fakeWatchStream{fakeServerStream: &fakeServerStream{ctx: context.Background()}}); err != nil {
		t.Fatalf("closed watch channel: %v", err)
	}

	events := make(chan kvsapi.ChangeEvent, 1)
	events <- kvsapi.ChangeEvent{LogicalPath: "/a", Type: kvsapi.ChangeAdded}
	store.watch = func(context.Context, []string) (<-chan kvsapi.ChangeEvent, error) { return events, nil }
	err := srv.Watch(&kvsv1.WatchRequest{}, &fakeWatchStream{
		fakeServerStream: &fakeServerStream{ctx: context.Background()},
		send:             func(*kvsv1.WatchResponse) error { return errors.New("send failed") },
	})
	if err == nil {
		t.Fatal("expected watch send error")
	}
}

func TestSendFileStreamErrors(t *testing.T) {
	srv := &Server{chunkSize: 2}
	version := kvsapi.FileVersion{VersionID: "v1"}
	if err := srv.sendFileStream(senderFunc(func(*kvsv1.ReadFileStreamResponse) error {
		return errors.New("version send failed")
	}), version, []byte("payload")); err == nil {
		t.Fatal("expected version send error")
	}

	calls := 0
	err := srv.sendFileStream(senderFunc(func(*kvsv1.ReadFileStreamResponse) error {
		calls++
		if calls == 2 {
			return errors.New("chunk send failed")
		}
		return nil
	}), version, []byte("payload"))
	if err == nil {
		t.Fatal("expected chunk send error")
	}
}

type senderFunc func(*kvsv1.ReadFileStreamResponse) error

func (f senderFunc) Send(resp *kvsv1.ReadFileStreamResponse) error { return f(resp) }

func TestPutFileStreamBranches(t *testing.T) {
	ctx := context.Background()
	meta := &kvsv1.PutFileStreamRequest{Payload: &kvsv1.PutFileStreamRequest_Meta{Meta: &kvsv1.PutFileMeta{LogicalPath: "/a"}}}
	chunk := &kvsv1.PutFileStreamRequest{Payload: &kvsv1.PutFileStreamRequest_Chunk{Chunk: []byte("x")}}

	recvSeq := func(msgs ...*kvsv1.PutFileStreamRequest) func() (*kvsv1.PutFileStreamRequest, error) {
		i := 0
		return func() (*kvsv1.PutFileStreamRequest, error) {
			if i >= len(msgs) {
				return nil, io.EOF
			}
			msg := msgs[i]
			i++
			return msg, nil
		}
	}

	cases := []struct {
		name string
		srv  *Server
		recv func() (*kvsv1.PutFileStreamRequest, error)
		send func(*kvsv1.PutFileStreamResponse) error
		code codes.Code
	}{
		{name: "recv error", srv: newStubServer(&stubStore{}), recv: func() (*kvsv1.PutFileStreamRequest, error) {
			return nil, errors.New("recv failed")
		}, code: codes.Unknown},
		{name: "duplicate meta", srv: newStubServer(&stubStore{}), recv: recvSeq(meta, meta), code: codes.InvalidArgument},
		{name: "empty logical path", srv: newStubServer(&stubStore{}), recv: recvSeq(&kvsv1.PutFileStreamRequest{
			Payload: &kvsv1.PutFileStreamRequest_Meta{Meta: &kvsv1.PutFileMeta{LogicalPath: "  "}},
		}), code: codes.InvalidArgument},
		{name: "chunk before meta", srv: newStubServer(&stubStore{}), recv: recvSeq(chunk), code: codes.InvalidArgument},
		{name: "empty payload", srv: newStubServer(&stubStore{}), recv: recvSeq(&kvsv1.PutFileStreamRequest{}), code: codes.InvalidArgument},
		{name: "missing meta", srv: newStubServer(&stubStore{}), recv: recvSeq(), code: codes.InvalidArgument},
		{name: "store error", srv: newStubServer(&stubStore{upsert: func(context.Context, kvsapi.MutationBatch) (kvsapi.BatchRevision, error) {
			return kvsapi.BatchRevision{}, errors.New("upsert failed")
		}}), recv: recvSeq(meta, chunk), code: codes.Internal},
		{name: "unexpected file count", srv: newStubServer(&stubStore{upsert: func(context.Context, kvsapi.MutationBatch) (kvsapi.BatchRevision, error) {
			return kvsapi.BatchRevision{BatchRevisionID: "b"}, nil
		}}), recv: recvSeq(meta, chunk), code: codes.Internal},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.srv.PutFileStream(&fakePutStream{
				fakeServerStream: &fakeServerStream{ctx: ctx},
				recv:             tc.recv,
			})
			if status.Code(err) != tc.code {
				t.Fatalf("code = %v, want %v (err=%v)", status.Code(err), tc.code, err)
			}
		})
	}

	t.Run("send and close error", func(t *testing.T) {
		srv := newStubServer(&stubStore{upsert: func(context.Context, kvsapi.MutationBatch) (kvsapi.BatchRevision, error) {
			return kvsapi.BatchRevision{BatchRevisionID: "b", Files: []kvsapi.FileVersion{{VersionID: "v1"}}}, nil
		}})
		err := srv.PutFileStream(&fakePutStream{
			fakeServerStream: &fakeServerStream{ctx: ctx},
			recv:             recvSeq(meta, chunk),
			send:             func(*kvsv1.PutFileStreamResponse) error { return errors.New("send failed") },
		})
		if err == nil {
			t.Fatal("expected send-and-close error")
		}
	})
}

func TestGrpcHandlersCoverage(t *testing.T) {
	client, cleanup := newTestClient(t)
	defer cleanup()
	ctx := context.Background()

	if _, err := client.UpsertFiles(ctx, &kvsv1.UpsertFilesRequest{
		Writes: []*kvsv1.PathWrite{
			{LogicalPath: "/coverage/a.yaml", Content: []byte("payload")},
		},
		Context: &kvsv1.MutationContext{PrincipalId: "tester", Reason: "coverage"},
	}); err != nil {
		t.Fatalf("UpsertFiles: %v", err)
	}

	stat, err := client.Stat(ctx, &kvsv1.StatRequest{LogicalPath: "/coverage/a.yaml"})
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if stat.GetInfo().GetPath() != "/coverage/a.yaml" {
		t.Fatalf("Stat path = %q", stat.GetInfo().GetPath())
	}

	listDir, err := client.ListDir(ctx, &kvsv1.ListDirRequest{LogicalDir: "/coverage"})
	if err != nil {
		t.Fatalf("ListDir: %v", err)
	}
	if len(listDir.GetEntries()) != 1 || listDir.GetEntries()[0].GetName() != "a.yaml" {
		t.Fatalf("ListDir entries = %+v", listDir.GetEntries())
	}

	versions, err := client.ListVersions(ctx, &kvsv1.ListVersionsRequest{LogicalPath: "/coverage/a.yaml"})
	if err != nil {
		t.Fatalf("ListVersions: %v", err)
	}
	versionID := versions.GetVersions()[0].GetVersionId()

	stream, err := client.GetVersionStream(ctx, &kvsv1.GetVersionRequest{LogicalPath: "/coverage/a.yaml", VersionId: versionID})
	if err != nil {
		t.Fatalf("GetVersionStream: %v", err)
	}
	var content bytes.Buffer
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("GetVersionStream recv: %v", err)
		}
		if chunk := msg.GetChunk(); len(chunk) > 0 {
			content.Write(chunk)
		}
	}
	if content.String() != "payload" {
		t.Fatalf("GetVersionStream content = %q", content.String())
	}

	if _, err := client.DeletePaths(ctx, &kvsv1.DeletePathsRequest{
		Deletes: []*kvsv1.PathDelete{{LogicalPath: "/coverage/a.yaml"}},
	}); err != nil {
		t.Fatalf("DeletePaths: %v", err)
	}
}

func TestProtoChangeTypeAllVariants(t *testing.T) {
	tests := []struct {
		in   kvsapi.ChangeType
		want kvsv1.ChangeType
	}{
		{in: kvsapi.ChangeAdded, want: kvsv1.ChangeType_CHANGE_TYPE_ADDED},
		{in: kvsapi.ChangeModified, want: kvsv1.ChangeType_CHANGE_TYPE_MODIFIED},
		{in: kvsapi.ChangeDeleted, want: kvsv1.ChangeType_CHANGE_TYPE_DELETED},
		{in: kvsapi.ChangeType("other"), want: kvsv1.ChangeType_CHANGE_TYPE_UNSPECIFIED},
	}
	for _, tc := range tests {
		if got := protoChangeType(tc.in); got != tc.want {
			t.Fatalf("protoChangeType(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

func TestAPIWritesAndDeletesSkipNil(t *testing.T) {
	if got := apiWrites([]*kvsv1.PathWrite{nil, {LogicalPath: "/a"}}); len(got) != 1 || got[0].LogicalPath != "/a" {
		t.Fatalf("apiWrites = %+v", got)
	}
	if got := apiDeletes([]*kvsv1.PathDelete{nil, {LogicalPath: "/b"}}); len(got) != 1 || got[0].LogicalPath != "/b" {
		t.Fatalf("apiDeletes = %+v", got)
	}
	if got := apiMutationContext(nil); got != (kvsapi.MutationContext{}) {
		t.Fatalf("apiMutationContext(nil) = %+v", got)
	}
}

// --- audit sink tests -------------------------------------------------------

func clearAuditSinkEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"KVS_AUDIT_CH_URL",
		"KVS_AUDIT_CH_DATABASE",
		"KVS_AUDIT_CH_USER",
		"KVS_AUDIT_CH_PASSWORD",
		"KVS_AUDIT_WRITER_ID",
		"KVS_AUDIT_STATE_FILE",
		"AUDIT_ENV",
	} {
		t.Setenv(key, "")
	}
}

func TestNewCHAuditSinkFromEnv(t *testing.T) {
	clearAuditSinkEnv(t)
	if sink := newCHAuditSinkFromEnv(); sink != nil {
		t.Fatalf("sink without URL = %+v, want nil", sink)
	}

	t.Setenv("KVS_AUDIT_CH_URL", " http://ch.example/ ")
	sink := newCHAuditSinkFromEnv()
	if sink == nil {
		t.Fatal("sink not created")
	}
	if sink.endpoint != "http://ch.example" || sink.database != "audit" {
		t.Fatalf("sink = %+v", sink)
	}

	t.Setenv("KVS_AUDIT_CH_DATABASE", " custom ")
	t.Setenv("KVS_AUDIT_CH_USER", " user ")
	t.Setenv("KVS_AUDIT_CH_PASSWORD", "secret")
	sink = newCHAuditSinkFromEnv()
	if sink.database != "custom" || sink.user != "user" || sink.password != "secret" {
		t.Fatalf("sink = %+v", sink)
	}
}

func TestCHAuditSinkWrite(t *testing.T) {
	t.Run("nil sink", func(t *testing.T) {
		var sink *chAuditSink
		if err := sink.write(context.Background(), map[string]any{}); err != nil {
			t.Fatalf("nil sink write: %v", err)
		}
	})

	t.Run("success and basic auth", func(t *testing.T) {
		var gotAuth string
		var gotBody string
		var gotQuery string
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			gotAuth = r.Header.Get("Authorization")
			gotQuery = r.URL.RawQuery
			body, _ := io.ReadAll(r.Body)
			gotBody = string(body)
			w.WriteHeader(http.StatusOK)
		}))
		defer server.Close()

		sink := &chAuditSink{endpoint: server.URL, database: "audit", user: "u", password: "p", client: server.Client()}
		if err := sink.write(context.Background(), map[string]any{"k": "v"}); err != nil {
			t.Fatalf("write: %v", err)
		}
		if gotAuth == "" {
			t.Fatal("expected basic auth header")
		}
		if !strings.Contains(gotBody, `"k":"v"`) || !strings.HasSuffix(gotBody, "\n") {
			t.Fatalf("body = %q", gotBody)
		}
		if !strings.Contains(gotQuery, "audit.events") {
			t.Fatalf("query = %q", gotQuery)
		}
	})

	t.Run("non-2xx", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "boom", http.StatusInternalServerError)
		}))
		defer server.Close()
		sink := &chAuditSink{endpoint: server.URL, database: "audit", client: server.Client()}
		err := sink.write(context.Background(), map[string]any{"k": "v"})
		if err == nil || !strings.Contains(err.Error(), "boom") {
			t.Fatalf("write error = %v, want boom", err)
		}
	})

	t.Run("marshal error", func(t *testing.T) {
		sink := &chAuditSink{endpoint: "http://example.invalid", database: "audit", client: http.DefaultClient}
		if err := sink.write(context.Background(), map[string]any{"bad": make(chan int)}); err == nil {
			t.Fatal("expected marshal error")
		}
	})

	t.Run("invalid endpoint", func(t *testing.T) {
		sink := &chAuditSink{endpoint: "://bad", database: "audit", client: http.DefaultClient}
		if err := sink.write(context.Background(), map[string]any{"k": "v"}); err == nil {
			t.Fatal("expected url parse error")
		}
	})

	t.Run("transport error", func(t *testing.T) {
		sink := &chAuditSink{endpoint: "http://127.0.0.1:1", database: "audit", client: &http.Client{Timeout: time.Second}}
		if err := sink.write(context.Background(), map[string]any{"k": "v"}); err == nil {
			t.Fatal("expected transport error")
		}
	})
}

func TestNewAuditChainFromEnv(t *testing.T) {
	clearAuditSinkEnv(t)
	chain := newAuditChainFromEnv("")
	if chain == nil || chain.writerID == "" || chain.statePath != "" {
		t.Fatalf("chain = %+v", chain)
	}
	if chain.prevHash != strings.Repeat("0", 64) {
		t.Fatalf("prevHash = %q", chain.prevHash)
	}

	statePath := filepath.Join(t.TempDir(), "state.json")
	state := auditChainState{WriterID: "writer-1", Seq: 7, PrevHash: "abcdef"}
	raw, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("marshal state: %v", err)
	}
	if err := os.WriteFile(statePath, raw, 0o600); err != nil {
		t.Fatalf("write state: %v", err)
	}
	t.Setenv("KVS_AUDIT_WRITER_ID", "writer-1")
	t.Setenv("KVS_AUDIT_STATE_FILE", statePath)
	chain = newAuditChainFromEnv("")
	if chain.seq != 7 || chain.prevHash != "abcdef" {
		t.Fatalf("restored chain = %+v", chain)
	}

	t.Setenv("KVS_AUDIT_WRITER_ID", "writer-2")
	chain = newAuditChainFromEnv("")
	if chain.seq != 0 || chain.prevHash != strings.Repeat("0", 64) {
		t.Fatalf("mismatched writer chain = %+v", chain)
	}

	if err := os.WriteFile(statePath, []byte("not-json"), 0o600); err != nil {
		t.Fatalf("write invalid state: %v", err)
	}
	t.Setenv("KVS_AUDIT_WRITER_ID", "writer-1")
	chain = newAuditChainFromEnv("")
	if chain.seq != 0 {
		t.Fatalf("invalid state chain = %+v", chain)
	}

	t.Setenv("KVS_AUDIT_STATE_FILE", "")
	chain = newAuditChainFromEnv("/tmp/audit.jsonl")
	if chain.statePath != "/tmp/audit.jsonl.state" {
		t.Fatalf("statePath = %q", chain.statePath)
	}
}

func TestAuditChainEmit(t *testing.T) {
	var bodies []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		bodies = append(bodies, string(body))
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	statePath := filepath.Join(t.TempDir(), "state.json")
	chain := &auditChain{
		statePath: statePath,
		writerID:  "writer-1",
		prevHash:  strings.Repeat("0", 64),
		sink:      &chAuditSink{endpoint: server.URL, database: "audit", client: server.Client()},
	}
	chain.emit(context.Background(), "principal", actionRead, "/a", "/kvs.v1.KVStore/ReadFile", "allow", "ok", time.Now())
	if chain.seq != 1 || chain.prevHash == strings.Repeat("0", 64) {
		t.Fatalf("chain after emit = %+v", chain)
	}
	if len(bodies) != 1 || !strings.Contains(bodies[0], `"hash"`) || !strings.Contains(bodies[0], `"raw_json"`) {
		t.Fatalf("bodies = %v", bodies)
	}
	raw, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	var state auditChainState
	if err := json.Unmarshal(raw, &state); err != nil {
		t.Fatalf("unmarshal state: %v", err)
	}
	if state.Seq != 1 || state.WriterID != "writer-1" {
		t.Fatalf("state = %+v", state)
	}

	// A state path that cannot be written must not fail the emit.
	chain.statePath = t.TempDir()
	chain.emit(context.Background(), "principal", actionWrite, "/b", "/kvs.v1.KVStore/UpsertFiles", "allow", "ok", time.Now())
	if chain.seq != 2 {
		t.Fatalf("seq after unwritable state = %d, want 2", chain.seq)
	}
}

func TestAuditChainEmitNoopAndBroken(t *testing.T) {
	var nilChain *auditChain
	nilChain.emit(context.Background(), "", "", "", "", "", "", time.Now())
	(&auditChain{}).emit(context.Background(), "", "", "", "", "", "", time.Now())

	chain := &auditChain{
		writerID: "writer-1",
		prevHash: strings.Repeat("0", 64),
		sink:     &chAuditSink{endpoint: "://bad", database: "audit", client: http.DefaultClient},
	}
	chain.emit(context.Background(), "p", actionRead, "/a", "/m", "deny", "x", time.Now())
	if !chain.broken || chain.dropped != 1 {
		t.Fatalf("chain after failure = %+v", chain)
	}
	// A broken chain must stop emitting without another attempt.
	chain.emit(context.Background(), "p", actionRead, "/a", "/m", "deny", "x", time.Now())
	if chain.dropped != 1 {
		t.Fatalf("broken chain dropped = %d, want 1", chain.dropped)
	}
}
