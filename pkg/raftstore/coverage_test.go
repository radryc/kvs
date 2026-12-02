package raftstore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	kvsv1 "github.com/radryc/kvs/api/proto/kvs/v1"
	"github.com/radryc/kvs/internal/store/local"
	"github.com/radryc/kvs/pkg/kvsapi"
	"github.com/radryc/tlsx"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func newLocalRaftStore(t *testing.T) *local.Store {
	t.Helper()
	store, err := local.Open(local.Config{DataDir: t.TempDir(), MaxHotVersions: 2})
	if err != nil {
		t.Fatalf("open local store: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func TestStaticAddrNetwork(t *testing.T) {
	if got := (staticAddr{value: "x"}).Network(); got != "tcp" {
		t.Fatalf("Network() = %q, want tcp", got)
	}
}

func TestLocalModeStoreOperations(t *testing.T) {
	ctx := context.Background()
	store, err := Open(Config{DataDir: t.TempDir(), MaxHotVersions: 2, LogOutput: io.Discard})
	if err != nil {
		t.Fatalf("open local-mode store: %v", err)
	}
	defer store.Close()

	if store.raft != nil {
		t.Fatal("expected raft to be disabled without a raft address")
	}
	status := store.Status()
	if status.Mode != "local" || status.Role != "local" || !status.Healthy {
		t.Fatalf("status = %+v", status)
	}

	path := "/local/mode.yaml"
	if _, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: path, Content: []byte("local")}},
	}); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	content, err := store.ReadFile(ctx, path)
	if err != nil || string(content) != "local" {
		t.Fatalf("read = %q, %v", string(content), err)
	}
	if _, err := store.ListDir(ctx, "/local"); err != nil {
		t.Fatalf("list dir: %v", err)
	}
	if _, err := store.Stat(ctx, path); err != nil {
		t.Fatalf("stat: %v", err)
	}
	versions, err := store.ListVersions(ctx, path)
	if err != nil || len(versions) != 1 {
		t.Fatalf("list versions = %v, %v", versions, err)
	}
	versioned, err := store.GetVersion(ctx, path, versions[0].VersionID)
	if err != nil || string(versioned.Content) != "local" {
		t.Fatalf("get version = %+v, %v", versioned, err)
	}
	if _, err := store.GetVersion(ctx, path, "missing"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing version error = %v", err)
	}

	watchCtx, cancel := context.WithCancel(ctx)
	ch, err := store.Watch(watchCtx, []string{"/local"})
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	if _, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: path, Content: []byte("local-v2")}},
	}); err != nil {
		t.Fatalf("upsert v2: %v", err)
	}
	select {
	case <-ch:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch event")
	}
	cancel()

	purgeCtx, purgeCancel := context.WithCancel(ctx)
	store.StartPurge(purgeCtx, time.Hour)
	purgeCancel()
	time.Sleep(5 * time.Millisecond)
	if _, err := store.DeletePaths(ctx, kvsapi.DeleteBatch{
		Deletes: []kvsapi.PathDelete{{LogicalPath: path}},
	}); err != nil {
		t.Fatalf("delete: %v", err)
	}
}

func TestOpenErrorBranches(t *testing.T) {
	t.Run("missing data dir", func(t *testing.T) {
		if _, err := Open(Config{}); err == nil {
			t.Fatal("Open accepted empty data dir")
		}
	})

	t.Run("local store failure", func(t *testing.T) {
		dataDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dataDir, "state"), []byte("x"), 0o600); err != nil {
			t.Fatalf("write state: %v", err)
		}
		if _, err := Open(Config{DataDir: dataDir, MaxHotVersions: 1}); err == nil {
			t.Fatal("Open accepted a state path that is a file")
		}
	})

	t.Run("node id required", func(t *testing.T) {
		if _, err := Open(Config{DataDir: t.TempDir(), RaftAddress: "127.0.0.1:0"}); err == nil {
			t.Fatal("Open accepted raft without a node id")
		}
	})

	t.Run("forward credentials error", func(t *testing.T) {
		if _, err := Open(Config{
			DataDir:     t.TempDir(),
			NodeID:      "node-a",
			RaftAddress: "127.0.0.1:0",
			ForwardTLS:  ForwardTLSConfig{CAFile: filepath.Join(t.TempDir(), "missing.pem")},
		}); err == nil {
			t.Fatal("Open accepted a missing forward CA file")
		}
	})

	t.Run("peer tls error", func(t *testing.T) {
		if _, err := Open(Config{
			DataDir:     t.TempDir(),
			NodeID:      "node-a",
			RaftAddress: "127.0.0.1:0",
			ForwardTLS:  ForwardTLSConfig{AllowPlaintext: true},
			RaftTLS:     &tlsx.EnvConfig{Mode: tlsx.ModeRequired},
		}); err == nil {
			t.Fatal("Open accepted raft TLS without certificates")
		}
	})

	t.Run("listen error", func(t *testing.T) {
		if _, err := Open(Config{
			DataDir:     t.TempDir(),
			NodeID:      "node-a",
			RaftAddress: "bad::address",
			ForwardTLS:  ForwardTLSConfig{AllowPlaintext: true},
		}); err == nil {
			t.Fatal("Open accepted an invalid raft listen address")
		}
	})

	t.Run("unroutable advertise", func(t *testing.T) {
		t.Setenv("POD_IP", "")
		if _, err := Open(Config{
			DataDir:       t.TempDir(),
			NodeID:        "node-a",
			RaftAddress:   "127.0.0.1:0",
			RaftAdvertise: "0.0.0.0:7000",
			ForwardTLS:    ForwardTLSConfig{AllowPlaintext: true},
		}); err == nil {
			t.Fatal("Open accepted an unroutable advertised address")
		}
	})

	t.Run("raft dir is a file", func(t *testing.T) {
		dataDir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dataDir, "raft"), []byte("x"), 0o600); err != nil {
			t.Fatalf("write raft file: %v", err)
		}
		if _, err := Open(Config{
			DataDir:     dataDir,
			NodeID:      "node-a",
			RaftAddress: "127.0.0.1:0",
			ForwardTLS:  ForwardTLSConfig{AllowPlaintext: true},
		}); err == nil {
			t.Fatal("Open accepted a raft dir that is a file")
		}
	})

	t.Run("log store error", func(t *testing.T) {
		dataDir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dataDir, "raft", "log.bolt"), 0o755); err != nil {
			t.Fatalf("mkdir log dir: %v", err)
		}
		if _, err := Open(Config{
			DataDir:     dataDir,
			NodeID:      "node-a",
			RaftAddress: "127.0.0.1:0",
			ForwardTLS:  ForwardTLSConfig{AllowPlaintext: true},
		}); err == nil {
			t.Fatal("Open accepted a log store path that is a directory")
		}
	})

	t.Run("stable store error", func(t *testing.T) {
		dataDir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dataDir, "raft", "stable.bolt"), 0o755); err != nil {
			t.Fatalf("mkdir stable dir: %v", err)
		}
		if _, err := Open(Config{
			DataDir:     dataDir,
			NodeID:      "node-a",
			RaftAddress: "127.0.0.1:0",
			ForwardTLS:  ForwardTLSConfig{AllowPlaintext: true},
		}); err == nil {
			t.Fatal("Open accepted a stable store path that is a directory")
		}
	})

	t.Run("snapshot store error", func(t *testing.T) {
		dataDir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dataDir, "raft"), 0o755); err != nil {
			t.Fatalf("mkdir raft: %v", err)
		}
		if err := os.WriteFile(filepath.Join(dataDir, "raft", "snapshots"), []byte("x"), 0o600); err != nil {
			t.Fatalf("write snapshots file: %v", err)
		}
		if _, err := Open(Config{
			DataDir:     dataDir,
			NodeID:      "node-a",
			RaftAddress: "127.0.0.1:0",
			ForwardTLS:  ForwardTLSConfig{AllowPlaintext: true},
		}); err == nil {
			t.Fatal("Open accepted a snapshot store path that is a file")
		}
	})
}

func TestPeerTLSConfigBranches(t *testing.T) {
	server, client, err := peerTLSConfigs(&tlsx.EnvConfig{Mode: ""})
	if err != nil || server != nil || client != nil {
		t.Fatalf("empty override = %v, %v, %v", server, client, err)
	}

	t.Setenv("STRATA_TLS_MODE", "bogus")
	if _, _, err := peerTLSConfigs(nil); err == nil {
		t.Fatal("peerTLSConfigs accepted an invalid environment mode")
	}

	t.Setenv("STRATA_TLS_MODE", "")
	bundle := generateRaftBundle(t)
	identity := bundle.Services["kvs"]
	server, client, err = peerTLSConfigs(&tlsx.EnvConfig{
		Mode:       tlsx.ModeRequired,
		CertFile:   identity.CertFile,
		KeyFile:    identity.KeyFile,
		CAFile:     bundle.CAFile,
		ServerName: "localhost",
	})
	if err != nil {
		t.Fatalf("peerTLSConfigs valid: %v", err)
	}
	if server == nil || client == nil {
		t.Fatal("expected TLS configs for required mode")
	}
}

func TestForwardCredentialErrorBranches(t *testing.T) {
	clearForwardEnv(t)
	t.Setenv("STRATA_TLS_MODE", "bogus")
	if _, err := buildForwardCredentials(ForwardTLSConfig{}); err == nil {
		t.Fatal("buildForwardCredentials accepted an invalid mode")
	}

	t.Setenv("STRATA_TLS_MODE", "required")
	t.Setenv("STRATA_TLS_CERT_FILE", "")
	t.Setenv("STRATA_TLS_KEY_FILE", "")
	if _, err := buildForwardCredentials(ForwardTLSConfig{}); err == nil {
		t.Fatal("buildForwardCredentials accepted required mode without certs")
	}

	t.Setenv("STRATA_TLS_MODE", "")
	if _, err := buildForwardCredentials(ForwardTLSConfig{
		CAFile: filepath.Join(t.TempDir(), "missing.pem"),
	}); err == nil {
		t.Fatal("buildForwardCredentials accepted a missing CA file")
	}
}

func TestRegistryAndMapHelpers(t *testing.T) {
	store := &Store{
		apiByRaft:  make(map[raft.ServerAddress]string),
		nodeByRaft: make(map[raft.ServerAddress]string),
	}
	store.registerRaftEndpoint("", "node", "api")
	if len(store.nodeByRaft) != 0 || len(store.apiByRaft) != 0 {
		t.Fatal("empty raft address registered an endpoint")
	}
	store.registerRaftEndpoint("addr:1", "node", "api")
	if store.nodeByRaft["addr:1"] != "node" || store.apiByRaft["addr:1"] != "api" {
		t.Fatalf("endpoint not registered: %+v", store)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	store.registerResolvedAlias(ctx, "", "node", "api")
	store.registerResolvedAlias(ctx, "no-port", "node", "api")
	store.registerResolvedAlias(ctx, "127.0.0.1:1", "node", "api")
	store.registerResolvedAlias(ctx, "does-not-exist.invalid:1", "node", "api")
	store.registerResolvedAlias(ctx, "localhost:7000", "node", "api")
	found := false
	for addr, id := range store.nodeByRaft {
		if id == "node" && strings.HasSuffix(string(addr), ":7000") {
			found = true
		}
	}
	if !found {
		t.Fatalf("localhost alias not registered: %+v", store.nodeByRaft)
	}
}

func TestNotLeaderHelpers(t *testing.T) {
	if isNotLeaderError(nil) {
		t.Fatal("nil is not a leader error")
	}
	for _, err := range []error{
		raft.ErrNotLeader,
		raft.ErrLeadershipLost,
		raft.ErrLeadershipTransferInProgress,
		kvsapi.ErrNotLeader,
		kvsapi.ErrLeaderUnknown,
	} {
		if !isNotLeaderError(err) {
			t.Fatalf("isNotLeaderError(%v) = false", err)
		}
	}

	if err := wrapNotLeader(nil); err != nil {
		t.Fatalf("wrapNotLeader(nil) = %v", err)
	}
	statusErr := status.Error(codes.Aborted, "aborted")
	if got := wrapNotLeader(statusErr); got != statusErr {
		t.Fatalf("wrapNotLeader(status) = %v", got)
	}
	if got := wrapNotLeader(kvsapi.ErrNotLeader); !errors.Is(got, kvsapi.ErrNotLeader) {
		t.Fatalf("wrapNotLeader(ErrNotLeader) = %v", got)
	}
	wrapped := wrapNotLeader(errors.New("boom"))
	if !errors.Is(wrapped, kvsapi.ErrNotLeader) {
		t.Fatalf("wrapNotLeader(other) = %v", wrapped)
	}

	checks := []struct {
		err  error
		want bool
	}{
		{status.Error(codes.Aborted, "x"), true},
		{status.Error(codes.Unavailable, "x"), true},
		{status.Error(codes.Internal, "not the leader"), true},
		{status.Error(codes.Internal, "other"), false},
		{errors.New("plain"), false},
	}
	for _, tc := range checks {
		if got := isNotLeaderStatus(tc.err); got != tc.want {
			t.Fatalf("isNotLeaderStatus(%v) = %v, want %v", tc.err, got, tc.want)
		}
	}

	if got := mapReadError(nil); got != nil {
		t.Fatalf("mapReadError(nil) = %v", got)
	}
	if got := mapReadError(status.Error(codes.NotFound, "x")); !errors.Is(got, os.ErrNotExist) {
		t.Fatalf("mapReadError(NotFound) = %v", got)
	}
	other := errors.New("x")
	if got := mapReadError(other); got != other {
		t.Fatalf("mapReadError(other) = %v", got)
	}
}

func TestStatusAndLeaderLookupEdgeCases(t *testing.T) {
	var nilStore *Store
	if got := nilStore.Status(); got.Mode != "disabled" || got.Role != "disabled" {
		t.Fatalf("nil Status = %+v", got)
	}
	store := &Store{}
	if endpoint, nodeID, err := store.leaderEndpoint(); err != nil || endpoint != "" || nodeID != "" {
		t.Fatalf("leaderEndpoint with nil raft = %q, %q, %v", endpoint, nodeID, err)
	}
	if got := store.leaderNodeIDByAddress("x"); got != "" {
		t.Fatalf("leaderNodeIDByAddress with nil raft = %q", got)
	}
}

func TestProtoConversionEdgeCases(t *testing.T) {
	if got := batchRevisionFromProto(nil); got.BatchRevisionID != "" || got.Files != nil {
		t.Fatalf("batchRevisionFromProto(nil) = %+v", got)
	}
	if got := fileVersionFromProto(nil); got != (kvsapi.FileVersion{}) {
		t.Fatalf("fileVersionFromProto(nil) = %+v", got)
	}
	file := fileVersionFromProto(&kvsv1.FileVersion{CommittedAt: timestamppb.Now()})
	if file.CommittedAt.IsZero() {
		t.Fatal("expected non-zero commit time")
	}
}

func TestFSMApplyBranches(t *testing.T) {
	store := newLocalRaftStore(t)
	machine := &fsm{store: store}

	resp := machine.Apply(&raft.Log{Data: []byte("not-json")})
	if result, ok := resp.(applyResult); !ok || result.Error == "" {
		t.Fatalf("invalid JSON response = %+v", resp)
	}
	resp = machine.Apply(&raft.Log{Data: []byte(`{"op":"upsert"}`)})
	if result, ok := resp.(applyResult); !ok || result.Error == "" {
		t.Fatalf("missing mutation batch response = %+v", resp)
	}
	resp = machine.Apply(&raft.Log{Data: []byte(`{"op":"delete"}`)})
	if result, ok := resp.(applyResult); !ok || result.Error == "" {
		t.Fatalf("missing delete batch response = %+v", resp)
	}
	resp = machine.Apply(&raft.Log{Data: []byte(`{"op":"bogus"}`)})
	if result, ok := resp.(applyResult); !ok || !strings.Contains(result.Error, "unsupported") {
		t.Fatalf("unsupported op response = %+v", resp)
	}

	upsert := commandEnvelope{Op: "upsert", MutationBatch: &kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: "/fsm/ok.yaml", Content: []byte("v1")}},
	}}
	data, err := json.Marshal(upsert)
	if err != nil {
		t.Fatalf("marshal upsert: %v", err)
	}
	resp = machine.Apply(&raft.Log{Data: data})
	if result, ok := resp.(applyResult); !ok || result.Error != "" || len(result.Batch.Files) != 1 {
		t.Fatalf("upsert response = %+v", resp)
	}

	badUpsert := commandEnvelope{Op: "upsert", MutationBatch: &kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: "relative", Content: []byte("x")}},
	}}
	data, err = json.Marshal(badUpsert)
	if err != nil {
		t.Fatalf("marshal bad upsert: %v", err)
	}
	resp = machine.Apply(&raft.Log{Data: data})
	if result, ok := resp.(applyResult); !ok || result.Error == "" {
		t.Fatalf("bad upsert response = %+v", resp)
	}

	del := commandEnvelope{Op: "delete", DeleteBatch: &kvsapi.DeleteBatch{
		Deletes: []kvsapi.PathDelete{{LogicalPath: "/fsm/ok.yaml"}},
	}}
	data, err = json.Marshal(del)
	if err != nil {
		t.Fatalf("marshal delete: %v", err)
	}
	resp = machine.Apply(&raft.Log{Data: data})
	if result, ok := resp.(applyResult); !ok || result.Error != "" || len(result.Batch.Files) != 1 {
		t.Fatalf("delete response = %+v", resp)
	}

	badDelete := commandEnvelope{Op: "delete", DeleteBatch: &kvsapi.DeleteBatch{
		Deletes: []kvsapi.PathDelete{{LogicalPath: "relative"}},
	}}
	data, err = json.Marshal(badDelete)
	if err != nil {
		t.Fatalf("marshal bad delete: %v", err)
	}
	resp = machine.Apply(&raft.Log{Data: data})
	if result, ok := resp.(applyResult); !ok || result.Error == "" {
		t.Fatalf("bad delete response = %+v", resp)
	}
}

type memSnapshotSink struct {
	bytes.Buffer
	cancelled bool
}

func (s *memSnapshotSink) ID() string    { return "mem" }
func (s *memSnapshotSink) Cancel() error { s.cancelled = true; return nil }
func (s *memSnapshotSink) Close() error  { return nil }

type failingSnapshotSink struct {
	memSnapshotSink
}

func (s *failingSnapshotSink) Write([]byte) (int, error) { return 0, errors.New("sink write failed") }

func TestFSMSnapshotRestorePersist(t *testing.T) {
	store := newLocalRaftStore(t)
	machine := &fsm{store: store}
	if _, err := machine.store.UpsertFiles(context.Background(), kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: "/snapshot/fsm.yaml", Content: []byte("payload")}},
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}

	snapshot, err := machine.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	fsmSnap, ok := snapshot.(*fsmSnapshot)
	if !ok {
		t.Fatalf("Snapshot type = %T", snapshot)
	}
	fsmSnap.Release()

	sink := &memSnapshotSink{}
	if err := fsmSnap.Persist(sink); err != nil {
		t.Fatalf("Persist: %v", err)
	}
	if sink.Len() == 0 {
		t.Fatal("Persist wrote no data")
	}

	failing := &failingSnapshotSink{}
	if err := fsmSnap.Persist(failing); err == nil {
		t.Fatal("Persist accepted a failing sink")
	}
	if !failing.cancelled {
		t.Fatal("Persist did not cancel the failing sink")
	}

	if err := machine.Restore(io.NopCloser(bytes.NewReader(sink.Bytes()))); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	content, err := machine.store.ReadFile(context.Background(), "/snapshot/fsm.yaml")
	if err != nil || string(content) != "payload" {
		t.Fatalf("restored content = %q, %v", string(content), err)
	}
}

func TestForwardClientTLSConfigInsecureBranch(t *testing.T) {
	clearForwardEnv(t)
	t.Setenv("KVS_FORWARD_TLS_INSECURE_SKIP_VERIFY", "true")
	config, err := forwardClientTLSConfig(ForwardTLSConfig{})
	if err != nil {
		t.Fatalf("forwardClientTLSConfig: %v", err)
	}
	if !config.InsecureSkipVerify {
		t.Fatal("InsecureSkipVerify not honoured")
	}
}

func TestCloseTransportOnlyBranch(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	stream := &tcpStreamLayer{listener: listener, advertise: staticAddr{value: listener.Addr().String()}}
	transport := raft.NewNetworkTransport(stream, 1, time.Second, io.Discard)
	store := &Store{transport: transport}
	if err := store.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}

func TestClusterForwardingAndFailureBranches(t *testing.T) {
	nodes, cleanup := startTestCluster(t, 3)
	defer cleanup()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	leader := waitForClusterLeader(t, ctx, nodes)
	var follower *testClusterNode
	for _, node := range nodes {
		if node != leader && node.store.raft.State() == raft.Follower {
			follower = node
			break
		}
	}
	if follower == nil {
		t.Fatal("no follower found")
	}

	path := "/cluster/forward.yaml"
	if _, err := leader.store.UpsertFiles(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: path, Content: []byte("payload")}},
	}); err != nil {
		t.Fatalf("leader upsert: %v", err)
	}
	versions, err := follower.store.ListVersions(ctx, path)
	if err != nil || len(versions) != 1 {
		t.Fatalf("forwarded ListVersions = %v, %v", versions, err)
	}
	versioned, err := follower.store.GetVersion(ctx, path, versions[0].VersionID)
	if err != nil || string(versioned.Content) != "payload" {
		t.Fatalf("forwarded GetVersion = %+v, %v", versioned, err)
	}
	if _, err := follower.store.GetVersion(ctx, path, "missing"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("forwarded missing GetVersion error = %v", err)
	}
	if _, err := follower.store.ListVersions(ctx, "/missing"); err != nil {
		t.Fatalf("forwarded empty ListVersions: %v", err)
	}
	entries, err := follower.store.ListDir(ctx, "/cluster")
	if err != nil || len(entries) != 1 {
		t.Fatalf("forwarded ListDir = %+v, %v", entries, err)
	}
	info, err := follower.store.Stat(ctx, path)
	if err != nil || info.VersionID == "" {
		t.Fatalf("forwarded Stat = %+v, %v", info, err)
	}
	if got := follower.store.leaderNodeIDByAddress("unknown:1"); got != "" {
		t.Fatalf("leaderNodeIDByAddress(unknown) = %q", got)
	}

	if _, err := leader.store.UpsertFiles(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: "relative", Content: []byte("x")}},
	}); err == nil {
		t.Fatal("leader accepted an invalid upsert")
	}
	if _, err := leader.store.DeletePaths(ctx, kvsapi.DeleteBatch{
		Deletes: []kvsapi.PathDelete{{LogicalPath: "relative"}},
	}); err == nil {
		t.Fatal("leader accepted an invalid delete")
	}

	// Fall back to the raft configuration when the static alias maps are empty.
	savedNodeByRaft := follower.store.nodeByRaft
	savedAPByRaft := follower.store.apiByRaft
	follower.store.nodeByRaft = map[raft.ServerAddress]string{}
	follower.store.apiByRaft = map[raft.ServerAddress]string{}
	if _, err := follower.store.UpsertFiles(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: "/cluster/fallback.yaml", Content: []byte("fallback")}},
	}); err != nil {
		t.Fatalf("upsert via config fallback: %v", err)
	}
	if status := follower.store.Status(); status.LeaderID == "" {
		t.Fatalf("follower status missing leader id: %+v", status)
	}
	follower.store.nodeByRaft = savedNodeByRaft
	follower.store.apiByRaft = savedAPByRaft

	// fsm apply errors surface through applyCommand on the leader, and a
	// follower cannot apply commands locally.
	if _, err := leader.store.applyCommand(commandEnvelope{Op: "bogus"}); err == nil {
		t.Fatal("applyCommand accepted an unsupported op")
	}
	if _, err := follower.store.applyCommand(commandEnvelope{Op: "upsert", MutationBatch: &kvsapi.MutationBatch{}}); err == nil {
		t.Fatal("applyCommand succeeded on a follower")
	}

	// A local mutation that fails with a non-retryable error is returned as-is.
	if _, err := leader.store.mutateWithLeader(ctx, func() (kvsapi.BatchRevision, error) {
		return kvsapi.BatchRevision{}, errors.New("boom")
	}, nil); err == nil {
		t.Fatal("mutateWithLeader swallowed a local error")
	}
	// A forwarded non-retryable error is returned as-is.
	if _, err := follower.store.mutateWithLeader(ctx, nil, func(kvsv1.KVStoreClient) (kvsapi.BatchRevision, error) {
		return kvsapi.BatchRevision{}, errors.New("boom")
	}); err == nil {
		t.Fatal("mutateWithLeader swallowed a forwarded error")
	}
	// A retryable local error loops until the attempt budget is exhausted.
	if _, err := leader.store.mutateWithLeader(ctx, func() (kvsapi.BatchRevision, error) {
		return kvsapi.BatchRevision{}, kvsapi.ErrNotLeader
	}, nil); !errors.Is(err, kvsapi.ErrNotLeader) {
		t.Fatalf("mutateWithLeader retry error = %v, want ErrNotLeader", err)
	}

	// Waiting for a retry must observe context cancellation.
	retryCtx, retryCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer retryCancel()
	follower.store.nodeByRaft = map[raft.ServerAddress]string{}
	follower.store.apiByRaft = map[raft.ServerAddress]string{}
	follower.store.apiByNode = map[string]string{}
	_, err = follower.store.UpsertFiles(retryCtx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: "/cluster/cancel.yaml", Content: []byte("x")}},
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("cancelled retry error = %v, want DeadlineExceeded", err)
	}
}
