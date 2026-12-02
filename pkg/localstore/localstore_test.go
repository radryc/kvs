package localstore

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/radryc/kvs/pkg/kvsapi"
)

func TestOpenRejectsInvalidConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cfg  Config
	}{
		{name: "missing data dir", cfg: Config{MaxHotVersions: 2}},
		{name: "non-positive hot versions", cfg: Config{DataDir: t.TempDir(), MaxHotVersions: 0}},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if store, err := Open(tt.cfg); err == nil {
				if store != nil {
					_ = store.Close()
				}
				t.Fatal("expected an error for invalid config")
			}
		})
	}
}

func TestNilStoreHelpersAreSafe(t *testing.T) {
	t.Parallel()

	var store *Store
	if err := store.Close(); err != nil {
		t.Fatalf("nil Close returned error: %v", err)
	}
	if store.AsStore() != nil {
		t.Fatal("nil AsStore should return nil")
	}
	status := store.Status()
	if status.Enabled || status.Healthy || status.Mode != "disabled" || status.Role != "disabled" {
		t.Fatalf("unexpected nil status: %+v", status)
	}
	store.StartPurge(context.Background(), time.Second)
}

func TestStoreLifecycle(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	dataDir := filepath.Join(t.TempDir(), "kvs")
	store, err := Open(Config{DataDir: dataDir, MaxHotVersions: 2})
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	status := store.Status()
	if !status.Enabled || !status.Healthy || status.Mode != "local" || status.Role != "local" {
		t.Fatalf("unexpected status: %+v", status)
	}
	if status.PeerCount != 1 {
		t.Fatalf("expected peer count 1, got %d", status.PeerCount)
	}
	if store.AsStore() == nil {
		t.Fatal("AsStore returned nil for an open store")
	}

	watchCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	changes, err := store.Watch(watchCtx, []string{"/partitions/demo"})
	if err != nil {
		t.Fatalf("watch: %v", err)
	}

	batch, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
		Writes:  []kvsapi.PathWrite{{LogicalPath: "/partitions/demo/config.yaml", Content: []byte("v1")}},
		Context: kvsapi.MutationContext{PrincipalID: "tester", Reason: "seed"},
	})
	if err != nil {
		t.Fatalf("upsert: %v", err)
	}
	if len(batch.Files) != 1 {
		t.Fatalf("expected 1 file version, got %d", len(batch.Files))
	}
	versionID := batch.Files[0].VersionID

	select {
	case event := <-changes:
		if event.LogicalPath != "/partitions/demo/config.yaml" || event.Type != kvsapi.ChangeAdded {
			t.Fatalf("unexpected change event: %+v", event)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for change event")
	}

	content, err := store.ReadFile(ctx, "/partitions/demo/config.yaml")
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(content) != "v1" {
		t.Fatalf("unexpected content %q", content)
	}

	info, err := store.Stat(ctx, "/partitions/demo/config.yaml")
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if info.Path != "/partitions/demo/config.yaml" || info.VersionID != versionID {
		t.Fatalf("unexpected file info: %+v", info)
	}

	entries, err := store.ListDir(ctx, "/partitions/demo")
	if err != nil {
		t.Fatalf("list dir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name != "config.yaml" || entries[0].IsDir {
		t.Fatalf("unexpected dir entries: %+v", entries)
	}

	versions, err := store.ListVersions(ctx, "/partitions/demo/config.yaml")
	if err != nil {
		t.Fatalf("list versions: %v", err)
	}
	if len(versions) != 1 || versions[0].VersionID != versionID {
		t.Fatalf("unexpected versions: %+v", versions)
	}

	versioned, err := store.GetVersion(ctx, "/partitions/demo/config.yaml", versionID)
	if err != nil {
		t.Fatalf("get version: %v", err)
	}
	if string(versioned.Content) != "v1" {
		t.Fatalf("unexpected version content %q", versioned.Content)
	}

	if _, err := store.DeletePaths(ctx, kvsapi.DeleteBatch{
		Deletes: []kvsapi.PathDelete{{LogicalPath: "/partitions/demo/config.yaml"}},
	}); err != nil {
		t.Fatalf("delete: %v", err)
	}

	select {
	case event := <-changes:
		if event.Type != kvsapi.ChangeDeleted {
			t.Fatalf("expected delete event, got %+v", event)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for delete event")
	}

	if _, err := store.ReadFile(ctx, "/partitions/demo/config.yaml"); err == nil {
		t.Fatal("expected read of deleted path to fail")
	}

	// A long interval keeps the background purger idle while the store is
	// closed; a short interval races with Close inside pebble.
	store.StartPurge(ctx, time.Hour)

	if err := store.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
}
