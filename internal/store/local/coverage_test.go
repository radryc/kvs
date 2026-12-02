package local

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	kvsv1 "github.com/radryc/kvs/api/proto/kvs/v1"
	"github.com/radryc/kvs/pkg/kvsapi"
	"google.golang.org/protobuf/proto"
)

type fakeOffloader struct {
	blobs    map[string][]byte
	storeErr error
	fetchErr error
	fetched  []string
}

func (f *fakeOffloader) StoreBlob(_ context.Context, blobHash string, content []byte) error {
	if f.storeErr != nil {
		return f.storeErr
	}
	if f.blobs == nil {
		f.blobs = make(map[string][]byte)
	}
	f.blobs[blobHash] = append([]byte(nil), content...)
	return nil
}

func (f *fakeOffloader) FetchBlob(_ context.Context, blobHash string) ([]byte, error) {
	f.fetched = append(f.fetched, blobHash)
	if f.fetchErr != nil {
		return nil, f.fetchErr
	}
	content, ok := f.blobs[blobHash]
	if !ok {
		return nil, fs.ErrNotExist
	}
	return append([]byte(nil), content...), nil
}

func TestSnapshotRestoreRoundTrip(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t, 2)

	pathA := "/partitions/demo/config.yaml"
	pathB := "/partitions/demo/intents/nested/task.yaml"
	if _, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{
			{LogicalPath: pathA, Content: []byte("v1")},
			{LogicalPath: pathB, Content: []byte("intent")},
		},
	}); err != nil {
		t.Fatalf("seed upsert: %v", err)
	}
	// Create an archived blob so the snapshot walk exercises the archive skip.
	for _, value := range []string{"v2", "v3"} {
		if _, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
			Writes: []kvsapi.PathWrite{{LogicalPath: pathA, Content: []byte(value)}},
		}); err != nil {
			t.Fatalf("seed version %s: %v", value, err)
		}
	}
	if _, err := store.Purge(ctx); err != nil {
		t.Fatalf("purge before snapshot: %v", err)
	}

	var snapshot bytes.Buffer
	if err := store.Snapshot(&snapshot); err != nil {
		t.Fatalf("snapshot: %v", err)
	}
	if snapshot.Len() == 0 {
		t.Fatal("snapshot is empty")
	}
	if err := store.Restore(bytes.NewReader(snapshot.Bytes())); err != nil {
		t.Fatalf("restore: %v", err)
	}
	defer store.Close()

	content, err := store.ReadFile(ctx, pathA)
	if err != nil {
		t.Fatalf("read restored latest: %v", err)
	}
	if string(content) != "v3" {
		t.Fatalf("restored content = %q, want v3", string(content))
	}

	entries, err := store.ListDir(ctx, "/partitions/demo")
	if err != nil {
		t.Fatalf("list restored dir: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("restored entries = %d, want 2", len(entries))
	}
	if got := store.KeyCount(); got != 2 {
		t.Fatalf("restored key count = %d, want 2", got)
	}

	versions, err := store.ListVersions(ctx, pathA)
	if err != nil {
		t.Fatalf("list restored versions: %v", err)
	}
	if len(versions) != 3 {
		t.Fatalf("restored versions = %d, want 3", len(versions))
	}
	// The archived blob is intentionally excluded from snapshots; reading the
	// restored archive version must surface fs.ErrNotExist, not corrupt data.
	oldest := versions[len(versions)-1].VersionID
	if _, err := store.GetVersion(ctx, pathA, oldest); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("get archived version after restore error = %v, want fs.ErrNotExist", err)
	}
}

func TestRestoreRejectsEscapingAndUnsupportedEntries(t *testing.T) {
	ctx := context.Background()

	t.Run("escaping path", func(t *testing.T) {
		store := openTestStore(t, 2)
		var buf bytes.Buffer
		tw := tar.NewWriter(&buf)
		payload := []byte("escape")
		if err := tw.WriteHeader(&tar.Header{Name: "../escape.txt", Mode: 0o644, Size: int64(len(payload)), Typeflag: tar.TypeReg}); err != nil {
			t.Fatalf("write header: %v", err)
		}
		if _, err := tw.Write(payload); err != nil {
			t.Fatalf("write payload: %v", err)
		}
		if err := tw.Close(); err != nil {
			t.Fatalf("close tar: %v", err)
		}
		if err := store.Restore(&buf); err == nil {
			t.Fatal("expected restore to reject escaping path")
		}
	})

	t.Run("unsupported entry type", func(t *testing.T) {
		store := openTestStore(t, 2)
		var buf bytes.Buffer
		tw := tar.NewWriter(&buf)
		if err := tw.WriteHeader(&tar.Header{Name: "link", Mode: 0o777, Typeflag: tar.TypeSymlink, Linkname: "/etc/passwd"}); err != nil {
			t.Fatalf("write header: %v", err)
		}
		if err := tw.Close(); err != nil {
			t.Fatalf("close tar: %v", err)
		}
		if err := store.Restore(&buf); err == nil {
			t.Fatal("expected restore to reject unsupported entry type")
		}
	})

	t.Run("malformed stream", func(t *testing.T) {
		store := openTestStore(t, 2)
		if err := store.Restore(strings.NewReader("not a tar stream")); err == nil {
			t.Fatal("expected restore to reject malformed tar stream")
		}
		_ = ctx
	})
}

func TestPurgeOffloadsToFetcher(t *testing.T) {
	ctx := context.Background()
	offloader := &fakeOffloader{}
	dataDir := t.TempDir()
	store, err := Open(Config{DataDir: dataDir, MaxHotVersions: 1, Offloader: offloader})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	path := "/partitions/demo/config.yaml"
	versions := make([]string, 0, 3)
	for _, value := range []string{"v1", "v2", "v3"} {
		resp, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
			Writes: []kvsapi.PathWrite{{LogicalPath: path, Content: []byte(value)}},
		})
		if err != nil {
			t.Fatalf("upsert %s: %v", value, err)
		}
		versions = append(versions, versionForPath(t, resp, path))
	}

	report, err := store.Purge(ctx)
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if report.OffloadedVersions != 2 {
		t.Fatalf("offloaded = %d, want 2", report.OffloadedVersions)
	}
	if len(offloader.blobs) != 2 {
		t.Fatalf("offloader blobs = %d, want 2", len(offloader.blobs))
	}

	// The two old hot blobs must be gone and served from the fetcher instead.
	if _, err := osStat(store.hotBlobPath(versions[0])); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("old hot blob still present: %v", err)
	}
	versioned, err := store.GetVersion(ctx, path, versions[0])
	if err != nil {
		t.Fatalf("get offloaded version: %v", err)
	}
	if string(versioned.Content) != "v1" {
		t.Fatalf("offloaded content = %q, want v1", string(versioned.Content))
	}
	if len(offloader.fetched) == 0 {
		t.Fatal("expected fetcher to be consulted")
	}

	// A second purge must skip already-offloaded manifests.
	report, err = store.Purge(ctx)
	if err != nil {
		t.Fatalf("second purge: %v", err)
	}
	if report.OffloadedVersions != 0 {
		t.Fatalf("second purge offloaded = %d, want 0", report.OffloadedVersions)
	}
}

func TestPurgeOffloadFailureAndUnreadableBlob(t *testing.T) {
	ctx := context.Background()
	offloader := &fakeOffloader{storeErr: errors.New("upload failed")}
	store, err := Open(Config{DataDir: t.TempDir(), MaxHotVersions: 1, Offloader: offloader})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	path := "/partitions/demo/config.yaml"
	var first string
	for i, value := range []string{"v1", "v2", "v3"} {
		resp, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
			Writes: []kvsapi.PathWrite{{LogicalPath: path, Content: []byte(value)}},
		})
		if err != nil {
			t.Fatalf("upsert %s: %v", value, err)
		}
		if i == 0 {
			first = versionForPath(t, resp, path)
		}
	}
	// Remove the oldest blob so Purge has to skip an unreadable manifest.
	if err := os.Remove(store.hotBlobPath(first)); err != nil {
		t.Fatalf("remove first blob: %v", err)
	}

	report, err := store.Purge(ctx)
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if report.OffloadedVersions != 0 {
		t.Fatalf("offloaded = %d, want 0 when upload/read fails", report.OffloadedVersions)
	}
}

func TestPurgeDeletesBeyondArchiveLimit(t *testing.T) {
	ctx := context.Background()
	store, err := Open(Config{DataDir: t.TempDir(), MaxHotVersions: 1, MaxArchivedVersions: 1})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	path := "/partitions/demo/config.yaml"
	versions := make([]string, 0, 4)
	for _, value := range []string{"v1", "v2", "v3", "v4"} {
		resp, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
			Writes: []kvsapi.PathWrite{{LogicalPath: path, Content: []byte(value)}},
		})
		if err != nil {
			t.Fatalf("upsert %s: %v", value, err)
		}
		versions = append(versions, versionForPath(t, resp, path))
	}

	report, err := store.Purge(ctx)
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if report.ArchivedVersions != 1 || report.DeletedVersions != 2 {
		t.Fatalf("report = %+v, want 1 archived and 2 deleted", report)
	}

	for _, versionID := range versions[:2] {
		manifest, err := store.loadManifest(versionKey(path, versionID))
		if err != nil {
			t.Fatalf("load manifest %s: %v", versionID, err)
		}
		if manifest.BlobPath != "" {
			t.Fatalf("deleted version %s still has blob path %q", versionID, manifest.BlobPath)
		}
		if _, err := store.GetVersion(ctx, path, versionID); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("get deleted version %s error = %v, want fs.ErrNotExist", versionID, err)
		}
	}

	// A second purge has nothing left to move.
	report, err = store.Purge(ctx)
	if err != nil {
		t.Fatalf("second purge: %v", err)
	}
	if report != (PurgeReport{}) {
		t.Fatalf("second purge report = %+v, want zero", report)
	}
}

func TestReadBlobErrorBranches(t *testing.T) {
	ctx := context.Background()

	noOffloader := openTestStore(t, 1)
	defer noOffloader.Close()
	if _, err := noOffloader.readBlob(&versionManifest{StorageClass: storageOffloaded, Version: kvsapi.FileVersion{VersionID: "v1"}}); err == nil {
		t.Fatal("expected error reading offloaded blob without offloader")
	}

	offloader := &fakeOffloader{}
	withOffloader, err := Open(Config{DataDir: t.TempDir(), MaxHotVersions: 1, Offloader: offloader})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer withOffloader.Close()
	if _, err := withOffloader.readBlob(&versionManifest{StorageClass: storageOffloaded, Version: kvsapi.FileVersion{VersionID: "v1"}}); err == nil {
		t.Fatal("expected error for offloaded blob without content hash")
	}

	if _, err := noOffloader.readBlob(&versionManifest{StorageClass: storageHot}); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("empty blob path error = %v, want fs.ErrNotExist", err)
	}

	// A missing hot blob surfaces the underlying os error.
	if _, err := noOffloader.readBlob(&versionManifest{StorageClass: storageHot, BlobPath: filepath.Join(t.TempDir(), "missing.blob")}); err == nil {
		t.Fatal("expected error reading a missing hot blob")
	}

	offloader.fetchErr = errors.New("fetch failed")
	manifest := &versionManifest{
		StorageClass: storageOffloaded,
		Version:      kvsapi.FileVersion{VersionID: "v1", ContentSHA256: "deadbeef"},
	}
	if _, err := withOffloader.readBlob(manifest); !errors.Is(err, offloader.fetchErr) {
		t.Fatalf("fetch error = %v, want %v", err, offloader.fetchErr)
	}
	_ = ctx
}

func TestInvalidLogicalPathsAreRejected(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t, 2)
	defer store.Close()

	if _, err := store.ReadFile(ctx, ""); err == nil {
		t.Fatal("ReadFile accepted empty path")
	}
	if _, err := store.ReadFile(ctx, "relative/path"); err == nil {
		t.Fatal("ReadFile accepted relative path")
	}
	if _, err := store.ListDir(ctx, ""); err == nil {
		t.Fatal("ListDir accepted empty path")
	}
	if _, err := store.Stat(ctx, ""); err == nil {
		t.Fatal("Stat accepted empty path")
	}
	if _, err := store.Watch(ctx, []string{"relative"}); err == nil {
		t.Fatal("Watch accepted relative prefix")
	}
	if _, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: "", Content: []byte("x")}},
	}); err == nil {
		t.Fatal("UpsertFiles accepted empty path")
	}
	if _, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{
			{LogicalPath: "/a", Content: []byte("1")},
			{LogicalPath: "/a", Content: []byte("2")},
		},
	}); err == nil {
		t.Fatal("UpsertFiles accepted duplicate paths")
	}
	if _, err := store.DeletePaths(ctx, kvsapi.DeleteBatch{
		Deletes: []kvsapi.PathDelete{{LogicalPath: "relative"}},
	}); err == nil {
		t.Fatal("DeletePaths accepted relative path")
	}
	if _, err := store.ListVersions(ctx, "relative"); err == nil {
		t.Fatal("ListVersions accepted relative path")
	}
	if _, err := store.GetVersion(ctx, "relative", "v1"); err == nil {
		t.Fatal("GetVersion accepted relative path")
	}
}

func TestValidateBatches(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t, 2)
	defer store.Close()

	resp, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: "/validated/a.yaml", Content: []byte("v1")}},
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	versionID := versionForPath(t, resp, "/validated/a.yaml")

	if err := store.ValidateUpsertBatch(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: "/validated/a.yaml", ExpectedVersionID: "wrong"}},
	}); !errors.Is(err, kvsapi.ErrConflict) {
		t.Fatalf("ValidateUpsertBatch conflict error = %v, want ErrConflict", err)
	}
	if err := store.ValidateUpsertBatch(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{
			{LogicalPath: "/validated/b.yaml"},
			{LogicalPath: "/validated/b.yaml"},
		},
	}); err == nil {
		t.Fatal("ValidateUpsertBatch accepted duplicate paths")
	}
	if err := store.ValidateUpsertBatch(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: "relative"}},
	}); err == nil {
		t.Fatal("ValidateUpsertBatch accepted relative path")
	}

	if err := store.ValidateDeleteBatch(ctx, kvsapi.DeleteBatch{
		Deletes: []kvsapi.PathDelete{{LogicalPath: "/validated/a.yaml", ExpectedVersionID: "wrong"}},
	}); !errors.Is(err, kvsapi.ErrConflict) {
		t.Fatalf("ValidateDeleteBatch conflict error = %v, want ErrConflict", err)
	}
	if err := store.ValidateDeleteBatch(ctx, kvsapi.DeleteBatch{
		Deletes: []kvsapi.PathDelete{
			{LogicalPath: "/validated/c.yaml"},
			{LogicalPath: "/validated/c.yaml"},
		},
	}); err == nil {
		t.Fatal("ValidateDeleteBatch accepted duplicate paths")
	}
	if err := store.ValidateDeleteBatch(ctx, kvsapi.DeleteBatch{
		Deletes: []kvsapi.PathDelete{{LogicalPath: "relative"}},
	}); err == nil {
		t.Fatal("ValidateDeleteBatch accepted relative path")
	}
	_ = versionID
}

func TestEmptyUpsertBatchReturnsVersion(t *testing.T) {
	store := openTestStore(t, 2)
	defer store.Close()

	batch, err := store.UpsertFiles(context.Background(), kvsapi.MutationBatch{})
	if err != nil {
		t.Fatalf("empty upsert: %v", err)
	}
	if batch.BatchRevisionID == "" {
		t.Fatal("empty upsert returned no batch revision id")
	}
	if len(batch.Files) != 0 {
		t.Fatalf("empty upsert returned %d files", len(batch.Files))
	}
}

func TestCloseIsIdempotentAndWatchAfterClose(t *testing.T) {
	store := openTestStore(t, 2)
	if err := store.Close(); err != nil {
		t.Fatalf("first close: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}

	ch, err := store.Watch(context.Background(), []string{"/"})
	if err != nil {
		t.Fatalf("watch after close: %v", err)
	}
	if _, ok := <-ch; ok {
		t.Fatal("watch after close returned an open channel with events")
	}
}

func TestWatcherQueueOverflowClosesSubscription(t *testing.T) {
	ctx := context.Background()
	dataDir := t.TempDir()
	store, err := Open(Config{DataDir: dataDir, MaxHotVersions: 2, WatcherQueueSize: 1})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	ch, err := store.Watch(ctx, []string{"/"})
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	for _, value := range []string{"v1", "v2"} {
		if _, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
			Writes: []kvsapi.PathWrite{{LogicalPath: "/overflow/file.yaml", Content: []byte(value)}},
		}); err != nil {
			t.Fatalf("upsert %s: %v", value, err)
		}
	}

	if event, ok := <-ch; !ok {
		t.Fatal("first event missing before overflow")
	} else if event.Type != kvsapi.ChangeAdded {
		t.Fatalf("first event = %+v, want Added", event)
	}
	if _, ok := <-ch; ok {
		t.Fatal("expected overflowed watcher channel to be closed")
	}

	store.watchMu.Lock()
	remaining := len(store.watchers)
	store.watchMu.Unlock()
	if remaining != 0 {
		t.Fatalf("watchers after overflow = %d, want 0", remaining)
	}
}

func TestStartPurgeStopsOnCancel(t *testing.T) {
	store := openTestStore(t, 1)
	defer store.Close()

	ctx, cancel := context.WithCancel(context.Background())
	store.StartPurge(ctx, 0) // exercises the default interval branch
	cancel()
	time.Sleep(10 * time.Millisecond)

	ctx, cancel = context.WithCancel(context.Background())
	store.StartPurge(ctx, 5*time.Millisecond)
	time.Sleep(30 * time.Millisecond)
	cancel()
	time.Sleep(10 * time.Millisecond)
}

func TestOpenConfigurationErrors(t *testing.T) {
	if _, err := Open(Config{}); err == nil {
		t.Fatal("Open accepted empty data dir")
	}
	if _, err := Open(Config{DataDir: t.TempDir()}); err == nil {
		t.Fatal("Open accepted zero max hot versions")
	}

	fileAsDir := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(fileAsDir, []byte("x"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	if _, err := Open(Config{DataDir: fileAsDir, MaxHotVersions: 1}); err == nil {
		t.Fatal("Open accepted a data dir that is a file")
	}

	// A regular file where the pebble metadata directory belongs makes
	// pebble.Open fail.
	dataDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dataDir, "meta"), []byte("x"), 0o600); err != nil {
		t.Fatalf("write meta file: %v", err)
	}
	if _, err := Open(Config{DataDir: dataDir, MaxHotVersions: 1}); err == nil {
		t.Fatal("Open accepted a metadata dir that is a file")
	}
}

func TestOpenDetectsCorruptManifest(t *testing.T) {
	dataDir := t.TempDir()
	store, err := Open(Config{DataDir: dataDir, MaxHotVersions: 1})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	if err := store.Close(); err != nil {
		t.Fatalf("close store: %v", err)
	}

	db, err := openMetaDB(filepath.Join(dataDir, "meta"))
	if err != nil {
		t.Fatalf("open meta db: %v", err)
	}
	if err := db.Set(latestKey("/corrupt/key"), []byte("not-a-manifest"), nil); err != nil {
		t.Fatalf("write corrupt manifest: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close meta db: %v", err)
	}

	if _, err := Open(Config{DataDir: dataDir, MaxHotVersions: 1}); err == nil {
		t.Fatal("Open succeeded with a corrupt manifest")
	}
}

func TestEnsureDirIndexBackfillAndErrors(t *testing.T) {
	t.Run("backfill", func(t *testing.T) {
		store := openTestStore(t, 2)
		defer store.Close()

		if _, err := store.UpsertFiles(context.Background(), kvsapi.MutationBatch{
			Writes: []kvsapi.PathWrite{{LogicalPath: "/backfill/a/b.yaml", Content: []byte("x")}},
		}); err != nil {
			t.Fatalf("seed: %v", err)
		}
		if _, err := store.UpsertFiles(context.Background(), kvsapi.MutationBatch{
			Writes: []kvsapi.PathWrite{{LogicalPath: "/backfill/live.yaml", Content: []byte("live")}},
		}); err != nil {
			t.Fatalf("seed live: %v", err)
		}
		if _, err := store.DeletePaths(context.Background(), kvsapi.DeleteBatch{
			Deletes: []kvsapi.PathDelete{{LogicalPath: "/backfill/a/b.yaml"}},
		}); err != nil {
			t.Fatalf("delete: %v", err)
		}
		// Remove the marker so the next ensureDirIndex run rebuilds the index
		// from the latest keys (including the tombstone entry).
		if err := store.db.Delete([]byte(dirIndexMarkerKey), nil); err != nil {
			t.Fatalf("delete marker: %v", err)
		}
		store.dirIndexReady.Store(false)
		if err := store.ensureDirIndex(); err != nil {
			t.Fatalf("ensureDirIndex: %v", err)
		}
		if !store.dirIndexReady.Load() {
			t.Fatal("dirIndexReady not set after backfill")
		}
	})

	t.Run("corrupt manifest", func(t *testing.T) {
		store := openTestStore(t, 2)
		defer store.Close()
		if err := store.db.Set(latestKey("/corrupt"), []byte("not-a-manifest"), nil); err != nil {
			t.Fatalf("write corrupt manifest: %v", err)
		}
		if err := store.db.Delete([]byte(dirIndexMarkerKey), nil); err != nil {
			t.Fatalf("delete marker: %v", err)
		}
		if err := store.ensureDirIndex(); err == nil {
			t.Fatal("expected ensureDirIndex to fail on corrupt manifest")
		}
	})
}

func TestCountActiveKeysAndKeyCountEdgeCases(t *testing.T) {
	var nilStore *Store
	if got, err := nilStore.countActiveKeys(); err != nil || got != 0 {
		t.Fatalf("nil countActiveKeys = %d, %v", got, err)
	}
	if got := nilStore.KeyCount(); got != 0 {
		t.Fatalf("nil KeyCount = %d, want 0", got)
	}
	empty := &Store{}
	if got, err := empty.countActiveKeys(); err != nil || got != 0 {
		t.Fatalf("empty countActiveKeys = %d, %v", got, err)
	}
}

func TestWriteAndMoveFileAtomicErrors(t *testing.T) {
	dir := t.TempDir()
	blocker := filepath.Join(dir, "blocker")
	if err := os.WriteFile(blocker, []byte("x"), 0o600); err != nil {
		t.Fatalf("write blocker: %v", err)
	}
	if err := writeFileAtomic(filepath.Join(blocker, "file.blob"), []byte("data")); err == nil {
		t.Fatal("writeFileAtomic succeeded under a regular file")
	}
	if err := moveFileAtomic(filepath.Join(dir, "missing.blob"), filepath.Join(blocker, "dst.blob")); err == nil {
		t.Fatal("moveFileAtomic succeeded under a regular file")
	}

	created := filepath.Join(dir, "created.blob")
	if err := os.WriteFile(created, []byte("x"), 0o600); err != nil {
		t.Fatalf("write created: %v", err)
	}
	store := &Store{}
	store.cleanupFiles([]string{created})
	if _, err := os.Stat(created); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("cleanupFiles left file behind: %v", err)
	}

	created = filepath.Join(dir, "created2.blob")
	if err := os.WriteFile(created, []byte("x"), 0o600); err != nil {
		t.Fatalf("write created: %v", err)
	}
	batch := &preparedWriteBatch{createdFiles: []string{created}}
	batch.cleanupCreatedFiles()
	if _, err := os.Stat(created); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("cleanupCreatedFiles left file behind: %v", err)
	}
}

func TestPrepareWritesFailureCleansUp(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t, 2)
	defer store.Close()

	// Replace the hot blob directory with a regular file so the per-version
	// blob write fails after validation succeeds.
	if err := os.RemoveAll(store.hotDir); err != nil {
		t.Fatalf("remove hot dir: %v", err)
	}
	if err := os.WriteFile(store.hotDir, []byte("x"), 0o600); err != nil {
		t.Fatalf("replace hot dir: %v", err)
	}
	if _, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: "/prepare/file.yaml", Content: []byte("x")}},
	}); err == nil {
		t.Fatal("UpsertFiles succeeded with an unwritable hot dir")
	}
}

func TestManifestEncodingErrors(t *testing.T) {
	if _, err := decodeManifest([]byte{0xff, 0xff}); err == nil {
		t.Fatal("decodeManifest accepted invalid protobuf")
	}
	empty, err := proto.Marshal(&kvsv1.VersionManifest{})
	if err != nil {
		t.Fatalf("marshal empty manifest: %v", err)
	}
	if _, err := decodeManifest(empty); err == nil {
		t.Fatal("decodeManifest accepted manifest without version")
	}

	withoutTime, err := proto.Marshal(&kvsv1.VersionManifest{Version: &kvsv1.FileVersion{LogicalPath: "/x", VersionId: "v1"}})
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	decoded, err := decodeManifest(withoutTime)
	if err != nil {
		t.Fatalf("decodeManifest: %v", err)
	}
	if !decoded.Version.CommittedAt.IsZero() {
		t.Fatalf("expected zero commit time, got %v", decoded.Version.CommittedAt)
	}
}

func TestPathHelpers(t *testing.T) {
	if got := prefixUpperBound(nil); got != nil {
		t.Fatalf("prefixUpperBound(nil) = %v, want nil", got)
	}
	if got := prefixUpperBound([]byte{0xff, 0xff}); got != nil {
		t.Fatalf("prefixUpperBound(all-0xff) = %v, want nil", got)
	}
	if got := string(prefixUpperBound([]byte("ab"))); got != "ac" {
		t.Fatalf("prefixUpperBound(ab) = %q, want ac", got)
	}

	normalizeTests := []struct {
		in      string
		want    string
		wantErr bool
	}{
		{in: "", wantErr: true},
		{in: "relative", wantErr: true},
		{in: "/a/./b/../c", want: "/a/c"},
		{in: "/", want: "/"},
	}
	for _, tc := range normalizeTests {
		got, err := normalizePath(tc.in)
		if tc.wantErr {
			if err == nil {
				t.Fatalf("normalizePath(%q) = %q, want error", tc.in, got)
			}
			continue
		}
		if err != nil || got != tc.want {
			t.Fatalf("normalizePath(%q) = %q, %v; want %q", tc.in, got, err, tc.want)
		}
	}

	childTests := []struct {
		dir, candidate string
		name           string
		isDir, ok      bool
	}{
		{dir: "/a", candidate: "/a", ok: false},
		{dir: "/a", candidate: "/b", ok: false},
		{dir: "/a", candidate: "/a/", ok: false},
		{dir: "/a", candidate: "/a/b.yaml", name: "b.yaml", ok: true},
		{dir: "/a", candidate: "/a/nested/b.yaml", name: "nested", isDir: true, ok: true},
		{dir: "/", candidate: "/a", name: "a", ok: true},
		{dir: "/", candidate: "/a/b", name: "a", isDir: true, ok: true},
	}
	for _, tc := range childTests {
		name, isDir, ok := childOf(tc.dir, tc.candidate)
		if ok != tc.ok || name != tc.name || isDir != tc.isDir {
			t.Fatalf("childOf(%q, %q) = (%q, %v, %v), want (%q, %v, %v)",
				tc.dir, tc.candidate, name, isDir, ok, tc.name, tc.isDir, tc.ok)
		}
	}

	matchTests := []struct {
		prefixes []string
		path     string
		want     bool
	}{
		{prefixes: nil, path: "/any", want: true},
		{prefixes: []string{"/"}, path: "/any", want: true},
		{prefixes: []string{"/a"}, path: "/a", want: true},
		{prefixes: []string{"/a"}, path: "/a/b", want: true},
		{prefixes: []string{"/a"}, path: "/ab", want: false},
		{prefixes: []string{"/a", "/b"}, path: "/c", want: false},
	}
	for _, tc := range matchTests {
		if got := watcherMatches(tc.prefixes, tc.path); got != tc.want {
			t.Fatalf("watcherMatches(%v, %q) = %v, want %v", tc.prefixes, tc.path, got, tc.want)
		}
	}
}

func TestDirIndexHelpers(t *testing.T) {
	if isDir, size := decodeDirIndexValue(nil); isDir || size != 0 {
		t.Fatalf("decodeDirIndexValue(nil) = %v, %d", isDir, size)
	}
	if got := string(dirIndexPrefix("/a")); got != "dir\x00/a\x00" {
		t.Fatalf("dirIndexPrefix = %q", got)
	}

	// path.Base "." and "/" must be ignored by the index writers.
	store := openTestStore(t, 1)
	defer store.Close()
	batch := store.db.NewBatch()
	defer batch.Close()
	addDirIndexEntries(batch, "/", false, 0)
	addDirIndexEntries(batch, ".", false, 0)
	deleteDirIndexEntry(batch, "/")
	deleteDirIndexEntry(batch, ".")
}

func TestListDirInvalidEntryIsSkipped(t *testing.T) {
	store := openTestStore(t, 1)
	defer store.Close()
	// A value shorter than the index value size is decoded as a non-directory.
	if err := store.db.Set(dirIndexKey("/short", "entry"), []byte{1}, nil); err != nil {
		t.Fatalf("write short index value: %v", err)
	}
	entries, err := store.ListDir(context.Background(), "/short")
	if err != nil {
		t.Fatalf("ListDir: %v", err)
	}
	if len(entries) != 1 || entries[0].IsDir || entries[0].Size != 0 {
		t.Fatalf("unexpected entries: %+v", entries)
	}
}

func TestUpsertDeleteWatchMultiplePrefixes(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t, 2)
	defer store.Close()

	ch, err := store.Watch(ctx, []string{"/a", "/b"})
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	if _, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{
			{LogicalPath: "/a/file.yaml", Content: []byte("a")},
			{LogicalPath: "/b/file.yaml", Content: []byte("b")},
			{LogicalPath: "/c/file.yaml", Content: []byte("c")},
		},
	}); err != nil {
		t.Fatalf("upsert: %v", err)
	}
	seen := map[string]bool{}
	for i := 0; i < 2; i++ {
		select {
		case event := <-ch:
			seen[event.LogicalPath] = true
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for watch events")
		}
	}
	if !seen["/a/file.yaml"] || !seen["/b/file.yaml"] {
		t.Fatalf("missing expected watch events: %v", seen)
	}
	select {
	case event := <-ch:
		t.Fatalf("unexpected event for unmatched prefix: %+v", event)
	default:
	}
	_ = fmt.Sprintf
}

type failingWriter struct{}

func (failingWriter) Write(p []byte) (int, error) { return 0, errors.New("write failed") }

func TestSnapshotPropagatesWalkAndWriteErrors(t *testing.T) {
	t.Run("writer error", func(t *testing.T) {
		store := openTestStore(t, 1)
		defer store.Close()
		if _, err := store.UpsertFiles(context.Background(), kvsapi.MutationBatch{
			Writes: []kvsapi.PathWrite{{LogicalPath: "/snapshot/file.yaml", Content: []byte("x")}},
		}); err != nil {
			t.Fatalf("seed: %v", err)
		}
		if err := store.Snapshot(failingWriter{}); err == nil {
			t.Fatal("expected snapshot to propagate writer error")
		}
	})

}

func buildTar(t *testing.T, entries ...tar.Header) []byte {
	t.Helper()
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	for _, header := range entries {
		payload := []byte(nil)
		if header.Typeflag == tar.TypeReg {
			payload = bytes.Repeat([]byte("x"), 256)
		}
		header.Size = int64(len(payload))
		if err := tw.WriteHeader(&header); err != nil {
			t.Fatalf("write header: %v", err)
		}
		if len(payload) > 0 {
			if _, err := tw.Write(payload); err != nil {
				t.Fatalf("write payload: %v", err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatalf("close tar: %v", err)
	}
	return buf.Bytes()
}

func TestRestoreEntryErrors(t *testing.T) {
	regular := func(name string) tar.Header {
		return tar.Header{Name: name, Mode: 0o644, Typeflag: tar.TypeReg}
	}
	directory := func(name string) tar.Header {
		return tar.Header{Name: name, Mode: 0o755, Typeflag: tar.TypeDir}
	}

	tests := []struct {
		name    string
		entries []tar.Header
	}{
		{name: "dir under file", entries: []tar.Header{regular("x"), directory("x/y")}},
		{name: "file under file", entries: []tar.Header{regular("x"), regular("x/y")}},
		{name: "file over directory", entries: []tar.Header{directory("d"), regular("d")}},
		{name: "metadata lock directory", entries: []tar.Header{directory("meta/LOCK")}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			store := openTestStore(t, 1)
			stream := buildTar(t, tc.entries...)
			if err := store.Restore(bytes.NewReader(stream)); err == nil {
				t.Fatal("expected restore to fail")
			}
		})
	}

	t.Run("truncated regular entry", func(t *testing.T) {
		store := openTestStore(t, 1)
		full := buildTar(t, regular("big"))
		if err := store.Restore(bytes.NewReader(full[:512+10])); err == nil {
			t.Fatal("expected restore to fail on truncated entry")
		}
	})
}

func TestOpenMetaDBDirectoryFailure(t *testing.T) {
	dataDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dataDir, "meta", "LOCK"), 0o755); err != nil {
		t.Fatalf("mkdir lock dir: %v", err)
	}
	if _, err := Open(Config{DataDir: dataDir, MaxHotVersions: 1}); err == nil {
		t.Fatal("Open succeeded with a directory at the pebble LOCK path")
	}
}

func TestReadStatGetVersionCorruptManifest(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t, 2)
	defer store.Close()

	if err := store.db.Set(latestKey("/corrupt/read"), []byte{0xff}, nil); err != nil {
		t.Fatalf("write corrupt manifest: %v", err)
	}
	if _, err := store.ReadFile(ctx, "/corrupt/read"); err == nil {
		t.Fatal("ReadFile accepted a corrupt manifest")
	}
	if _, err := store.Stat(ctx, "/corrupt/read"); err == nil {
		t.Fatal("Stat accepted a corrupt manifest")
	}
	if err := store.db.Set(latestKey("/corrupt/delete"), []byte{0xff}, nil); err != nil {
		t.Fatalf("write corrupt manifest: %v", err)
	}
	if _, err := store.DeletePaths(ctx, kvsapi.DeleteBatch{
		Deletes: []kvsapi.PathDelete{{LogicalPath: "/corrupt/delete"}},
	}); err == nil {
		t.Fatal("DeletePaths accepted a corrupt latest manifest")
	}
	if _, err := store.GetVersion(ctx, "/missing", "v-missing"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("GetVersion missing error = %v, want fs.ErrNotExist", err)
	}

	// Stat on a tombstoned key must report not-exist.
	resp, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: "/stat/tombstone.yaml", Content: []byte("x")}},
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	if _, err := store.DeletePaths(ctx, kvsapi.DeleteBatch{
		Deletes: []kvsapi.PathDelete{{LogicalPath: "/stat/tombstone.yaml", ExpectedVersionID: versionForPath(t, resp, "/stat/tombstone.yaml")}},
	}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := store.Stat(ctx, "/stat/tombstone.yaml"); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("Stat tombstone error = %v, want fs.ErrNotExist", err)
	}
}

func TestWatchCancelRemovesSubscription(t *testing.T) {
	store := openTestStore(t, 1)
	defer store.Close()

	ctx, cancel := context.WithCancel(context.Background())
	ch, err := store.Watch(ctx, []string{"/"})
	if err != nil {
		t.Fatalf("watch: %v", err)
	}
	cancel()
	select {
	case _, ok := <-ch:
		if ok {
			t.Fatal("expected cancelled watch channel to close")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for cancelled watch to close")
	}
}

func TestPurgeSkipsTombstonedPaths(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t, 1)
	defer store.Close()

	path := "/purge/tombstoned.yaml"
	resp, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: path, Content: []byte("x")}},
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	if _, err := store.DeletePaths(ctx, kvsapi.DeleteBatch{
		Deletes: []kvsapi.PathDelete{{LogicalPath: path, ExpectedVersionID: versionForPath(t, resp, path)}},
	}); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := store.Purge(ctx); err != nil {
		t.Fatalf("purge: %v", err)
	}
}

func TestPurgeComputesMissingContentHash(t *testing.T) {
	ctx := context.Background()
	offloader := &fakeOffloader{}
	store, err := Open(Config{DataDir: t.TempDir(), MaxHotVersions: 1, Offloader: offloader})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	path := "/purge/hash.yaml"
	var first string
	for i, value := range []string{"v1", "v2", "v3"} {
		resp, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
			Writes: []kvsapi.PathWrite{{LogicalPath: path, Content: []byte(value)}},
		})
		if err != nil {
			t.Fatalf("upsert %s: %v", value, err)
		}
		if i == 0 {
			first = versionForPath(t, resp, path)
		}
	}
	manifest, err := store.loadManifest(versionKey(path, first))
	if err != nil {
		t.Fatalf("load manifest: %v", err)
	}
	manifest.Version.ContentSHA256 = ""
	encoded, err := encodeManifest(*manifest)
	if err != nil {
		t.Fatalf("encode manifest: %v", err)
	}
	if err := store.db.Set(versionKey(path, first), encoded, nil); err != nil {
		t.Fatalf("rewrite manifest: %v", err)
	}

	report, err := store.Purge(ctx)
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if report.OffloadedVersions != 2 {
		t.Fatalf("offloaded = %d, want 2", report.OffloadedVersions)
	}
}

func TestListDirSortsSameKindEntries(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t, 1)
	defer store.Close()
	if err := store.db.Set(dirIndexKey("/sort", "b"), encodeDirIndexValue(false, 2), nil); err != nil {
		t.Fatalf("write index: %v", err)
	}
	if err := store.db.Set(dirIndexKey("/sort", "a"), encodeDirIndexValue(false, 1), nil); err != nil {
		t.Fatalf("write index: %v", err)
	}
	entries, err := store.ListDir(ctx, "/sort")
	if err != nil {
		t.Fatalf("list dir: %v", err)
	}
	if len(entries) != 2 || entries[0].Name != "a" || entries[1].Name != "b" {
		t.Fatalf("unexpected sorted entries: %+v", entries)
	}

	// The bare directory prefix key must be ignored by the iterator.
	if err := store.db.Set(dirIndexPrefix("/empty"), encodeDirIndexValue(true, 0), nil); err != nil {
		t.Fatalf("write prefix key: %v", err)
	}
	entries, err = store.ListDir(ctx, "/empty")
	if err != nil {
		t.Fatalf("list empty dir: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("prefix key leaked into entries: %+v", entries)
	}
}

func TestWriteFileAtomicTempPathIsDirectory(t *testing.T) {
	dir := t.TempDir()
	target := filepath.Join(dir, "blob")
	if err := os.Mkdir(target+".tmp", 0o755); err != nil {
		t.Fatalf("mkdir temp path: %v", err)
	}
	if err := writeFileAtomic(target, []byte("data")); err == nil {
		t.Fatal("writeFileAtomic succeeded with a directory at the temp path")
	}
}

func TestStatReturnsFileInfo(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t, 2)
	defer store.Close()

	path := "/stat/file.yaml"
	resp, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: path, Content: []byte("payload")}},
	})
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	info, err := store.Stat(ctx, path)
	if err != nil {
		t.Fatalf("stat: %v", err)
	}
	if info.Path != path || info.Size != int64(len("payload")) || info.VersionID != versionForPath(t, resp, path) {
		t.Fatalf("unexpected stat info: %+v", info)
	}
}

func TestValidateUpsertCorruptLatest(t *testing.T) {
	store := openTestStore(t, 1)
	defer store.Close()
	if err := store.db.Set(latestKey("/corrupt/validate"), []byte{0xff}, nil); err != nil {
		t.Fatalf("write corrupt manifest: %v", err)
	}
	if err := store.ValidateUpsertBatch(context.Background(), kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: "/corrupt/validate"}},
	}); err == nil {
		t.Fatal("ValidateUpsertBatch accepted a corrupt latest manifest")
	}
}

func TestPurgeErrorsOnCorruptVersion(t *testing.T) {
	ctx := context.Background()
	store := openTestStore(t, 1)
	defer store.Close()
	path := "/purge/corrupt.yaml"
	if _, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
		Writes: []kvsapi.PathWrite{{LogicalPath: path, Content: []byte("x")}},
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if err := store.db.Set(versionKey(path, "bad"), []byte{0xff}, nil); err != nil {
		t.Fatalf("write corrupt version: %v", err)
	}
	if _, err := store.Purge(ctx); err == nil {
		t.Fatal("Purge accepted a corrupt version manifest")
	}
}

func TestPurgeOffloaderSkipsManifestWithoutBlob(t *testing.T) {
	ctx := context.Background()
	offloader := &fakeOffloader{}
	store, err := Open(Config{DataDir: t.TempDir(), MaxHotVersions: 1, Offloader: offloader})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()

	path := "/purge/noblob.yaml"
	var first string
	for i, value := range []string{"v1", "v2"} {
		resp, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
			Writes: []kvsapi.PathWrite{{LogicalPath: path, Content: []byte(value)}},
		})
		if err != nil {
			t.Fatalf("upsert: %v", err)
		}
		if i == 0 {
			first = versionForPath(t, resp, path)
		}
	}
	manifest, err := store.loadManifest(versionKey(path, first))
	if err != nil {
		t.Fatalf("load manifest: %v", err)
	}
	manifest.BlobPath = ""
	encoded, err := encodeManifest(*manifest)
	if err != nil {
		t.Fatalf("encode manifest: %v", err)
	}
	if err := store.db.Set(versionKey(path, first), encoded, nil); err != nil {
		t.Fatalf("rewrite manifest: %v", err)
	}
	report, err := store.Purge(ctx)
	if err != nil {
		t.Fatalf("purge: %v", err)
	}
	if report.OffloadedVersions != 0 {
		t.Fatalf("offloaded = %d, want 0", report.OffloadedVersions)
	}
}

func TestPurgeArchiveMoveFailure(t *testing.T) {
	ctx := context.Background()
	store, err := Open(Config{DataDir: t.TempDir(), MaxHotVersions: 1})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	defer store.Close()
	path := "/purge/move.yaml"
	for _, value := range []string{"v1", "v2"} {
		if _, err := store.UpsertFiles(ctx, kvsapi.MutationBatch{
			Writes: []kvsapi.PathWrite{{LogicalPath: path, Content: []byte(value)}},
		}); err != nil {
			t.Fatalf("upsert: %v", err)
		}
	}
	if err := os.RemoveAll(store.archiveDir); err != nil {
		t.Fatalf("remove archive dir: %v", err)
	}
	if err := os.WriteFile(store.archiveDir, []byte("x"), 0o600); err != nil {
		t.Fatalf("replace archive dir: %v", err)
	}
	if _, err := store.Purge(ctx); err == nil {
		t.Fatal("Purge succeeded with an unwritable archive dir")
	}
}
