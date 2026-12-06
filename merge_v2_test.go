package nutsdb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nutsdb/nutsdb/internal/core"
	"github.com/nutsdb/nutsdb/internal/data"
	"github.com/nutsdb/nutsdb/internal/ttl"
	"github.com/nutsdb/nutsdb/internal/utils"
)

func TestMergeV2Utils(t *testing.T) {
	t.Run("GetMergeFileID", func(t *testing.T) {
		if got := GetMergeFileID(0); got != MergeFileIDBase {
			t.Errorf("GetMergeFileID(0) = %d, want %d", got, MergeFileIDBase)
		}
		if got := GetMergeFileID(10); got != MergeFileIDBase+10 {
			t.Errorf("GetMergeFileID(10) = %d, want %d", got, MergeFileIDBase+10)
		}
	})

	t.Run("IsMergeFile", func(t *testing.T) {
		if !IsMergeFile(-1) {
			t.Error("IsMergeFile(-1) should be true")
		}
		if !IsMergeFile(MergeFileIDBase) {
			t.Error("IsMergeFile(MergeFileIDBase) should be true")
		}
		if IsMergeFile(0) {
			t.Error("IsMergeFile(0) should be false")
		}
		if IsMergeFile(100) {
			t.Error("IsMergeFile(100) should be false")
		}
	})

	t.Run("GetMergeSeq", func(t *testing.T) {
		if got := GetMergeSeq(MergeFileIDBase); got != 0 {
			t.Errorf("GetMergeSeq(MergeFileIDBase) = %d, want 0", got)
		}
		if got := GetMergeSeq(MergeFileIDBase + 5); got != 5 {
			t.Errorf("GetMergeSeq(MergeFileIDBase+5) = %d, want 5", got)
		}
	})
}

func TestMergeV2Manifest(t *testing.T) {
	dir := t.TempDir()

	t.Run("WriteAndLoad", func(t *testing.T) {
		manifest := &mergeManifest{
			Status:            manifestStatusWriting,
			MergeSeqMax:       3,
			PendingOldFileIDs: []int64{0, 1, 2, 100, 101},
		}

		if _, err := writeMergeManifest(dir, manifest); err != nil {
			t.Fatalf("writeMergeManifest failed: %v", err)
		}

		loaded, err := loadMergeManifest(dir)
		if err != nil {
			t.Fatalf("loadMergeManifest failed: %v", err)
		}
		if loaded == nil {
			t.Fatal("loaded manifest is nil")
		}
		if loaded.Status != manifestStatusWriting {
			t.Errorf("Status = %v, want %v", loaded.Status, manifestStatusWriting)
		}
		if loaded.MergeSeqMax != 3 {
			t.Errorf("MergeSeqMax = %d, want 3", loaded.MergeSeqMax)
		}
		if len(loaded.PendingOldFileIDs) != 5 {
			t.Errorf("len(PendingOldFileIDs) = %d, want 5", len(loaded.PendingOldFileIDs))
		}
	})

	t.Run("Remove", func(t *testing.T) {
		if err := removeMergeManifest(dir); err != nil {
			t.Fatalf("removeMergeManifest failed: %v", err)
		}

		loaded, err := loadMergeManifest(dir)
		if err != nil {
			t.Fatalf("loadMergeManifest after remove failed: %v", err)
		}
		if loaded != nil {
			t.Error("manifest should be nil after removal")
		}
	})

	t.Run("LoadNonExistent", func(t *testing.T) {
		emptyDir := t.TempDir()
		loaded, err := loadMergeManifest(emptyDir)
		if err != nil {
			t.Fatalf("loadMergeManifest on empty dir failed: %v", err)
		}
		if loaded != nil {
			t.Error("manifest should be nil for non-existent file")
		}
	})
}

func TestMergeV2AbortCleansOutputs(t *testing.T) {
	dir := t.TempDir()
	dataPath := filepath.Join(dir, "merge_5.dat")
	hintPath := filepath.Join(dir, "merge_5.hint")
	manifestPath := filepath.Join(dir, mergeManifestFileName)

	for _, name := range []string{dataPath, hintPath, manifestPath} {
		if err := os.WriteFile(name, []byte("temp"), 0o644); err != nil {
			t.Fatalf("write temp file %s: %v", name, err)
		}
	}

	opts := DefaultOptions
	opts.Dir = dir
	job := &mergeV2Job{
		db: &DB{opt: opts},
		outputs: []*mergeOutput{
			{seq: 5, dataPath: dataPath, hintPath: hintPath},
		},
	}

	originalErr := errors.New("trigger abort")
	returnedErr := job.abort(originalErr)
	if returnedErr != originalErr {
		t.Fatalf("abort returned unexpected error: %v", returnedErr)
	}

	if _, err := os.Stat(dataPath); !os.IsNotExist(err) {
		t.Fatalf("data file %s should be removed, err=%v", dataPath, err)
	}
	if _, err := os.Stat(hintPath); !os.IsNotExist(err) {
		t.Fatalf("hint file %s should be removed, err=%v", hintPath, err)
	}
	if _, err := os.Stat(manifestPath); !os.IsNotExist(err) {
		t.Fatalf("manifest file should be removed, err=%v", err)
	}
}

func TestEnumerateDataFileIDs(t *testing.T) {
	dir := t.TempDir()

	// Create some test files
	createFile := func(name string) {
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Errorf("Failed to close file: %v", err)
		}
	}

	createFile("0.dat")
	createFile("1.dat")
	createFile("100.dat")
	createFile("merge_0.dat")
	createFile("merge_1.dat")
	createFile("other.txt")
	createFile("0.hint")

	userIDs, mergeIDs, err := enumerateDataFileIDs(dir)
	if err != nil {
		t.Fatalf("enumerateDataFileIDs failed: %v", err)
	}

	if len(userIDs) != 3 {
		t.Errorf("len(userIDs) = %d, want 3", len(userIDs))
	}
	if userIDs[0] != 0 || userIDs[1] != 1 || userIDs[2] != 100 {
		t.Errorf("userIDs = %v, want [0 1 100]", userIDs)
	}

	if len(mergeIDs) != 2 {
		t.Errorf("len(mergeIDs) = %d, want 2", len(mergeIDs))
	}
	expectedMerge0 := GetMergeFileID(0)
	expectedMerge1 := GetMergeFileID(1)
	if mergeIDs[0] != expectedMerge0 || mergeIDs[1] != expectedMerge1 {
		t.Errorf("mergeIDs = %v, want [%d %d]", mergeIDs, expectedMerge0, expectedMerge1)
	}
}

func TestPurgeMergeFiles(t *testing.T) {
	dir := t.TempDir()

	createFile := func(name string) {
		f, err := os.Create(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Errorf("Failed to close file: %v", err)
		}
	}

	createFile("0.dat")
	createFile("merge_0.dat")
	createFile("merge_0.hint")
	createFile("merge_1.dat")

	if err := purgeMergeFiles(dir, nil); err != nil {
		t.Fatalf("purgeMergeFiles failed: %v", err)
	}

	// Check that merge files are gone
	if _, err := os.Stat(filepath.Join(dir, "merge_0.dat")); !os.IsNotExist(err) {
		t.Error("merge_0.dat should be deleted")
	}
	if _, err := os.Stat(filepath.Join(dir, "merge_0.hint")); !os.IsNotExist(err) {
		t.Error("merge_0.hint should be deleted")
	}
	if _, err := os.Stat(filepath.Join(dir, "merge_1.dat")); !os.IsNotExist(err) {
		t.Error("merge_1.dat should be deleted")
	}

	keep := map[int64]struct{}{GetMergeFileID(0): {}}
	createFile("merge_0.dat")
	createFile("merge_0.hint")
	if err := purgeMergeFiles(dir, keep); err != nil {
		t.Fatalf("purgeMergeFiles with keep failed: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "merge_0.dat")); err != nil {
		t.Error("merge_0.dat should be preserved when kept")
	}
	if _, err := os.Stat(filepath.Join(dir, "merge_0.hint")); err != nil {
		t.Error("merge_0.hint should be preserved when kept")
	}

	// Check that user file remains
	if _, err := os.Stat(filepath.Join(dir, "0.dat")); err != nil {
		t.Error("0.dat should still exist")
	}
}

func TestMergeV2BasicFlow(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions
	opts.Dir = dir
	opts.SegmentSize = 8 * 1024 // 8KB - small segment to force multiple files
	opts.EnableMergeV2 = true

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Errorf("Close failed: %v", err)
		}
	}()

	bucket := "test_bucket"

	// Create bucket first
	if err := db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, bucket)
	}); err != nil {
		t.Fatalf("NewBucket failed: %v", err)
	}

	// Write enough data to create multiple files
	// Each entry is roughly 100+ bytes, so 200 entries should create multiple 8KB files
	for i := 0; i < 200; i++ {
		key := []byte(fmt.Sprintf("key_%05d", i))
		value := make([]byte, 100) // 100 bytes value
		for j := range value {
			value[j] = byte(i % 256)
		}
		if err := db.Update(func(tx *Tx) error {
			return tx.Put(bucket, key, value, 0)
		}); err != nil {
			t.Fatalf("Put failed: %v", err)
		}
	}

	// Update some keys to create redundancy
	for i := 0; i < 50; i++ {
		key := []byte(fmt.Sprintf("key_%05d", i))
		value := make([]byte, 100)
		for j := range value {
			value[j] = byte((i + 200) % 256) // Different pattern for updated values
		}
		if err := db.Update(func(tx *Tx) error {
			return tx.Put(bucket, key, value, 0)
		}); err != nil {
			t.Fatalf("Update failed: %v", err)
		}
	}

	// Delete some keys
	for i := 50; i < 60; i++ {
		key := []byte(fmt.Sprintf("key_%05d", i))
		if err := db.Update(func(tx *Tx) error {
			return tx.Delete(bucket, key)
		}); err != nil {
			t.Fatalf("Delete failed: %v", err)
		}
	}

	// Perform merge
	if err := db.Merge(); err != nil {
		t.Fatalf("Merge failed: %v", err)
	}

	// Verify data integrity
	if err := db.View(func(tx *Tx) error {
		// Check updated keys
		for i := 0; i < 50; i++ {
			key := []byte(fmt.Sprintf("key_%05d", i))
			value, err := tx.Get(bucket, key)
			if err != nil {
				return fmt.Errorf("get key %s: %w", key, err)
			}
			// Verify it's the updated value (pattern: (i+200)%256)
			if len(value) != 100 {
				t.Errorf("key %s: got len %d, want 100", key, len(value))
			}
			if value[0] != byte((i+200)%256) {
				t.Errorf("key %s: got first byte %d, want %d", key, value[0], byte((i+200)%256))
			}
		}

		// Check deleted keys
		for i := 50; i < 60; i++ {
			key := []byte(fmt.Sprintf("key_%05d", i))
			_, err := tx.Get(bucket, key)
			if err != ErrKeyNotFound {
				t.Errorf("key %s should be deleted, got err: %v", key, err)
			}
		}

		// Check remaining keys (not updated, not deleted)
		for i := 60; i < 200; i++ {
			key := []byte(fmt.Sprintf("key_%05d", i))
			value, err := tx.Get(bucket, key)
			if err != nil {
				return fmt.Errorf("get key %s: %w", key, err)
			}
			// Verify it's the original value (pattern: i%256)
			if len(value) != 100 {
				t.Errorf("key %s: got len %d, want 100", key, len(value))
			}
			if value[0] != byte(i%256) {
				t.Errorf("key %s: got first byte %d, want %d", key, value[0], byte(i%256))
			}
		}

		return nil
	}); err != nil {
		t.Fatalf("Verification failed: %v", err)
	}

	// Verify no manifest remains
	manifest, err := loadMergeManifest(dir)
	if err != nil {
		t.Fatalf("loadMergeManifest failed: %v", err)
	}
	if manifest != nil {
		t.Error("manifest should be removed after successful merge")
	}
}

type mockRWManager struct {
	size         int64
	shortWrite   int
	writeErr     error
	readErr      error
	syncErr      error
	releaseErr   error
	closeErr     error
	writes       []mockWriteCall
	syncCalls    int
	releaseCalls int
	closeCalls   int
}

type mockWriteCall struct {
	off  int64
	data []byte
}

func (m *mockRWManager) WriteAt(b []byte, off int64) (int, error) {
	if m.writeErr != nil {
		return 0, m.writeErr
	}
	n := len(b)
	if m.shortWrite > 0 && m.shortWrite < n {
		n = m.shortWrite
	}
	copied := make([]byte, n)
	copy(copied, b[:n])
	m.writes = append(m.writes, mockWriteCall{off: off, data: copied})
	return n, nil
}

func (m *mockRWManager) ReadAt(b []byte, off int64) (int, error) {
	if m.readErr != nil {
		return 0, m.readErr
	}
	return len(b), nil
}

func (m *mockRWManager) Sync() error {
	m.syncCalls++
	return m.syncErr
}

func (m *mockRWManager) Release() error {
	m.releaseCalls++
	return m.releaseErr
}

func (m *mockRWManager) Size() int64 {
	if m.size == 0 {
		return 1 << 20
	}
	return m.size
}

func (m *mockRWManager) Close() error {
	m.closeCalls++
	return m.closeErr
}

type failingHintWriter struct {
	writeErr   error
	syncErr    error
	closeErr   error
	writeCalls int
	syncCalls  int
	closeCalls int
}

func (f *failingHintWriter) Write(*HintEntry) error {
	f.writeCalls++
	return f.writeErr
}
func (f *failingHintWriter) Sync() error {
	f.syncCalls++
	return f.syncErr
}
func (f *failingHintWriter) Close() error {
	f.closeCalls++
	return f.closeErr
}

type recordingHintWriter struct {
	writes []*HintEntry
	syncs  int
}

func (r *recordingHintWriter) Write(entry *HintEntry) error {
	clone := *entry
	if len(entry.Key) > 0 {
		clone.Key = append([]byte(nil), entry.Key...)
	}
	r.writes = append(r.writes, &clone)
	return nil
}

func (r *recordingHintWriter) Sync() error {
	r.syncs++
	return nil
}

func (r *recordingHintWriter) Close() error { return nil }

func createTestEntry(bucketID core.BucketId, key, value []byte, flag uint16, status uint16, ttl uint32, ts uint64, txID uint64, ds core.DataStructure) *core.Entry {
	meta := core.NewMetaData().
		WithBucketId(uint64(bucketID)).
		WithKeySize(uint32(len(key))).
		WithValueSize(uint32(len(value))).
		WithFlag(flag).
		WithStatus(status).
		WithTTL(ttl).
		WithTimeStamp(ts).
		WithTxID(txID).
		WithDs(uint16(ds))

	entry := &core.Entry{
		Key:   append([]byte(nil), key...),
		Value: append([]byte(nil), value...),
		Meta:  meta,
	}

	// Encode once to populate CRC and ensure the entry is well-formed.
	entry.Encode()
	return entry
}

func TestMergeV2PrepareWhileAlreadyMerging(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"0.dat", "1.dat"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte{0xAA}, 0o644); err != nil {
			t.Fatalf("prepare test setup: %v", err)
		}
	}

	opts := DefaultOptions
	opts.Dir = dir
	opts.RWMode = MMap
	opts.SyncEnable = false

	db := &DB{
		opt:        opts,
		ActiveFile: &DataFile{rwManager: &mockRWManager{}},
		fm:         NewFileManager(opts.RWMode, opts.MaxFdNumsInCache, opts.CleanFdsCacheThreshold, opts.SegmentSize),
	}
	defer func() { _ = db.fm.Close() }()

	// Note: Concurrent merge prevention is now handled by mergeWorker.performMerge()
	// This test verifies that prepare() succeeds when called with valid setup
	job := &mergeV2Job{db: db}

	// prepare() should succeed with 2 files present
	if err := job.prepare(); err != nil {
		t.Fatalf("prepare() should succeed with 2 files, got error: %v", err)
	}

	// Verify that MaxFileID was incremented
	if db.MaxFileID != 1 {
		t.Fatalf("expected MaxFileID to be 1, got %d", db.MaxFileID)
	}
}

func TestMergeV2PrepareSyncError(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"0.dat", "1.dat"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte{0xAA}, 0o644); err != nil {
			t.Fatalf("prepare sync error setup: %v", err)
		}
	}

	opts := DefaultOptions
	opts.Dir = dir
	opts.RWMode = MMap
	opts.SyncEnable = false

	mock := &mockRWManager{syncErr: errors.New("sync boom")}
	db := &DB{
		opt:        opts,
		ActiveFile: &DataFile{rwManager: mock},
		fm:         NewFileManager(opts.RWMode, opts.MaxFdNumsInCache, opts.CleanFdsCacheThreshold, opts.SegmentSize),
	}

	job := &mergeV2Job{db: db}
	err := job.prepare()
	if err == nil || !strings.Contains(err.Error(), "failed to sync active file") {
		t.Fatalf("unexpected error: %v", err)
	}

	if mock.syncCalls != 1 {
		t.Fatalf("expected sync to be invoked once, got %d", mock.syncCalls)
	}
	if mock.releaseCalls != 0 {
		t.Fatalf("release should not be called on sync failure")
	}
	// Note: isMerging state is now managed by mergeWorker.performMerge(), not by prepare()
}

func TestMergeV2EnsureOutputRejectsInvalidSize(t *testing.T) {
	job := &mergeV2Job{db: &DB{opt: Options{SegmentSize: 1 << 20}}}
	if _, err := job.ensureOutput(0); err == nil {
		t.Fatal("ensureOutput should reject non-positive sizes")
	}
}

func TestMergeV2NewOutputOldHintRemovalFailure(t *testing.T) {
	dir := t.TempDir()
	hintDir := filepath.Join(dir, "merge_0.hint")
	if err := os.Mkdir(hintDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(hintDir, "child"), []byte("x"), 0o644); err != nil {
		t.Fatalf("write child: %v", err)
	}

	opts := DefaultOptions
	opts.Dir = dir
	opts.EnableHintFile = true
	opts.RWMode = FileIO
	opts.SegmentSize = 1 << 12

	db := &DB{
		opt: opts,
		fm:  NewFileManager(opts.RWMode, 4, 0.5, opts.SegmentSize),
	}

	job := &mergeV2Job{db: db}
	if _, err := job.ensureOutput(128); err == nil || !strings.Contains(err.Error(), "failed to remove old hint file") {
		t.Fatalf("expected removal error, got %v", err)
	}
}

func TestMergeV2EnsureOutputRolloverCreatesNewSegment(t *testing.T) {
	dir := t.TempDir()

	opts := DefaultOptions
	opts.Dir = dir
	opts.SegmentSize = 256
	opts.EnableHintFile = false
	opts.RWMode = FileIO

	db := &DB{
		opt: opts,
		fm:  NewFileManager(opts.RWMode, 4, 0.5, opts.SegmentSize),
	}

	job := &mergeV2Job{db: db}

	out1, err := job.ensureOutput(64)
	if err != nil {
		t.Fatalf("ensureOutput first segment: %v", err)
	}
	if out1 == nil {
		t.Fatal("first output should not be nil")
	}

	out1.writeOff = opts.SegmentSize - 16

	out2, err := job.ensureOutput(64)
	if err != nil {
		t.Fatalf("ensureOutput rollover: %v", err)
	}
	if out2 == nil {
		t.Fatal("rollover output should not be nil")
	}
	if out1 == out2 {
		t.Fatal("rollover should create a new output")
	}
	if len(job.outputs) != 2 {
		t.Fatalf("expected two outputs, got %d", len(job.outputs))
	}
	if out2.seq != out1.seq+1 {
		t.Fatalf("expected sequential output seq, got %d and %d", out1.seq, out2.seq)
	}

	for _, out := range job.outputs {
		if out.dataFile != nil {
			if err := out.dataFile.Close(); err != nil {
				t.Fatalf("close data file: %v", err)
			}
		}
		if out.collector != nil {
			if err := out.collector.Close(); err != nil {
				t.Fatalf("close collector: %v", err)
			}
		}
	}
}

func TestMergeV2WriteHintsCollectorFailure(t *testing.T) {
	dir := t.TempDir()

	opts := DefaultOptions
	opts.Dir = dir
	opts.SegmentSize = 1 << 16

	bucketID := core.BucketId(1)
	bucketName := "b"
	key := []byte("set-key")
	value := []byte("value")
	timestamp := uint64(time.Now().Unix())
	oldFileID := int64(5)

	bt := data.NewBTree(0) // bucketId 0 for test
	record := (&core.Record{}).
		WithKey(key).
		WithFileId(oldFileID).
		WithDataPos(123).
		WithTimestamp(timestamp).
		WithTTL(Persistent)
	bt.InsertRecord(key, record)

	db := &DB{
		opt: opts,
		bucketMgr: &BucketManager{
			BucketInfoMapper: map[core.BucketId]*core.Bucket{
				bucketID: {Meta: &core.BucketMeta{}, Id: bucketID, Name: bucketName, Ds: uint16(DataStructureBTree)},
			},
		},
	}
	db.Index = db.newIndex()
	db.Index.BTree.Idx[bucketID] = bt

	collector := NewHintCollector(1, &failingHintWriter{writeErr: errors.New("writer failed")}, 1)
	mock := &mockRWManager{}
	out := &mergeOutput{
		seq:       1,
		fileID:    GetMergeFileID(1),
		dataFile:  &DataFile{rwManager: mock},
		collector: collector,
	}

	job := &mergeV2Job{
		db:          db,
		outputs:     []*mergeOutput{out},
		valueHasher: fnv.New32a(),
		manifest:    &mergeManifest{},
		pending:     []int64{oldFileID},
	}

	entry := createTestEntry(bucketID, key, value, DataDeleteFlag, Committed, Persistent, timestamp, 1, DataStructureBTree)
	if err := job.writeEntry(entry, oldFileID, 123); err != nil {
		t.Fatalf("writeEntry: %v", err)
	}

	if err := job.writeHints(); err == nil || !strings.Contains(err.Error(), "failed to add hint") {
		t.Fatalf("writeHints should surface collector errors, got %v", err)
	}
}

func TestMergeV2FinalizeOutputsSuccess(t *testing.T) {
	collector := NewHintCollector(1, &recordingHintWriter{}, 1)
	mock := &mockRWManager{}
	out := &mergeOutput{
		dataFile:  &DataFile{rwManager: mock},
		collector: collector,
	}
	job := &mergeV2Job{db: &DB{opt: Options{Dir: t.TempDir()}}, outputs: []*mergeOutput{out}}

	if err := job.finalizeOutputs(); err != nil {
		t.Fatalf("finalizeOutputs: %v", err)
	}
	if mock.syncCalls != 1 {
		t.Fatalf("expected one sync call, got %d", mock.syncCalls)
	}
	if mock.closeCalls != 1 {
		t.Fatalf("expected one close call, got %d", mock.closeCalls)
	}
	if err := collector.Add(&HintEntry{}); !errors.Is(err, errHintCollectorClosed) {
		t.Fatalf("collector should be closed, got %v", err)
	}

	if err := job.finalizeOutputs(); err != nil {
		t.Fatalf("finalizeOutputs should be idempotent: %v", err)
	}
	if mock.syncCalls != 1 || mock.closeCalls != 1 {
		t.Fatalf("idempotent finalize should not resync/close, got sync=%d close=%d", mock.syncCalls, mock.closeCalls)
	}
}

func TestMergeV2FinalizeOutputsFailure(t *testing.T) {
	collector := NewHintCollector(1, &recordingHintWriter{}, 1)
	mock := &mockRWManager{syncErr: errors.New("sync fail"), closeErr: errors.New("close fail")}
	out := &mergeOutput{
		dataFile:  &DataFile{rwManager: mock},
		collector: collector,
	}
	job := &mergeV2Job{db: &DB{opt: Options{Dir: t.TempDir()}}, outputs: []*mergeOutput{out}}

	err := job.finalizeOutputs()
	if err == nil {
		t.Fatal("finalizeOutputs should return error when data file cleanup fails")
	}
	msg := err.Error()
	if !strings.Contains(msg, "failed to sync data file") || !strings.Contains(msg, "failed to close data file") {
		t.Fatalf("unexpected error message: %v", err)
	}
	if mock.syncCalls != 1 || mock.closeCalls != 1 {
		t.Fatalf("expected sync and close attempts despite failures, got sync=%d close=%d", mock.syncCalls, mock.closeCalls)
	}
	if err := collector.Add(&HintEntry{}); !errors.Is(err, errHintCollectorClosed) {
		t.Fatalf("collector should be closed even on error, got %v", err)
	}
	if !out.finalized {
		t.Fatal("output should be marked finalized even when errors occur")
	}
}

func TestMergeV2MergeAndTxConcurrentWrites(t *testing.T) {
	dir := t.TempDir()

	opts := DefaultOptions
	opts.Dir = dir
	opts.SegmentSize = 8 * 1024
	opts.EnableMergeV2 = true
	opts.RWMode = FileIO

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	bucket := "bucket"
	targetKey := []byte("target")
	initialValue := []byte("initial")
	freshValue := []byte("fresh")

	if err := db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, bucket)
	}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}

	putValue := func(val []byte) error {
		return db.Update(func(tx *Tx) error {
			return tx.Put(bucket, targetKey, val, Persistent)
		})
	}

	if err := putValue(initialValue); err != nil {
		t.Fatalf("put initial value: %v", err)
	}

	fillerVal := bytes.Repeat([]byte("f"), 1024)
	for i := 0; i < 16; i++ {
		key := []byte(fmt.Sprintf("fill-%02d", i))
		if err := db.Update(func(tx *Tx) error {
			return tx.Put(bucket, key, fillerVal, Persistent)
		}); err != nil {
			t.Fatalf("populate filler: %v", err)
		}
	}

	var haveMultipleFiles bool
	for attempts := 0; attempts < 5; attempts++ {
		userIDs, _, err := enumerateDataFileIDs(dir)
		if err != nil {
			t.Fatalf("enumerate data files: %v", err)
		}
		if len(userIDs) >= 2 {
			haveMultipleFiles = true
			break
		}
		key := []byte(fmt.Sprintf("extra-%02d", attempts))
		if err := db.Update(func(tx *Tx) error {
			return tx.Put(bucket, key, fillerVal, Persistent)
		}); err != nil {
			t.Fatalf("populate extra filler: %v", err)
		}
	}
	if !haveMultipleFiles {
		t.Fatal("expected multiple data files for merge test")
	}

	job := &mergeV2Job{db: db}
	if err := job.prepare(); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	defer job.finish()
	if err := job.enterWritingState(); err != nil {
		t.Fatalf("enterWritingState: %v", err)
	}

	entrySignal := make(chan struct{}, 1)
	job.onRewriteEntry = func(entry *core.Entry) {
		if bytes.Equal(entry.Key, targetKey) {
			select {
			case entrySignal <- struct{}{}:
			default:
			}
		}
	}

	rewriteDone := make(chan error, 1)
	go func() {
		rewriteDone <- job.rewrite()
	}()

	select {
	case <-entrySignal:
	case err := <-rewriteDone:
		if err != nil {
			t.Fatalf("rewrite finished early: %v", err)
		}
		t.Fatal("rewrite finished before processing target entry")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for rewrite to reach target entry")
	}

	updateDone := make(chan error, 1)
	go func() {
		updateDone <- putValue(freshValue)
	}()

	select {
	case err := <-updateDone:
		if err != nil {
			t.Fatalf("concurrent update: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("update blocked for too long")
	}

	if err := <-rewriteDone; err != nil {
		t.Fatalf("rewrite: %v", err)
	}

	if err := job.writeHints(); err != nil {
		t.Fatalf("writeHints: %v", err)
	}
	if err := job.finalizeOutputs(); err != nil {
		t.Fatalf("finalizeOutputs: %v", err)
	}
	if err := job.commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if err := job.cleanupOldFiles(); err != nil {
		t.Fatalf("cleanupOldFiles: %v", err)
	}
	if err := removeMergeManifest(dir); err != nil {
		t.Fatalf("remove manifest: %v", err)
	}

	if err := db.View(func(tx *Tx) error {
		got, err := tx.Get(bucket, targetKey)
		if err != nil {
			return err
		}
		if !bytes.Equal(got, freshValue) {
			return fmt.Errorf("expected fresh value, got %q", got)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify after merge: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	db = nil

	db, err = Open(opts)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}

	if err := db.View(func(tx *Tx) error {
		got, err := tx.Get(bucket, targetKey)
		if err != nil {
			return err
		}
		if !bytes.Equal(got, freshValue) {
			return fmt.Errorf("expected fresh value after reopen, got %q", got)
		}
		return nil
	}); err != nil {
		t.Fatalf("verify after reopen: %v", err)
	}
}

func TestMergeV2MergeAndTxConcurrentWritesWithSet(t *testing.T) {
	dir := t.TempDir()

	opts := DefaultOptions
	opts.Dir = dir
	opts.SegmentSize = 8 * 1024
	opts.EnableMergeV2 = true
	opts.RWMode = FileIO

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	bucket := "setbucket"
	targetKey := []byte("target-set")
	initialMember := []byte("initial-member")
	freshMember := []byte("fresh-member")

	if err := db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureSet, bucket)
	}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}

	if err := db.Update(func(tx *Tx) error {
		return tx.SAdd(bucket, targetKey, initialMember)
	}); err != nil {
		t.Fatalf("add initial member: %v", err)
	}

	// Populate to create multiple files
	fillerVal := bytes.Repeat([]byte("f"), 512)
	for i := 0; i < 20; i++ {
		key := []byte(fmt.Sprintf("fill-set-%02d", i))
		member := append(fillerVal, []byte(fmt.Sprintf("-%02d", i))...)
		if err := db.Update(func(tx *Tx) error {
			return tx.SAdd(bucket, key, member)
		}); err != nil {
			t.Fatalf("populate filler: %v", err)
		}
	}

	var haveMultipleFiles bool
	for attempts := 0; attempts < 5; attempts++ {
		userIDs, _, err := enumerateDataFileIDs(dir)
		if err != nil {
			t.Fatalf("enumerate data files: %v", err)
		}
		if len(userIDs) >= 2 {
			haveMultipleFiles = true
			break
		}
		key := []byte(fmt.Sprintf("extra-%02d", attempts))
		member := append(fillerVal, []byte(fmt.Sprintf("-extra-%02d", attempts))...)
		if err := db.Update(func(tx *Tx) error {
			return tx.SAdd(bucket, key, member)
		}); err != nil {
			t.Fatalf("add extra filler: %v", err)
		}
	}
	if !haveMultipleFiles {
		t.Fatal("expected multiple data files for merge test")
	}

	job := &mergeV2Job{db: db}
	if err := job.prepare(); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	defer job.finish()
	if err := job.enterWritingState(); err != nil {
		t.Fatalf("enterWritingState: %v", err)
	}

	entrySignal := make(chan struct{}, 1)
	job.onRewriteEntry = func(entry *core.Entry) {
		if bytes.Equal(entry.Key, targetKey) && entry.Meta.Ds == DataStructureSet {
			select {
			case entrySignal <- struct{}{}:
			default:
			}
		}
	}

	rewriteDone := make(chan error, 1)
	go func() {
		rewriteDone <- job.rewrite()
	}()

	select {
	case <-entrySignal:
	case err := <-rewriteDone:
		if err != nil {
			t.Fatalf("rewrite finished early: %v", err)
		}
		t.Fatal("rewrite finished before processing target entry")
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for rewrite to reach target entry")
	}

	// Concurrent update: add new member (simpler than remove+add)
	updateDone := make(chan error, 1)
	go func() {
		updateDone <- db.Update(func(tx *Tx) error {
			return tx.SAdd(bucket, targetKey, freshMember)
		})
	}()

	select {
	case err := <-updateDone:
		if err != nil {
			t.Fatalf("concurrent update: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("update blocked for too long")
	}

	if err := <-rewriteDone; err != nil {
		t.Fatalf("rewrite: %v", err)
	}

	if err := job.writeHints(); err != nil {
		t.Fatalf("writeHints: %v", err)
	}
	if err := job.finalizeOutputs(); err != nil {
		t.Fatalf("finalizeOutputs: %v", err)
	}
	if err := job.commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if err := job.cleanupOldFiles(); err != nil {
		t.Fatalf("cleanupOldFiles: %v", err)
	}
	if err := removeMergeManifest(dir); err != nil {
		t.Fatalf("remove manifest: %v", err)
	}

	// Verify both members exist (initial from merge, fresh from concurrent write)
	if err := db.View(func(tx *Tx) error {
		isMember, err := tx.SIsMember(bucket, targetKey, freshMember)
		if err != nil {
			return err
		}
		if !isMember {
			return fmt.Errorf("fresh member should exist")
		}

		isMember, err = tx.SIsMember(bucket, targetKey, initialMember)
		if err != nil {
			return err
		}
		if !isMember {
			return fmt.Errorf("initial member should still exist")
		}
		return nil
	}); err != nil {
		t.Fatalf("verify after merge: %v", err)
	}

	// Verify persistence
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	db = nil

	db, err = Open(opts)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}

	if err := db.View(func(tx *Tx) error {
		isMember, err := tx.SIsMember(bucket, targetKey, freshMember)
		if err != nil {
			return err
		}
		if !isMember {
			return fmt.Errorf("fresh member should persist after reopen")
		}
		return nil
	}); err != nil {
		t.Fatalf("verify after reopen: %v", err)
	}
}

func TestMergeV2CommitPhaseBlocking(t *testing.T) {
	dir := t.TempDir()

	opts := DefaultOptions
	opts.Dir = dir
	opts.SegmentSize = 8 * 1024
	opts.EnableMergeV2 = true
	opts.RWMode = FileIO

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	bucket := "bucket"

	if err := db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, bucket)
	}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}

	// Create many entries to produce multiple lookups during commit
	// Use a large number to ensure commit phase takes observable time
	numEntries := 1000
	fillerVal := bytes.Repeat([]byte("x"), 512)
	for i := 0; i < numEntries; i++ {
		key := []byte(fmt.Sprintf("key-%04d", i))
		if err := db.Update(func(tx *Tx) error {
			return tx.Put(bucket, key, fillerVal, Persistent)
		}); err != nil {
			t.Fatalf("populate entry %d: %v", i, err)
		}
	}

	// Ensure multiple data files
	var haveMultipleFiles bool
	for attempts := 0; attempts < 10; attempts++ {
		userIDs, _, err := enumerateDataFileIDs(dir)
		if err != nil {
			t.Fatalf("enumerate data files: %v", err)
		}
		if len(userIDs) >= 2 {
			haveMultipleFiles = true
			break
		}
		extraKey := []byte(fmt.Sprintf("extra-%04d", attempts))
		if err := db.Update(func(tx *Tx) error {
			return tx.Put(bucket, extraKey, fillerVal, Persistent)
		}); err != nil {
			t.Fatalf("add extra entry: %v", err)
		}
	}
	if !haveMultipleFiles {
		t.Fatal("expected multiple data files for merge test")
	}

	job := &mergeV2Job{db: db}
	if err := job.prepare(); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	defer job.finish()
	if err := job.enterWritingState(); err != nil {
		t.Fatalf("enterWritingState: %v", err)
	}
	if err := job.rewrite(); err != nil {
		t.Fatalf("rewrite: %v", err)
	}

	// Verify we have enough lookup entries
	lookupCount := len(job.lookup)
	if lookupCount < 100 {
		t.Fatalf("expected at least 100 lookup entries for observable blocking, got %d", lookupCount)
	}

	// Use a channel to coordinate timing
	commitHoldingLock := make(chan struct{})
	commitDone := make(chan error, 1)

	// Wrap the commit to inject a delay while holding the lock
	// This ensures we can observe the blocking behavior
	go func() {
		// Signal just before acquiring the lock
		close(commitHoldingLock)

		// Acquire lock and process
		job.db.mu.Lock()

		// Add artificial delay to make blocking observable
		// In real scenarios, commit with many entries would naturally take time
		time.Sleep(30 * time.Millisecond)

		// Now do the actual commit work (without re-locking)
		var err error
		func() {
			defer job.db.mu.Unlock()

			// Phase 1: Write all hints
			for _, entry := range job.lookup {
				if entry == nil {
					continue
				}
				if entry.collector != nil && entry.hint != nil {
					if e := entry.collector.Add(entry.hint); e != nil {
						err = fmt.Errorf("failed to add hint to collector: %w", e)
						return
					}
				}
			}

			// Phase 2: Update in-memory indexes
			for _, entry := range job.lookup {
				if entry == nil {
					continue
				}
				job.applyLookup(entry)
			}

			// Update manifest
			if len(job.outputs) == 0 {
				job.manifest.MergeSeqMax = -1
			} else {
				job.manifest.MergeSeqMax = job.outputs[len(job.outputs)-1].seq
			}
			job.manifest.Status = manifestStatusCommitted
			if _, e := writeMergeManifest(job.db.opt.Dir, job.manifest); e != nil {
				err = e
				return
			}

			// Prepare cleanup lists
			job.oldData = job.oldData[:0]
			job.oldHints = job.oldHints[:0]
			for _, fid := range job.pending {
				job.oldData = append(job.oldData, getDataPath(fid, job.db.opt.Dir))
				job.oldHints = append(job.oldHints, getHintPath(fid, job.db.opt.Dir))
			}
		}()

		commitDone <- err
	}()

	// Wait for commit goroutine to start
	<-commitHoldingLock
	time.Sleep(5 * time.Millisecond) // Give it time to acquire the lock

	// Now try concurrent update - should be blocked
	updateStart := time.Now()
	updateDone := make(chan error, 1)
	go func() {
		updateDone <- db.Update(func(tx *Tx) error {
			return tx.Put(bucket, []byte("concurrent-key"), []byte("concurrent-value"), Persistent)
		})
	}()

	// The update should be blocked and then succeed
	select {
	case err := <-updateDone:
		blockDuration := time.Since(updateStart)
		if err != nil {
			t.Fatalf("concurrent update failed: %v", err)
		}
		// Should be blocked for at least 20ms (we injected 30ms delay, minus some overhead)
		if blockDuration < 20*time.Millisecond {
			t.Fatalf("update completed too quickly (%v), was not properly blocked by commit phase", blockDuration)
		}
		t.Logf("Update was successfully blocked for %v", blockDuration)
	case <-time.After(10 * time.Second):
		t.Fatal("concurrent update blocked for too long (>10s), possible deadlock")
	}

	if err := <-commitDone; err != nil {
		t.Fatalf("commit: %v", err)
	}

	// Verify the concurrent write succeeded
	if err := db.View(func(tx *Tx) error {
		got, err := tx.Get(bucket, []byte("concurrent-key"))
		if err != nil {
			return err
		}
		if !bytes.Equal(got, []byte("concurrent-value")) {
			return fmt.Errorf("concurrent write value mismatch")
		}
		return nil
	}); err != nil {
		t.Fatalf("verify concurrent write: %v", err)
	}
}

func TestMergeV2WriteEntryHashesSetAndSortedSet(t *testing.T) {
	opts := DefaultOptions
	opts.EnableHintFile = false
	opts.SegmentSize = 1 << 16

	db := &DB{opt: opts}
	job := &mergeV2Job{db: db, valueHasher: fnv.New32a()}

	mock := &mockRWManager{}
	out := &mergeOutput{
		fileID:   1,
		dataFile: &DataFile{rwManager: mock},
	}
	job.outputs = []*mergeOutput{out}

	setValue := []byte("set-value")
	setEntry := createTestEntry(1, []byte("set-key"), setValue, DataSetFlag, Committed, Persistent, uint64(time.Now().Unix()), 1, DataStructureSet)
	if err := job.writeEntry(setEntry, 0, 0); err != nil {
		t.Fatalf("writeEntry set: %v", err)
	}

	if len(job.lookup) != 1 {
		t.Fatalf("expected one lookup entry, got %d", len(job.lookup))
	}

	expectedSetHash := fnv.New32a()
	_, _ = expectedSetHash.Write(setValue)
	if !job.lookup[0].hasValueHash || job.lookup[0].valueHash != expectedSetHash.Sum32() {
		t.Fatalf("set lookup should contain value hash")
	}

	sortedValue := []byte("sorted-value")
	sortedEntry := createTestEntry(2, []byte("sorted-key"), sortedValue, DataZAddFlag, Committed, Persistent, uint64(time.Now().Unix()), 2, DataStructureSortedSet)
	if err := job.writeEntry(sortedEntry, 0, 0); err != nil {
		t.Fatalf("writeEntry sorted set: %v", err)
	}

	if len(job.lookup) != 2 {
		t.Fatalf("expected two lookup entries, got %d", len(job.lookup))
	}

	expectedSortedHash := fnv.New32a()
	_, _ = expectedSortedHash.Write(sortedValue)
	entry := job.lookup[1]
	if !entry.hasValueHash || entry.valueHash != expectedSortedHash.Sum32() {
		t.Fatalf("sorted set lookup should contain value hash")
	}
}

func TestMergeV2ApplyLookupUpdatesSecondaryIndexes(t *testing.T) {
	clk := ttl.NewRealClock()
	db := &DB{
		opt: DefaultOptions,
		bucketMgr: &BucketManager{
			BucketInfoMapper: map[core.BucketId]*core.Bucket{},
		},
	}
	db.Index = db.newIndex()
	db.ttlService = ttl.NewService(clk, ttl.DefaultConfig(), db.handleExpiredKeys)

	// Prepare buckets
	buckets := []struct {
		id   core.BucketId
		ds   core.DataStructure
		name string
	}{
		{1, DataStructureSet, "set"},
		{2, DataStructureList, "list"},
		{3, DataStructureSortedSet, "zset"},
	}

	for _, b := range buckets {
		db.bucketMgr.BucketInfoMapper[b.id] = &core.Bucket{Meta: &core.BucketMeta{}, Id: b.id, Ds: uint16(b.ds), Name: b.name}
	}

	// Set bucket
	setRecord := &core.Record{Value: []byte("member"), FileID: 10, Timestamp: 1, TTL: Persistent}
	setIdx := db.Index.Set.GetWithDefault(buckets[0].id)
	if err := setIdx.SAdd("set-key", [][]byte{setRecord.Value}, []*core.Record{setRecord}); err != nil {
		t.Fatalf("SAdd: %v", err)
	}
	setHash := fnv.New32a()
	_, _ = setHash.Write(setRecord.Value)

	// List bucket
	listIdx := db.Index.List.GetWithDefault(buckets[1].id)
	listKey := []byte("list-key")
	seq := uint64(42)
	listRecord := &core.Record{FileID: 11, Timestamp: 2, TTL: Persistent, TxID: 1}
	listIdx.Items[string(listKey)] = data.NewBTree(0) // bucketId 0 for test
	listIdx.Items[string(listKey)].InsertRecord(utils.ConvertUint64ToBigEndianBytes(seq), listRecord)

	// Sorted set bucket
	sortedIdx := db.Index.SortedSet.GetWithDefault(buckets[2].id)
	sortedValue := []byte("sorted-member")
	sortedRecord := &core.Record{Value: sortedValue, FileID: 12, Timestamp: 3, TTL: Persistent}
	if err := sortedIdx.ZAdd("zset-key", SCORE(1.5), sortedValue, sortedRecord); err != nil {
		t.Fatalf("ZAdd: %v", err)
	}
	sortedHash := fnv.New32a()
	_, _ = sortedHash.Write(sortedValue)

	job := &mergeV2Job{db: db}

	// Apply set lookup
	job.applyLookup(&mergeLookupEntry{
		hint: &HintEntry{
			BucketId:  uint64(buckets[0].id),
			Key:       []byte("set-key"),
			Ds:        uint16(DataStructureSet),
			FileID:    100,
			DataPos:   1000,
			Timestamp: 100,
			TTL:       5,
			ValueSize: 9,
		},
		origFileID:   setRecord.FileID,
		origDataPos:  setRecord.DataPos,
		valueHash:    setHash.Sum32(),
		hasValueHash: true,
	})

	if setRecord.FileID != 100 || setRecord.DataPos != 1000 {
		t.Fatalf("set record not updated: %+v", setRecord)
	}

	// Apply list lookup
	listKeyEncoded := utils.EncodeListKey(listKey, seq)
	job.applyLookup(&mergeLookupEntry{
		hint: &HintEntry{
			BucketId:  uint64(buckets[1].id),
			Key:       listKeyEncoded,
			Ds:        uint16(DataStructureList),
			Flag:      DataLPushFlag,
			FileID:    200,
			DataPos:   2000,
			Timestamp: 200,
			TTL:       6,
			ValueSize: 7,
		},
		origFileID:  listRecord.FileID,
		origDataPos: listRecord.DataPos,
	})

	if listRecord.FileID != 200 || listRecord.DataPos != 2000 {
		t.Fatalf("list record not updated: %+v", listRecord)
	}

	// Apply sorted set lookup
	sortedKey := []byte("zset-key" + SeparatorForZSetKey + "1.5")
	job.applyLookup(&mergeLookupEntry{
		hint: &HintEntry{
			BucketId:  uint64(buckets[2].id),
			Key:       sortedKey,
			Ds:        uint16(DataStructureSortedSet),
			FileID:    300,
			DataPos:   3000,
			Timestamp: 300,
			TTL:       7,
			ValueSize: 13,
		},
		origFileID:   sortedRecord.FileID,
		origDataPos:  sortedRecord.DataPos,
		valueHash:    sortedHash.Sum32(),
		hasValueHash: true,
	})

	node := sortedIdx.M["zset-key"].dict[sortedHash.Sum32()]
	if node == nil || node.record.FileID != 300 || node.record.DataPos != 3000 {
		t.Fatalf("sorted set node not updated: %+v", node)
	}
}

// TestMergeV2ConcurrentWritesDuringFullMerge tests the critical scenario where
// db.Merge() runs concurrently with ongoing write transactions. This validates
// that the merge operation doesn't corrupt data or lose updates.
func TestMergeV2ConcurrentWritesDuringFullMerge(t *testing.T) {
	dir := t.TempDir()

	opts := DefaultOptions
	opts.Dir = dir
	opts.SegmentSize = 16 * 1024 // Small segments to force multiple files
	opts.EnableMergeV2 = true
	opts.RWMode = FileIO

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	bucket := "test-bucket"
	if err := db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, bucket)
	}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}

	// Phase 1: Populate initial data (to be merged)
	numInitialKeys := 500 // Increased to force multiple files
	initialData := make(map[string][]byte)
	valueSize := bytes.Repeat([]byte("x"), 200) // Larger values
	for i := 0; i < numInitialKeys; i++ {
		key := fmt.Sprintf("key-%04d", i)
		value := append([]byte(fmt.Sprintf("initial-value-%04d-", i)), valueSize...)
		initialData[key] = value

		if err := db.Update(func(tx *Tx) error {
			return tx.Put(bucket, []byte(key), value, Persistent)
		}); err != nil {
			t.Fatalf("put initial key %s: %v", key, err)
		}
	}

	// Ensure multiple data files exist
	userIDs, _, err := enumerateDataFileIDs(dir)
	if err != nil {
		t.Fatalf("enumerate data files: %v", err)
	}
	if len(userIDs) < 2 {
		t.Fatalf("expected at least 2 data files, got %d", len(userIDs))
	}

	// Phase 2: Start merge in background
	mergeDone := make(chan error, 1)
	mergeStarted := make(chan struct{})

	go func() {
		close(mergeStarted)
		mergeDone <- db.Merge()
	}()

	<-mergeStarted
	time.Sleep(10 * time.Millisecond) // Give merge time to start

	// Phase 3: Concurrent writes while merge is running
	numConcurrentWrites := 100
	concurrentData := make(map[string][]byte)
	var dataMu sync.Mutex
	var wg sync.WaitGroup

	for i := 0; i < numConcurrentWrites; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()

			key := fmt.Sprintf("key-%04d", idx) // Overwrite some existing keys
			value := []byte(fmt.Sprintf("concurrent-value-%04d", idx))

			if err := db.Update(func(tx *Tx) error {
				return tx.Put(bucket, []byte(key), value, Persistent)
			}); err != nil {
				t.Errorf("concurrent write failed for key %s: %v", key, err)
				return
			}

			// Track what we wrote
			dataMu.Lock()
			concurrentData[key] = value
			dataMu.Unlock()
		}(i)

		// Add some new keys too
		if i%2 == 0 {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()

				key := fmt.Sprintf("new-key-%04d", idx)
				value := []byte(fmt.Sprintf("new-value-%04d", idx))

				if err := db.Update(func(tx *Tx) error {
					return tx.Put(bucket, []byte(key), value, Persistent)
				}); err != nil {
					t.Errorf("concurrent new key write failed for %s: %v", key, err)
					return
				}

				dataMu.Lock()
				concurrentData[key] = value
				dataMu.Unlock()
			}(i)
		}
	}

	wg.Wait()

	// Wait for merge to complete
	if err := <-mergeDone; err != nil {
		t.Fatalf("merge failed: %v", err)
	}

	// Phase 4: Verify all data is correct
	for key, expectedValue := range concurrentData {
		var got []byte
		if err := db.View(func(tx *Tx) error {
			val, err := tx.Get(bucket, []byte(key))
			if err != nil {
				return err
			}
			got = val
			return nil
		}); err != nil {
			t.Errorf("failed to get key %s: %v", key, err)
			continue
		}

		if !bytes.Equal(got, expectedValue) {
			t.Errorf("key %s: expected %q, got %q", key, expectedValue, got)
		}
	}

	// Verify keys not updated should have initial values
	for key, expectedValue := range initialData {
		if _, updated := concurrentData[key]; updated {
			continue // Skip keys we overwrote
		}

		var got []byte
		if err := db.View(func(tx *Tx) error {
			val, err := tx.Get(bucket, []byte(key))
			if err != nil {
				return err
			}
			got = val
			return nil
		}); err != nil {
			t.Errorf("failed to get initial key %s: %v", key, err)
			continue
		}

		if !bytes.Equal(got, expectedValue) {
			t.Errorf("initial key %s: expected %q, got %q", key, expectedValue, got)
		}
	}
}

// TestMergeV2ReopenAfterConcurrentMerge validates the critical correctness guarantee:
// even if merge writes stale hints (due to concurrent updates), index rebuild on reopen
// must correctly handle this by processing files in order (merge files first, then normal files).
func TestMergeV2ReopenAfterConcurrentMerge(t *testing.T) {
	dir := t.TempDir()

	opts := DefaultOptions
	opts.Dir = dir
	opts.SegmentSize = 16 * 1024
	opts.EnableMergeV2 = true
	opts.EnableHintFile = true // Critical: test hint file rebuild
	opts.RWMode = FileIO

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}

	bucket := "bucket"
	if err := db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, bucket)
	}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}

	// Populate data to trigger merge
	valueSize := bytes.Repeat([]byte("x"), 200)
	for i := 0; i < 300; i++ {
		key := fmt.Sprintf("key-%03d", i)
		value := append([]byte(fmt.Sprintf("initial-%03d-", i)), valueSize...)
		if err := db.Update(func(tx *Tx) error {
			return tx.Put(bucket, []byte(key), value, Persistent)
		}); err != nil {
			t.Fatalf("put: %v", err)
		}
	}

	// Trigger merge
	mergeDone := make(chan error, 1)
	mergeStarted := make(chan struct{})
	go func() {
		close(mergeStarted)
		mergeDone <- db.Merge()
	}()

	<-mergeStarted
	time.Sleep(5 * time.Millisecond)

	// Concurrent update (this creates the "stale hint" scenario)
	staleCandidateKey := "key-050"
	freshValue := []byte("fresh-value-after-merge-started")

	if err := db.Update(func(tx *Tx) error {
		return tx.Put(bucket, []byte(staleCandidateKey), freshValue, Persistent)
	}); err != nil {
		t.Fatalf("concurrent update: %v", err)
	}

	// Wait for merge
	if err := <-mergeDone; err != nil {
		t.Fatalf("merge: %v", err)
	}

	// Verify correctness BEFORE reopen (should have fresh value)
	var beforeReopen []byte
	if err := db.View(func(tx *Tx) error {
		val, err := tx.Get(bucket, []byte(staleCandidateKey))
		if err != nil {
			return err
		}
		beforeReopen = append([]byte(nil), val...)
		return nil
	}); err != nil {
		t.Fatalf("get before reopen: %v", err)
	}

	if !bytes.Equal(beforeReopen, freshValue) {
		t.Fatalf("before reopen: expected %q, got %q", freshValue, beforeReopen)
	}

	// Close and reopen - this triggers index rebuild from hint files
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	db = nil

	db, err = Open(opts)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	// THE CRITICAL TEST: After reopen, data must still be correct
	// Even though merge may have written a stale hint for this key,
	// the index rebuild should use the fresh value from the normal file.
	var afterReopen []byte
	if err := db.View(func(tx *Tx) error {
		val, err := tx.Get(bucket, []byte(staleCandidateKey))
		if err != nil {
			return err
		}
		afterReopen = append([]byte(nil), val...)
		return nil
	}); err != nil {
		t.Fatalf("get after reopen: %v", err)
	}

	if !bytes.Equal(afterReopen, freshValue) {
		t.Fatalf("CRITICAL FAILURE: after reopen: expected %q, got %q - stale hint was not overwritten!",
			freshValue, afterReopen)
	}

	// Verify all other keys are still correct
	for i := 0; i < 300; i++ {
		key := fmt.Sprintf("key-%03d", i)
		if key == staleCandidateKey {
			continue
		}

		expectedValue := append([]byte(fmt.Sprintf("initial-%03d-", i)), valueSize...)
		var got []byte
		if err := db.View(func(tx *Tx) error {
			val, err := tx.Get(bucket, []byte(key))
			if err != nil {
				return err
			}
			got = val
			return nil
		}); err != nil {
			t.Errorf("key %s: %v", key, err)
			continue
		}

		if !bytes.Equal(got, expectedValue) {
			t.Errorf("key %s: expected length %d, got length %d", key, len(expectedValue), len(got))
		}
	}
}

// TestMergeV2MultiDataStructuresConcurrent tests merge with all data structures together
func TestMergeV2MultiDataStructuresConcurrent(t *testing.T) {
	opts := DefaultOptions
	dir := t.TempDir()
	opts.Dir = dir
	opts.SegmentSize = 256 * 1024 // 256KB
	opts.EnableHintFile = true

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	bucketBTree := "btree-bucket"
	bucketList := "list-bucket"
	bucketSet := "set-bucket"
	bucketZSet := "zset-bucket"

	if err := db.Update(func(tx *Tx) error {
		if err := tx.NewBucket(DataStructureBTree, bucketBTree); err != nil {
			return err
		}

		if err := tx.NewBucket(DataStructureList, bucketList); err != nil {
			return err
		}

		if err := tx.NewBucket(DataStructureSet, bucketSet); err != nil {
			return err
		}

		if err := tx.NewBucket(DataStructureSortedSet, bucketZSet); err != nil {
			return err
		}

		return nil
	}); err != nil {
		t.Fatalf("create buckets: %v", err)
	}

	// Phase 1: Create data across all data structures to trigger multiple files
	numKeys := 2000
	valueSize := bytes.Repeat([]byte("x"), 200)

	for i := 0; i < numKeys; i++ {
		if err := db.Update(func(tx *Tx) error {
			// BTree key-value
			key := fmt.Sprintf("btree-key-%03d", i)
			value := append([]byte(fmt.Sprintf("btree-val-%03d-", i)), valueSize...)
			if err := tx.Put(bucketBTree, []byte(key), value, Persistent); err != nil {
				return err
			}

			// List operations
			listKey := fmt.Sprintf("list-%03d", i)
			listVal := fmt.Sprintf("list-val-%03d", i)
			if err := tx.RPush(bucketList, []byte(listKey), []byte(listVal)); err != nil {
				return err
			}

			// Set operations
			setKey := fmt.Sprintf("set-%03d", i)
			setMember := fmt.Sprintf("member-%03d", i)
			if err := tx.SAdd(bucketSet, []byte(setKey), []byte(setMember)); err != nil {
				return err
			}

			// Sorted Set operations
			zsetKey := fmt.Sprintf("zset-%03d", i)
			zsetMember := fmt.Sprintf("zmember-%03d", i)
			if err := tx.ZAdd(bucketZSet, []byte(zsetKey), float64(i), []byte(zsetMember)); err != nil {
				return err
			}

			return nil
		}); err != nil {
			t.Fatalf("initial write %d: %v", i, err)
		}
	}

	// Phase 2: Start merge in background
	mergeStarted := make(chan struct{})
	mergeDone := make(chan error, 1)

	go func() {
		close(mergeStarted)
		mergeDone <- db.Merge()
	}()

	<-mergeStarted
	time.Sleep(10 * time.Millisecond)

	// Phase 3: Concurrent operations on all data structures during merge
	var wg sync.WaitGroup
	numOps := 50

	// BTree concurrent updates
	for i := 0; i < numOps; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			key := fmt.Sprintf("btree-key-%03d", idx)
			value := []byte(fmt.Sprintf("concurrent-btree-%03d", idx))
			_ = db.Update(func(tx *Tx) error {
				return tx.Put(bucketBTree, []byte(key), value, Persistent)
			})
		}(i)
	}

	// List concurrent pushes
	for i := 0; i < numOps; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			listKey := fmt.Sprintf("list-%03d", idx)
			listVal := fmt.Sprintf("concurrent-list-%03d", idx)
			_ = db.Update(func(tx *Tx) error {
				return tx.RPush(bucketList, []byte(listKey), []byte(listVal))
			})
		}(i)
	}

	// Set concurrent adds
	for i := 0; i < numOps; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			setKey := fmt.Sprintf("set-%03d", idx)
			setMember := fmt.Sprintf("concurrent-member-%03d", idx)
			_ = db.Update(func(tx *Tx) error {
				return tx.SAdd(bucketSet, []byte(setKey), []byte(setMember))
			})
		}(i)
	}

	// Sorted Set concurrent adds
	for i := 0; i < numOps; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			zsetKey := fmt.Sprintf("zset-%03d", idx)
			zsetMember := fmt.Sprintf("concurrent-zmember-%03d", idx)
			_ = db.Update(func(tx *Tx) error {
				return tx.ZAdd(bucketZSet, []byte(zsetKey), float64(1000+idx), []byte(zsetMember))
			})
		}(i)
	}

	wg.Wait()

	// Wait for merge
	if err := <-mergeDone; err != nil {
		t.Fatalf("merge: %v", err)
	}

	// Phase 4: Verify all data structures are correct
	if err := db.View(func(tx *Tx) error {
		// Check BTree
		for i := 0; i < numOps; i++ {
			key := fmt.Sprintf("btree-key-%03d", i)
			val, err := tx.Get(bucketBTree, []byte(key))
			if err != nil {
				return fmt.Errorf("btree get %s: %w", key, err)
			}
			expected := []byte(fmt.Sprintf("concurrent-btree-%03d", i))
			if !bytes.Equal(val, expected) {
				return fmt.Errorf("btree %s: expected %q, got %q", key, expected, val)
			}
		}

		// Check Lists
		for i := 0; i < numOps; i++ {
			listKey := fmt.Sprintf("list-%03d", i)
			items, err := tx.LRange(bucketList, []byte(listKey), 0, -1)
			if err != nil {
				return fmt.Errorf("list range %s: %w", listKey, err)
			}
			if len(items) < 2 {
				return fmt.Errorf("list %s: expected at least 2 items, got %d", listKey, len(items))
			}
		}

		// Check Sets
		for i := 0; i < numOps; i++ {
			setKey := fmt.Sprintf("set-%03d", i)
			members, err := tx.SMembers(bucketSet, []byte(setKey))
			if err != nil {
				return fmt.Errorf("set members %s: %w", setKey, err)
			}
			if len(members) < 2 {
				return fmt.Errorf("set %s: expected at least 2 members, got %d", setKey, len(members))
			}
		}

		// Check Sorted Sets
		for i := 0; i < numOps; i++ {
			zsetKey := fmt.Sprintf("zset-%03d", i)
			nodes, err := tx.ZMembers(bucketZSet, []byte(zsetKey))
			if err != nil {
				return fmt.Errorf("zset members %s: %w", zsetKey, err)
			}
			if len(nodes) < 2 {
				return fmt.Errorf("zset %s: expected at least 2 nodes, got %d", zsetKey, len(nodes))
			}
		}

		return nil
	}); err != nil {
		t.Fatalf("verification: %v", err)
	}
}

func TestMergeV2RewriteFileSkipsCorruptedEntries(t *testing.T) {
	dir := t.TempDir()
	fid := int64(0)
	path := getDataPath(fid, dir)

	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create data file: %v", err)
	}

	bucketID := core.BucketId(1)
	now := uint64(time.Now().Unix())

	entries := []*core.Entry{
		createTestEntry(bucketID, []byte("uncommitted"), []byte("v1"), DataSetFlag, UnCommitted, Persistent, now, 1, DataStructureBTree),
		createTestEntry(bucketID, []byte("deleted"), []byte("v2"), DataDeleteFlag, Committed, Persistent, now, 2, DataStructureBTree),
		createTestEntry(bucketID, []byte("expired"), []byte("v3"), DataSetFlag, Committed, 1, uint64(time.Now().Add(-2*time.Second).Unix()), 3, DataStructureBTree),
		createTestEntry(bucketID, []byte("nonpending"), []byte("v4"), DataSetFlag, Committed, Persistent, now, 4, DataStructureBTree),
	}

	goodEntry := createTestEntry(bucketID, []byte("good"), []byte("keep"), DataSetFlag, Committed, Persistent, now, 5, DataStructureBTree)

	goodOff := int64(0)
	for _, e := range entries {
		n, err := f.Write(e.Encode())
		if err != nil {
			t.Fatalf("write entry: %v", err)
		}
		goodOff += int64(n)
	}
	if _, err := f.Write(goodEntry.Encode()); err != nil {
		t.Fatalf("write entry: %v", err)
	}

	if _, err := f.Write([]byte{0x01, 0x02, 0x03}); err != nil {
		t.Fatalf("write tail: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close test data file: %v", err)
	}

	bt := data.NewBTree(0) // bucketId 0 for test
	bt.InsertRecord(goodEntry.Key, (&core.Record{}).
		WithFileId(fid).
		WithDataPos(uint64(goodOff)).
		WithTimestamp(goodEntry.Meta.Timestamp).
		WithTTL(goodEntry.Meta.TTL).
		WithTxID(goodEntry.Meta.TxID).
		WithKey(goodEntry.Key))

	clk := ttl.NewRealClock()
	db := &DB{
		opt: Options{
			Dir:                  dir,
			BufferSizeOfRecovery: 4096,
			SegmentSize:          1 << 16,
		},
		bucketMgr: &BucketManager{
			BucketInfoMapper: map[core.BucketId]*core.Bucket{
				bucketID: {Meta: &core.BucketMeta{}, Id: bucketID, Ds: uint16(DataStructureBTree)},
			},
		},
	}
	db.Index = db.newIndex()
	db.Index.BTree.Idx[bucketID] = bt
	db.ttlService = ttl.NewService(clk, ttl.DefaultConfig(), db.handleExpiredKeys)

	mock := &mockRWManager{}
	job := &mergeV2Job{
		db:      db,
		outputs: []*mergeOutput{{fileID: GetMergeFileID(0), dataFile: &DataFile{rwManager: mock}}},
	}

	if err := job.rewriteFile(fid); err != nil {
		t.Fatalf("rewriteFile: %v", err)
	}

	if len(mock.writes) != 1 {
		t.Fatalf("expected exactly one merged entry, got %d", len(mock.writes))
	}

	want := goodEntry.Encode()
	got := mock.writes[0].data
	if len(got) != len(want) {
		t.Fatalf("unexpected encoded size: got %d want %d", len(got), len(want))
	}
	for i := range want {
		if want[i] != got[i] {
			t.Fatalf("merged entry mismatch at %d", i)
		}
	}

	if len(job.lookup) != 1 {
		t.Fatalf("expected lookup entry for merged record")
	}
	lookup := job.lookup[0]
	if lookup.origFileID != fid || lookup.origDataPos != uint64(goodOff) {
		t.Fatalf("lookup source position = (%d,%d), want (%d,%d)",
			lookup.origFileID, lookup.origDataPos, fid, goodOff)
	}
}

func TestMergeV2AbortAggregatesCleanupErrors(t *testing.T) {
	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	hintDir := filepath.Join(dir, "hint")
	if err := os.Mkdir(dataDir, 0o755); err != nil {
		t.Fatalf("mkdir data: %v", err)
	}
	if err := os.Mkdir(hintDir, 0o755); err != nil {
		t.Fatalf("mkdir hint: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "keep"), []byte("x"), 0o644); err != nil {
		t.Fatalf("write data file: %v", err)
	}
	if err := os.WriteFile(filepath.Join(hintDir, "keep"), []byte("x"), 0o644); err != nil {
		t.Fatalf("write hint file: %v", err)
	}

	mock := &mockRWManager{syncErr: errors.New("sync fail"), closeErr: errors.New("close fail")}
	hintWriter := &failingHintWriter{syncErr: errors.New("hint sync fail"), closeErr: errors.New("hint close fail")}
	collector := NewHintCollector(1, hintWriter, 1)

	job := &mergeV2Job{
		db: &DB{opt: Options{Dir: dir}},
		outputs: []*mergeOutput{
			{
				seq:       1,
				dataPath:  dataDir,
				hintPath:  hintDir,
				dataFile:  &DataFile{rwManager: mock},
				collector: collector,
			},
		},
	}

	original := errors.New("merge failed")
	err := job.abort(original)
	if err == nil {
		t.Fatal("abort should surface cleanup failures")
	}
	if !errors.Is(err, original) {
		t.Fatalf("original error should be wrapped, got %v", err)
	}
	if !strings.Contains(err.Error(), "failed to close output") || !strings.Contains(err.Error(), "failed to remove data file") {
		t.Fatalf("aggregated error missing details: %v", err)
	}
	if mock.syncCalls != 0 || mock.closeCalls != 1 {
		t.Fatalf("abort should close without syncing data file: sync=%d close=%d", mock.syncCalls, mock.closeCalls)
	}
	if hintWriter.syncCalls != 0 || hintWriter.closeCalls != 1 {
		t.Fatalf("abort should close without syncing hint writer: sync=%d close=%d", hintWriter.syncCalls, hintWriter.closeCalls)
	}
}

func TestMergeV2CleanupOldFilesPropagatesErrors(t *testing.T) {
	dir := t.TempDir()
	nested := filepath.Join(dir, "old")
	if err := os.MkdirAll(filepath.Join(nested, "child"), 0o755); err != nil {
		t.Fatalf("mkdir nested: %v", err)
	}

	job := &mergeV2Job{
		db:      &DB{opt: Options{Dir: dir}, fm: NewFileManager(FileIO, 1, 0.5, 1<<12)},
		oldData: []string{nested},
	}

	if err := job.cleanupOldFiles(); err == nil {
		t.Fatal("cleanupOldFiles should surface removal errors")
	}
}

// TestMergeV2CrashAfterCommitKeepsData stops a merge right after the manifest is
// marked committed, before the old files are removed, and reopens the database.
// Recovery removes the old files at that point, so the merge files and their hint
// files must already be complete on disk.
func TestMergeV2CrashAfterCommitKeepsData(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions
	opts.Dir = dir
	opts.SegmentSize = 256 * 1024
	opts.EnableMergeV2 = true
	opts.EnableHintFile = true

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}

	bucket := "bucket"
	if err := db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, bucket)
	}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}

	const numKeys = 3000
	value := bytes.Repeat([]byte("v"), 100)
	for i := 0; i < numKeys; i++ {
		key := []byte(fmt.Sprintf("key-%05d", i))
		if err := db.Update(func(tx *Tx) error {
			return tx.Put(bucket, key, value, Persistent)
		}); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}

	errCrash := errors.New("simulated crash")
	mergeV2TestHookCommitted = func() error { return errCrash }
	defer func() { mergeV2TestHookCommitted = nil }()

	if err := db.Merge(); !errors.Is(err, errCrash) {
		t.Fatalf("merge: expected simulated crash, got %v", err)
	}
	mergeV2TestHookCommitted = nil
	if err := db.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	db, err = Open(opts)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() {
		_ = db.Close()
	}()

	missing := 0
	if err := db.View(func(tx *Tx) error {
		for i := 0; i < numKeys; i++ {
			got, err := tx.Get(bucket, []byte(fmt.Sprintf("key-%05d", i)))
			if err != nil || !bytes.Equal(got, value) {
				missing++
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("view: %v", err)
	}
	if missing != 0 {
		t.Fatalf("%d of %d keys lost after a crash right after the merge commit", missing, numKeys)
	}
}

func TestMergeV2KeepsEveryEntryOfMultiEntryTx(t *testing.T) {
	for _, hint := range []bool{false, true} {
		t.Run(fmt.Sprintf("hint=%v", hint), func(t *testing.T) {
			opts := DefaultOptions
			opts.Dir = t.TempDir()
			opts.SegmentSize = 64 * KB
			opts.EnableMergeV2 = true
			opts.EnableHintFile = hint

			db, err := Open(opts)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			if err := db.Update(func(tx *Tx) error {
				if err := tx.NewBucket(DataStructureBTree, "kv"); err != nil {
					return err
				}
				if err := tx.NewBucket(DataStructureList, "list"); err != nil {
					return err
				}
				return tx.NewBucket(DataStructureSet, "set")
			}); err != nil {
				t.Fatalf("create buckets: %v", err)
			}

			// Transactions with several entries each. Only the last entry of
			// a transaction carries the Committed status.
			if err := db.Update(func(tx *Tx) error {
				if err := tx.RPush("list", []byte("l"), []byte("a"), []byte("b"), []byte("c")); err != nil {
					return err
				}
				return tx.SAdd("set", []byte("s"), []byte("x"), []byte("y"), []byte("z"))
			}); err != nil {
				t.Fatalf("write list and set: %v", err)
			}
			if err := db.Update(func(tx *Tx) error {
				for i := 0; i < 3; i++ {
					if err := tx.Put("kv", []byte(fmt.Sprintf("key-%d", i)), []byte("old"), Persistent); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("write kv: %v", err)
			}

			// Overwrite key-2, the entry that carried the Committed status, so
			// the merge copies key-0 and key-1 without it, and add another
			// entry after them.
			if err := db.Update(func(tx *Tx) error {
				return tx.Put("kv", []byte("key-2"), []byte("val-2"), Persistent)
			}); err != nil {
				t.Fatalf("overwrite: %v", err)
			}
			if err := db.Update(func(tx *Tx) error {
				return tx.Put("kv", []byte("after"), []byte("after"), Persistent)
			}); err != nil {
				t.Fatalf("write after: %v", err)
			}

			// Fill a few segments with overwrites so the merge has files to rewrite.
			for i := 0; i < 2000; i++ {
				if err := db.Update(func(tx *Tx) error {
					return tx.Put("kv", []byte("hot"), make([]byte, 100), Persistent)
				}); err != nil {
					t.Fatalf("fill: %v", err)
				}
			}

			if err := db.Merge(); err != nil {
				t.Fatalf("merge: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}

			db, err = Open(opts)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer func() { _ = db.Close() }()

			if err := db.View(func(tx *Tx) error {
				for i, want := range []string{"old", "old", "val-2"} {
					v, err := tx.Get("kv", []byte(fmt.Sprintf("key-%d", i)))
					if err != nil {
						return fmt.Errorf("get key-%d: %w", i, err)
					}
					if string(v) != want {
						return fmt.Errorf("key-%d = %q, want %q", i, v, want)
					}
				}
				if _, err := tx.Get("kv", []byte("after")); err != nil {
					return fmt.Errorf("get after: %w", err)
				}
				items, err := tx.LRange("list", []byte("l"), 0, -1)
				if err != nil {
					return fmt.Errorf("lrange: %w", err)
				}
				if got := string(bytes.Join(items, []byte(","))); got != "a,b,c" {
					return fmt.Errorf("list = %q, want %q", got, "a,b,c")
				}
				members, err := tx.SMembers("set", []byte("s"))
				if err != nil {
					return fmt.Errorf("smembers: %w", err)
				}
				if len(members) != 3 {
					return fmt.Errorf("set has %d members, want 3", len(members))
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestMergeV2ApplyLookupIgnoresMissingTargets checks that applyLookup leaves
// the indexes alone when the entry it merged is no longer the one they point
// to: the bucket, key, member or list item is gone, or the hint can't be
// matched to a member.
func TestMergeV2ApplyLookupIgnoresMissingTargets(t *testing.T) {
	clk := ttl.NewRealClock()
	db := &DB{
		opt: DefaultOptions,
		bucketMgr: &BucketManager{
			BucketInfoMapper: map[core.BucketId]*core.Bucket{},
		},
	}
	db.Index = db.newIndex()
	db.ttlService = ttl.NewService(clk, ttl.DefaultConfig(), db.handleExpiredKeys)

	const (
		btreeBucket  = core.BucketId(1)
		setBucket    = core.BucketId(2)
		listBucket   = core.BucketId(3)
		zsetBucket   = core.BucketId(4)
		absentBucket = core.BucketId(99)
	)

	btreeRecord := &core.Record{Key: []byte("kv-key"), Value: []byte("v"), FileID: 10, Timestamp: 1, TTL: Persistent}
	db.Index.BTree.GetWithDefault(btreeBucket).InsertRecord(btreeRecord.Key, btreeRecord)

	setRecord := &core.Record{Value: []byte("member"), FileID: 11, Timestamp: 1, TTL: Persistent}
	if err := db.Index.Set.GetWithDefault(setBucket).SAdd("set-key", [][]byte{setRecord.Value}, []*core.Record{setRecord}); err != nil {
		t.Fatalf("SAdd: %v", err)
	}

	listKey := []byte("list-key")
	listRecord := &core.Record{FileID: 12, Timestamp: 1, TTL: Persistent}
	listIdx := db.Index.List.GetWithDefault(listBucket)
	listIdx.Items[string(listKey)] = data.NewBTree(0)
	listIdx.Items[string(listKey)].InsertRecord(utils.ConvertUint64ToBigEndianBytes(1), listRecord)

	zsetValue := []byte("sorted-member")
	zsetRecord := &core.Record{Value: zsetValue, FileID: 13, Timestamp: 1, TTL: Persistent}
	if err := db.Index.SortedSet.GetWithDefault(zsetBucket).ZAdd("zset-key", SCORE(1.5), zsetValue, zsetRecord); err != nil {
		t.Fatalf("ZAdd: %v", err)
	}
	zsetHash := fnv.New32a()
	_, _ = zsetHash.Write(zsetValue)

	hint := func(bucket core.BucketId, ds core.DataStructure, key []byte) *HintEntry {
		return &HintEntry{
			BucketId:  uint64(bucket),
			Key:       key,
			Ds:        uint16(ds),
			Flag:      DataSetFlag,
			FileID:    500,
			DataPos:   5000,
			Timestamp: 100,
		}
	}
	listHint := func(bucket core.BucketId, key []byte, seq uint64, flag uint16) *HintEntry {
		h := hint(bucket, DataStructureList, utils.EncodeListKey(key, seq))
		h.Flag = flag
		return h
	}
	zsetKey := []byte("zset-key" + SeparatorForZSetKey + "1.5")

	cases := map[string]*mergeLookupEntry{
		"nil hint":               {},
		"btree bucket missing":   {hint: hint(absentBucket, DataStructureBTree, btreeRecord.Key)},
		"btree key missing":      {hint: hint(btreeBucket, DataStructureBTree, []byte("other"))},
		"set bucket missing":     {hint: hint(absentBucket, DataStructureSet, []byte("set-key")), hasValueHash: true},
		"set key missing":        {hint: hint(setBucket, DataStructureSet, []byte("other")), hasValueHash: true},
		"set without value hash": {hint: hint(setBucket, DataStructureSet, []byte("set-key"))},
		"set member missing":     {hint: hint(setBucket, DataStructureSet, []byte("set-key")), valueHash: 1, hasValueHash: true},
		"list pop flag":          {hint: listHint(listBucket, listKey, 1, DataLPopFlag)},
		"list bucket missing":    {hint: listHint(absentBucket, listKey, 1, DataRPushFlag)},
		"list key missing":       {hint: listHint(listBucket, []byte("other"), 1, DataRPushFlag)},
		"list item missing":      {hint: listHint(listBucket, listKey, 2, DataRPushFlag)},
		"zset bucket missing":    {hint: hint(absentBucket, DataStructureSortedSet, zsetKey), valueHash: zsetHash.Sum32(), hasValueHash: true},
		"zset key missing":       {hint: hint(zsetBucket, DataStructureSortedSet, []byte("other"+SeparatorForZSetKey+"1.5")), valueHash: zsetHash.Sum32(), hasValueHash: true},
		"zset without hash":      {hint: hint(zsetBucket, DataStructureSortedSet, zsetKey)},
		"zset member missing":    {hint: hint(zsetBucket, DataStructureSortedSet, zsetKey), valueHash: zsetHash.Sum32() + 1, hasValueHash: true},
		// The record moved after the entry was rewritten (concurrent update).
		"btree record moved": {hint: hint(btreeBucket, DataStructureBTree, btreeRecord.Key), origFileID: btreeRecord.FileID, origDataPos: btreeRecord.DataPos + 1},
	}

	job := &mergeV2Job{db: db}
	job.applyLookup(nil)
	for name, entry := range cases {
		job.applyLookup(entry)
		for _, r := range []*core.Record{btreeRecord, setRecord, listRecord, zsetRecord} {
			if r.FileID == 500 || r.DataPos == 5000 {
				t.Fatalf("%s: record was updated: %+v", name, r)
			}
		}
	}

	// The same lookups pointing at the unchanged entries do update them.
	job.applyLookup(&mergeLookupEntry{hint: hint(btreeBucket, DataStructureBTree, btreeRecord.Key), origFileID: btreeRecord.FileID, origDataPos: btreeRecord.DataPos})
	job.applyLookup(&mergeLookupEntry{hint: listHint(listBucket, listKey, 1, DataRPushFlag), origFileID: listRecord.FileID, origDataPos: listRecord.DataPos})
	job.applyLookup(&mergeLookupEntry{hint: hint(zsetBucket, DataStructureSortedSet, zsetKey), origFileID: zsetRecord.FileID, origDataPos: zsetRecord.DataPos, valueHash: zsetHash.Sum32(), hasValueHash: true})
	for _, r := range []*core.Record{btreeRecord, listRecord, zsetRecord} {
		if r.FileID != 500 || r.DataPos != 5000 {
			t.Fatalf("record not updated: %+v", r)
		}
	}
}

// fillUntilMultipleFiles calls fill until the database has at least two data
// files, so that a merge has something to do.
func fillUntilMultipleFiles(t *testing.T, db *DB, fill func()) {
	t.Helper()
	for attempts := 0; attempts < 10; attempts++ {
		userIDs, _, err := enumerateDataFileIDs(db.opt.Dir)
		if err != nil {
			t.Fatalf("enumerate data files: %v", err)
		}
		if len(userIDs) >= 2 {
			return
		}
		fill()
	}
	t.Fatal("expected multiple data files for merge test")
}

// driveMergeV2WithHook runs a complete merge job on db. onEntry is invoked
// synchronously from rewriteFile for every rewritten entry, right after the
// entry was validated against the index and before it is written to the merge
// file: the window in which a concurrent writer can replace the index record.
func driveMergeV2WithHook(t *testing.T, db *DB, onEntry func(entry *core.Entry)) {
	t.Helper()

	job := &mergeV2Job{db: db}
	if err := job.prepare(); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	defer job.finish()
	if err := job.enterWritingState(); err != nil {
		t.Fatalf("enterWritingState: %v", err)
	}
	job.onRewriteEntry = onEntry
	if err := job.rewrite(); err != nil {
		t.Fatalf("rewrite: %v", err)
	}
	if err := job.writeHints(); err != nil {
		t.Fatalf("writeHints: %v", err)
	}
	if err := job.finalizeOutputs(); err != nil {
		t.Fatalf("finalizeOutputs: %v", err)
	}
	if err := job.commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if err := job.cleanupOldFiles(); err != nil {
		t.Fatalf("cleanupOldFiles: %v", err)
	}
}

// TestMergeV2ApplyLookupKeepsConcurrentBTreeUpdate updates the target key
// during merge after the entry was already checked for rewriting, using
// PutWithTimestamp with the merged entry's timestamp or an older one. Timestamp
// comparisons cannot tell which value is newer here, so applyLookup must rely
// on the source file position: the index record keeps its newer location and
// reads keep returning the fresh value.
func TestMergeV2ApplyLookupKeepsConcurrentBTreeUpdate(t *testing.T) {
	modes := []struct {
		name string
		mode EntryIdxMode
	}{
		{"HintKeyAndRAMIdxMode", HintKeyAndRAMIdxMode},
		{"HintKeyValAndRAMIdxMode", HintKeyValAndRAMIdxMode},
	}
	timestamps := []struct {
		name string
		diff uint64
	}{
		{"equal timestamp", 0},
		{"older timestamp", 1},
	}

	for _, m := range modes {
		for _, ts := range timestamps {
			t.Run(m.name+"/"+ts.name, func(t *testing.T) {
				dir := t.TempDir()
				opts := DefaultOptions
				opts.Dir = dir
				opts.SegmentSize = 8 * 1024
				opts.EnableMergeV2 = true
				opts.RWMode = FileIO
				opts.EntryIdxMode = m.mode
				opts.HintKeyAndRAMIdxCacheSize = 0

				db, err := Open(opts)
				if err != nil {
					t.Fatalf("open db: %v", err)
				}
				defer func() {
					if db != nil {
						_ = db.Close()
					}
				}()

				bucket := "bucket"
				targetKey := []byte("target")
				initialValue := []byte("initial")
				freshValue := []byte("fresh-value-written-during-merge")

				if err := db.Update(func(tx *Tx) error {
					return tx.NewBucket(DataStructureBTree, bucket)
				}); err != nil {
					t.Fatalf("create bucket: %v", err)
				}

				b, err := db.bucketMgr.GetBucket(DataStructureBTree, bucket)
				if err != nil {
					t.Fatalf("get bucket: %v", err)
				}
				bucketID := b.Id

				if err := db.Update(func(tx *Tx) error {
					return tx.Put(bucket, targetKey, initialValue, Persistent)
				}); err != nil {
					t.Fatalf("put initial value: %v", err)
				}

				fillerVal := bytes.Repeat([]byte("f"), 1024)
				fillSeq := 0
				fillUntilMultipleFiles(t, db, func() {
					for i := 0; i < 16; i++ {
						key := []byte(fmt.Sprintf("fill-%03d", fillSeq))
						fillSeq++
						if err := db.Update(func(tx *Tx) error {
							return tx.Put(bucket, key, fillerVal, Persistent)
						}); err != nil {
							t.Fatalf("populate filler: %v", err)
						}
					}
				})

				var freshFileID int64
				var freshDataPos uint64
				driveMergeV2WithHook(t, db, func(entry *core.Entry) {
					if entry.Meta.Ds != uint16(DataStructureBTree) || !bytes.Equal(entry.Key, targetKey) {
						return
					}
					if err := db.Update(func(tx *Tx) error {
						return tx.PutWithTimestamp(bucket, targetKey, freshValue, Persistent, entry.Meta.Timestamp-ts.diff)
					}); err != nil {
						t.Fatalf("concurrent PutWithTimestamp: %v", err)
					}
					bt, exist := db.Index.BTree.exist(bucketID)
					if !exist {
						t.Fatal("btree index missing after concurrent update")
					}
					record, ok := bt.FindForVerification(targetKey)
					if !ok {
						t.Fatal("target key missing after concurrent update")
					}
					freshFileID, freshDataPos = record.FileID, record.DataPos
				})

				bt, exist := db.Index.BTree.exist(bucketID)
				if !exist {
					t.Fatal("btree index missing after merge")
				}
				record, ok := bt.FindForVerification(targetKey)
				if !ok {
					t.Fatal("target key missing after merge")
				}
				if record.FileID != freshFileID || record.DataPos != freshDataPos {
					t.Fatalf("applyLookup moved the concurrently updated record: got (%d,%d), want (%d,%d)",
						record.FileID, record.DataPos, freshFileID, freshDataPos)
				}
				if IsMergeFile(record.FileID) {
					t.Fatalf("record points at merge file %d after concurrent update", record.FileID)
				}

				if err := db.View(func(tx *Tx) error {
					got, err := tx.Get(bucket, targetKey)
					if err != nil {
						return err
					}
					if !bytes.Equal(got, freshValue) {
						return fmt.Errorf("expected fresh value, got %q", got)
					}
					return nil
				}); err != nil {
					t.Fatalf("verify after merge: %v", err)
				}
			})
		}
	}
}

// TestMergeV2ApplyLookupKeepsConcurrentZSetScoreUpdate changes a sorted set
// member's score during merge within the same second as the merged entry, so
// the formatted score in the key changes length ("...|10" -> "...|10.5").
// applyLookup must not repoint the record at the stale copy: that would leave
// the record key ("...|10.5") inconsistent with the stored entry ("...|10")
// and make reads fail with ErrPayLoadSizeMismatch.
func TestMergeV2ApplyLookupKeepsConcurrentZSetScoreUpdate(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions
	opts.Dir = dir
	opts.SegmentSize = 8 * 1024
	opts.EnableMergeV2 = true
	opts.RWMode = FileIO
	opts.EntryIdxMode = HintKeyAndRAMIdxMode
	opts.HintKeyAndRAMIdxCacheSize = 0

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	bucket := "zset-bucket"
	userKey := []byte("member-key")
	member := []byte("member")
	staleEntryKey := []byte(string(userKey) + SeparatorForZSetKey + "10")
	freshEntryKey := []byte(string(userKey) + SeparatorForZSetKey + "10.5")

	if err := db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureSortedSet, bucket)
	}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}

	if err := db.Update(func(tx *Tx) error {
		return tx.ZAdd(bucket, userKey, 10, member)
	}); err != nil {
		t.Fatalf("zadd initial member: %v", err)
	}

	fillerVal := bytes.Repeat([]byte("f"), 1024)
	fillSeq := 0
	fillUntilMultipleFiles(t, db, func() {
		for i := 0; i < 16; i++ {
			key := []byte(fmt.Sprintf("fill-%03d", fillSeq))
			fillSeq++
			if err := db.Update(func(tx *Tx) error {
				return tx.ZAdd(bucket, key, float64(fillSeq), fillerVal)
			}); err != nil {
				t.Fatalf("populate filler: %v", err)
			}
		}
	})

	driveMergeV2WithHook(t, db, func(entry *core.Entry) {
		if entry.Meta.Ds != uint16(DataStructureSortedSet) || !bytes.Equal(entry.Key, staleEntryKey) {
			return
		}
		// Re-score the member within the same second, reusing the merged
		// entry's timestamp so the update cannot be ordered by time.
		if err := db.Update(func(tx *Tx) error {
			return tx.put(bucket, freshEntryKey, member, Persistent, DataZAddFlag, entry.Meta.Timestamp, DataStructureSortedSet)
		}); err != nil {
			t.Fatalf("concurrent ZAdd: %v", err)
		}
	})

	if err := db.View(func(tx *Tx) error {
		score, err := tx.ZScore(bucket, userKey, member)
		if err != nil {
			return fmt.Errorf("ZScore after merge: %w", err)
		}
		if score != 10.5 {
			return fmt.Errorf("ZScore after merge = %v, want 10.5", score)
		}

		members, err := tx.ZMembers(bucket, userKey)
		if err != nil {
			return fmt.Errorf("ZMembers after merge: %w", err)
		}
		if len(members) != 1 {
			return fmt.Errorf("ZMembers after merge returned %d members, want 1", len(members))
		}
		for m := range members {
			if !bytes.Equal(m.Value, member) || m.Score != 10.5 {
				return fmt.Errorf("member = {%q, %v}, want {%q, 10.5}", m.Value, m.Score, member)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("verify after merge: %v", err)
	}
}

// TestMergeV2ApplyLookupKeepsConcurrentSetUpdate re-adds the same set member
// during merge with the merged entry's timestamp. applyLookup must not repoint
// the member record at the stale copy: the record keeps the newer location.
func TestMergeV2ApplyLookupKeepsConcurrentSetUpdate(t *testing.T) {
	dir := t.TempDir()
	opts := DefaultOptions
	opts.Dir = dir
	opts.SegmentSize = 8 * 1024
	opts.EnableMergeV2 = true
	opts.RWMode = FileIO

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	bucket := "set-bucket"
	setKey := []byte("set-key")
	member := []byte("member")

	if err := db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureSet, bucket)
	}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}

	if err := db.Update(func(tx *Tx) error {
		return tx.SAdd(bucket, setKey, member)
	}); err != nil {
		t.Fatalf("add initial member: %v", err)
	}

	fillerVal := bytes.Repeat([]byte("f"), 1024)
	fillSeq := 0
	fillUntilMultipleFiles(t, db, func() {
		for i := 0; i < 16; i++ {
			key := []byte(fmt.Sprintf("fill-%03d", fillSeq))
			fillSeq++
			if err := db.Update(func(tx *Tx) error {
				return tx.SAdd(bucket, key, fillerVal)
			}); err != nil {
				t.Fatalf("populate filler: %v", err)
			}
		}
	})

	b, err := db.bucketMgr.GetBucket(DataStructureSet, bucket)
	if err != nil {
		t.Fatalf("get bucket: %v", err)
	}
	bucketID := b.Id
	memberHash, err := utils.GetFnv32(member)
	if err != nil {
		t.Fatalf("hash member: %v", err)
	}

	var freshFileID int64
	var freshDataPos uint64
	driveMergeV2WithHook(t, db, func(entry *core.Entry) {
		if entry.Meta.Ds != uint16(DataStructureSet) || !bytes.Equal(entry.Key, setKey) {
			return
		}
		// Set writes use second precision; reuse the merged entry's timestamp
		// so the re-add is indistinguishable from the merged entry by time.
		if err := db.Update(func(tx *Tx) error {
			return tx.put(bucket, setKey, member, Persistent, DataSetFlag, entry.Meta.Timestamp, DataStructureSet)
		}); err != nil {
			t.Fatalf("concurrent SAdd: %v", err)
		}
		setIdx, exist := db.Index.Set.exist(bucketID)
		if !exist {
			t.Fatal("set index missing after concurrent update")
		}
		record, ok := setIdx.M[string(setKey)][memberHash]
		if !ok || record == nil {
			t.Fatal("member missing after concurrent update")
		}
		freshFileID, freshDataPos = record.FileID, record.DataPos
	})

	setIdx, exist := db.Index.Set.exist(bucketID)
	if !exist {
		t.Fatal("set index missing after merge")
	}
	record, ok := setIdx.M[string(setKey)][memberHash]
	if !ok || record == nil {
		t.Fatal("member missing after merge")
	}
	if record.FileID != freshFileID || record.DataPos != freshDataPos {
		t.Fatalf("applyLookup moved the concurrently updated member: got (%d,%d), want (%d,%d)",
			record.FileID, record.DataPos, freshFileID, freshDataPos)
	}
	if IsMergeFile(record.FileID) {
		t.Fatalf("member points at merge file %d after concurrent update", record.FileID)
	}

	if err := db.View(func(tx *Tx) error {
		isMember, err := tx.SIsMember(bucket, setKey, member)
		if err != nil {
			return err
		}
		if !isMember {
			return fmt.Errorf("member missing after merge")
		}
		members, err := tx.SMembers(bucket, setKey)
		if err != nil {
			return err
		}
		if len(members) != 1 {
			return fmt.Errorf("SMembers returned %d members, want 1", len(members))
		}
		return nil
	}); err != nil {
		t.Fatalf("verify after merge: %v", err)
	}
}

// TestMergeV2ApplyLookupKeepsMovedRecord verifies that applyLookup only
// repoints index records that still reference the exact entry the merge
// copied. A record that moved to a newer entry (as a concurrent write during
// merge does) keeps its location even when the merged hint carries an equal
// timestamp. List items are covered here because no list operation repoints an
// existing item, but the guard still has to hold for them.
func TestMergeV2ApplyLookupKeepsMovedRecord(t *testing.T) {
	clk := ttl.NewRealClock()
	db := &DB{
		opt: DefaultOptions,
		bucketMgr: &BucketManager{
			BucketInfoMapper: map[core.BucketId]*core.Bucket{},
		},
	}
	db.Index = db.newIndex()
	db.ttlService = ttl.NewService(clk, ttl.DefaultConfig(), db.handleExpiredKeys)

	const (
		btreeBucket = core.BucketId(1)
		setBucket   = core.BucketId(2)
		listBucket  = core.BucketId(3)
		zsetBucket  = core.BucketId(4)
	)
	for _, b := range []struct {
		id   core.BucketId
		ds   core.DataStructure
		name string
	}{
		{btreeBucket, DataStructureBTree, "btree"},
		{setBucket, DataStructureSet, "set"},
		{listBucket, DataStructureList, "list"},
		{zsetBucket, DataStructureSortedSet, "zset"},
	} {
		db.bucketMgr.BucketInfoMapper[b.id] = &core.Bucket{Meta: &core.BucketMeta{}, Id: b.id, Ds: uint16(b.ds), Name: b.name}
	}

	const (
		staleFileID   = int64(10)
		staleDataPos  = uint64(100)
		newFileID     = int64(20)
		newDataPos    = uint64(2000)
		mergedFileID  = int64(500)
		mergedDataPos = uint64(5000)
		timestamp     = uint64(7)
	)

	movedRecord := func(key, value []byte) *core.Record {
		return &core.Record{Key: key, Value: value, FileID: newFileID, DataPos: newDataPos, Timestamp: timestamp, TTL: Persistent}
	}

	btRecord := movedRecord([]byte("kv-key"), []byte("v"))
	db.Index.BTree.GetWithDefault(btreeBucket).InsertRecord(btRecord.Key, btRecord)

	setRecord := movedRecord(nil, []byte("member"))
	if err := db.Index.Set.GetWithDefault(setBucket).SAdd("set-key", [][]byte{setRecord.Value}, []*core.Record{setRecord}); err != nil {
		t.Fatalf("SAdd: %v", err)
	}
	setHash, err := utils.GetFnv32(setRecord.Value)
	if err != nil {
		t.Fatalf("hash set member: %v", err)
	}

	listKey := []byte("list-key")
	listRecord := movedRecord(nil, nil)
	listIdx := db.Index.List.GetWithDefault(listBucket)
	listIdx.Items[string(listKey)] = data.NewBTree(0) // bucketId 0 for test
	listIdx.Items[string(listKey)].InsertRecord(utils.ConvertUint64ToBigEndianBytes(42), listRecord)

	zsetValue := []byte("sorted-member")
	zsetRecord := movedRecord(nil, zsetValue)
	if err := db.Index.SortedSet.GetWithDefault(zsetBucket).ZAdd("zset-key", SCORE(1.5), zsetValue, zsetRecord); err != nil {
		t.Fatalf("ZAdd: %v", err)
	}
	zsetHash, err := utils.GetFnv32(zsetValue)
	if err != nil {
		t.Fatalf("hash zset member: %v", err)
	}

	hint := func(bucket core.BucketId, ds core.DataStructure, key []byte, flag uint16) *HintEntry {
		return &HintEntry{
			BucketId:  uint64(bucket),
			Key:       key,
			Ds:        uint16(ds),
			Flag:      flag,
			FileID:    mergedFileID,
			DataPos:   mergedDataPos,
			Timestamp: timestamp,
		}
	}

	job := &mergeV2Job{db: db}
	job.applyLookup(&mergeLookupEntry{
		hint:        hint(btreeBucket, DataStructureBTree, btRecord.Key, DataSetFlag),
		origFileID:  staleFileID,
		origDataPos: staleDataPos,
	})
	job.applyLookup(&mergeLookupEntry{
		hint:         hint(setBucket, DataStructureSet, []byte("set-key"), DataSetFlag),
		origFileID:   staleFileID,
		origDataPos:  staleDataPos,
		valueHash:    setHash,
		hasValueHash: true,
	})
	job.applyLookup(&mergeLookupEntry{
		hint:        hint(listBucket, DataStructureList, utils.EncodeListKey(listKey, 42), DataRPushFlag),
		origFileID:  staleFileID,
		origDataPos: staleDataPos,
	})
	job.applyLookup(&mergeLookupEntry{
		hint:         hint(zsetBucket, DataStructureSortedSet, []byte("zset-key"+SeparatorForZSetKey+"1.5"), DataZAddFlag),
		origFileID:   staleFileID,
		origDataPos:  staleDataPos,
		valueHash:    zsetHash,
		hasValueHash: true,
	})

	for name, r := range map[string]*core.Record{
		"btree": btRecord,
		"set":   setRecord,
		"list":  listRecord,
		"zset":  zsetRecord,
	} {
		if r.FileID != newFileID || r.DataPos != newDataPos {
			t.Fatalf("%s record moved by applyLookup: got (%d,%d), want (%d,%d)",
				name, r.FileID, r.DataPos, newFileID, newDataPos)
		}
		if r.Timestamp != timestamp || r.TTL != Persistent {
			t.Fatalf("%s record metadata changed by applyLookup: %+v", name, r)
		}
	}
}

// readMergedEntries returns every entry stored in the merge data files of dir.
func readMergedEntries(t *testing.T, dir string) []*core.Entry {
	t.Helper()

	_, mergeIDs, err := enumerateDataFileIDs(dir)
	if err != nil {
		t.Fatalf("enumerate data files: %v", err)
	}

	var entries []*core.Entry
	for _, fid := range mergeIDs {
		path := getDataPath(fid, dir)
		fr, err := newFileRecovery(path, 4*KB)
		if err != nil {
			t.Fatalf("open merge data file %s: %v", path, err)
		}

		off := int64(0)
		for off < fr.size {
			entry, err := fr.readEntry(off)
			if err != nil || entry == nil {
				break
			}
			entries = append(entries, entry)
			off += entry.Size()
		}

		if err := fr.release(); err != nil {
			t.Fatalf("release merge data file %s: %v", path, err)
		}
	}
	return entries
}

// rotateToNewDataFile writes filler entries until the active data file rotates.
func rotateToNewDataFile(t *testing.T, db *DB, bucket string) {
	t.Helper()

	startID := db.MaxFileID
	filler := bytes.Repeat([]byte("x"), 100)
	for i := 0; i < 100000; i++ {
		key := []byte(fmt.Sprintf("filler-%d-%d", startID, i))
		if err := db.Update(func(tx *Tx) error {
			return tx.Put(bucket, key, filler, Persistent)
		}); err != nil {
			t.Fatalf("write filler: %v", err)
		}
		if db.MaxFileID != startID {
			return
		}
	}
	t.Fatal("active data file did not rotate")
}

// TestMergeV2SetRewritesOnlyLiveMember checks that a member added, removed and
// added again across several data files is rewritten once: only the entry the
// index points at is live, historical duplicates must be dropped.
func TestMergeV2SetRewritesOnlyLiveMember(t *testing.T) {
	for _, hint := range []bool{false, true} {
		t.Run(fmt.Sprintf("hint=%v", hint), func(t *testing.T) {
			opts := DefaultOptions
			opts.Dir = t.TempDir()
			opts.SegmentSize = 4 * KB
			opts.EnableMergeV2 = true
			opts.EnableHintFile = hint
			opts.SyncEnable = false

			db, err := Open(opts)
			if err != nil {
				t.Fatalf("open: %v", err)
			}

			if err := db.Update(func(tx *Tx) error {
				if err := tx.NewBucket(DataStructureSet, "set"); err != nil {
					return err
				}
				return tx.NewBucket(DataStructureBTree, "filler")
			}); err != nil {
				t.Fatalf("create buckets: %v", err)
			}

			key := []byte("member-key")
			member := []byte("member")

			if err := db.Update(func(tx *Tx) error { return tx.SAdd("set", key, member) }); err != nil {
				t.Fatalf("SAdd: %v", err)
			}
			rotateToNewDataFile(t, db, "filler")

			if err := db.Update(func(tx *Tx) error { return tx.SRem("set", key, member) }); err != nil {
				t.Fatalf("SRem: %v", err)
			}
			rotateToNewDataFile(t, db, "filler")

			if err := db.Update(func(tx *Tx) error { return tx.SAdd("set", key, member) }); err != nil {
				t.Fatalf("SAdd again: %v", err)
			}

			if err := db.Merge(); err != nil {
				t.Fatalf("merge: %v", err)
			}

			rewritten := 0
			for _, entry := range readMergedEntries(t, opts.Dir) {
				if entry.Meta.Ds != DataStructureSet || !bytes.Equal(entry.Key, key) || !bytes.Equal(entry.Value, member) {
					continue
				}
				rewritten++
			}
			if rewritten != 1 {
				t.Fatalf("rewrote %d set entries for the member, want 1", rewritten)
			}

			assertMember := func(db *DB) {
				t.Helper()
				if err := db.View(func(tx *Tx) error {
					ok, err := tx.SIsMember("set", key, member)
					if err != nil {
						return err
					}
					if !ok {
						return fmt.Errorf("member missing after merge")
					}
					card, err := tx.SCard("set", key)
					if err != nil {
						return err
					}
					if card != 1 {
						return fmt.Errorf("set has %d members, want 1", card)
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}

			assertMember(db)

			if err := db.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			db, err = Open(opts)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer func() { _ = db.Close() }()
			assertMember(db)
		})
	}
}

// TestMergeV2SortedSetRewritesOnlyLiveMember checks that repeated ZAdd calls
// with the same score and a ZAdd -> ZRem -> ZAdd cycle across several data
// files leave exactly one live entry per member in the merge output.
func TestMergeV2SortedSetRewritesOnlyLiveMember(t *testing.T) {
	for _, hint := range []bool{false, true} {
		t.Run(fmt.Sprintf("hint=%v", hint), func(t *testing.T) {
			opts := DefaultOptions
			opts.Dir = t.TempDir()
			opts.SegmentSize = 4 * KB
			opts.EnableMergeV2 = true
			opts.EnableHintFile = hint
			opts.SyncEnable = false

			db, err := Open(opts)
			if err != nil {
				t.Fatalf("open: %v", err)
			}

			if err := db.Update(func(tx *Tx) error {
				if err := tx.NewBucket(DataStructureSortedSet, "zset"); err != nil {
					return err
				}
				return tx.NewBucket(DataStructureBTree, "filler")
			}); err != nil {
				t.Fatalf("create buckets: %v", err)
			}

			member := []byte("member")
			repeatKey := []byte("zset-repeat")
			readdKey := []byte("zset-readd")

			// Three identical ZAdd calls of one member spread over three files.
			if err := db.Update(func(tx *Tx) error { return tx.ZAdd("zset", repeatKey, 1.5, member) }); err != nil {
				t.Fatalf("ZAdd: %v", err)
			}
			rotateToNewDataFile(t, db, "filler")
			if err := db.Update(func(tx *Tx) error { return tx.ZAdd("zset", repeatKey, 1.5, member) }); err != nil {
				t.Fatalf("ZAdd again: %v", err)
			}
			rotateToNewDataFile(t, db, "filler")
			if err := db.Update(func(tx *Tx) error { return tx.ZAdd("zset", repeatKey, 1.5, member) }); err != nil {
				t.Fatalf("ZAdd third time: %v", err)
			}

			// ZAdd -> ZRem -> ZAdd of another member.
			if err := db.Update(func(tx *Tx) error { return tx.ZAdd("zset", readdKey, 2.5, member) }); err != nil {
				t.Fatalf("ZAdd before ZRem: %v", err)
			}
			rotateToNewDataFile(t, db, "filler")
			if err := db.Update(func(tx *Tx) error { return tx.ZRem("zset", readdKey, member) }); err != nil {
				t.Fatalf("ZRem: %v", err)
			}
			rotateToNewDataFile(t, db, "filler")
			if err := db.Update(func(tx *Tx) error { return tx.ZAdd("zset", readdKey, 2.5, member) }); err != nil {
				t.Fatalf("ZAdd after ZRem: %v", err)
			}

			if err := db.Merge(); err != nil {
				t.Fatalf("merge: %v", err)
			}

			encodeKey := func(key []byte, score string) string {
				return string(key) + SeparatorForZSetKey + score
			}

			counts := map[string]int{}
			for _, entry := range readMergedEntries(t, opts.Dir) {
				if entry.Meta.Ds != DataStructureSortedSet || !bytes.Equal(entry.Value, member) {
					continue
				}
				counts[string(entry.Key)]++
			}
			if got := counts[encodeKey(repeatKey, "1.5")]; got != 1 {
				t.Fatalf("rewrote %d repeated ZAdd entries, want 1", got)
			}
			if got := counts[encodeKey(readdKey, "2.5")]; got != 1 {
				t.Fatalf("rewrote %d re-added entries, want 1", got)
			}

			assertMembers := func(db *DB) {
				t.Helper()
				if err := db.View(func(tx *Tx) error {
					for key, want := range map[string]float64{string(repeatKey): 1.5, string(readdKey): 2.5} {
						score, err := tx.ZScore("zset", []byte(key), member)
						if err != nil {
							return fmt.Errorf("ZScore %s: %w", key, err)
						}
						if score != want {
							return fmt.Errorf("ZScore %s = %v, want %v", key, score, want)
						}
						card, err := tx.ZCard("zset", []byte(key))
						if err != nil {
							return fmt.Errorf("ZCard %s: %w", key, err)
						}
						if card != 1 {
							return fmt.Errorf("ZCard %s = %d, want 1", key, card)
						}
					}
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			}

			assertMembers(db)

			if err := db.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			db, err = Open(opts)
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			defer func() { _ = db.Close() }()
			assertMembers(db)
		})
	}
}

// TestMergeV2IsPendingBtreeEntryReadOnly checks that checking a BTree entry
// keeps the index untouched: expired records are reported as not pending
// without being deleted from the BTree and without queueing expiration events.
func TestMergeV2IsPendingBtreeEntryReadOnly(t *testing.T) {
	clk := ttl.NewMockClock(1_000_000)

	expiredEvents := make(chan []*ttl.ExpirationEvent, 8)
	cfg := ttl.DefaultConfig()
	cfg.EnableTimingWheel = false
	cfg.BatchTimeout = 10 * time.Millisecond
	svc := ttl.NewService(clk, cfg, func(events []*ttl.ExpirationEvent) {
		expiredEvents <- events
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := svc.Start(ctx); err != nil {
		t.Fatalf("start ttl service: %v", err)
	}
	defer func() { _ = svc.Stop(time.Second) }()

	db := &DB{opt: DefaultOptions}
	db.Index = db.newIndex()
	db.ttlService = svc

	bucketID := core.BucketId(7)
	bt := db.Index.BTree.GetWithDefault(bucketID)

	expired := &core.Record{Key: []byte("expired"), FileID: 3, DataPos: 100, Timestamp: 999_000, TTL: 1}
	bt.InsertRecord(expired.Key, expired)

	expiredEntry := createTestEntry(bucketID, []byte("expired"), []byte("v"), DataSetFlag, Committed, 1, 999_000, 1, DataStructureBTree)
	if db.isPendingBtreeEntry(expiredEntry, 3, 100) {
		t.Fatal("expired entry must not be pending")
	}
	if _, ok := bt.FindForVerification(expired.Key); !ok {
		t.Fatal("isPendingBtreeEntry must not delete expired records from the BTree")
	}

	// Reading an expired record through the regular lookup path queues an
	// expiration event; the read-only check must not trigger that side effect.
	select {
	case events := <-expiredEvents:
		t.Fatalf("isPendingBtreeEntry queued %d expiration events", len(events))
	case <-time.After(100 * time.Millisecond):
	}

	live := &core.Record{Key: []byte("live"), FileID: 4, DataPos: 200, Timestamp: 1_000_000}
	bt.InsertRecord(live.Key, live)
	liveEntry := createTestEntry(bucketID, []byte("live"), []byte("v"), DataSetFlag, Committed, Persistent, 1_000_000, 2, DataStructureBTree)

	if !db.isPendingBtreeEntry(liveEntry, 4, 200) {
		t.Fatal("live entry at the indexed position must be pending")
	}
	if db.isPendingBtreeEntry(liveEntry, 4, 201) {
		t.Fatal("live entry at a different offset must not be pending")
	}
}

// TestMergeV2ExpiredBTreeEntriesSkippedWithConcurrentViews runs a merge over
// historical BTree entries whose live versions have expired, while read
// transactions iterate the same index. The merge must skip those records
// without mutating the BTree under the shared lock.
func TestMergeV2ExpiredBTreeEntriesSkippedWithConcurrentViews(t *testing.T) {
	opts := DefaultOptions
	opts.Dir = t.TempDir()
	opts.SegmentSize = 8 * KB
	opts.EnableMergeV2 = true
	opts.SyncEnable = false
	ttlConfig := ttl.DefaultConfig()
	ttlConfig.EnableTimingWheel = false
	opts.TTLConfig = ttlConfig

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer func() { _ = db.Close() }()

	if err := db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, "kv")
	}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}

	const n = 64
	for i := 0; i < n; i++ {
		key := []byte(fmt.Sprintf("ttl-key-%03d", i))
		if err := db.Update(func(tx *Tx) error {
			return tx.Put("kv", key, []byte("persistent"), Persistent)
		}); err != nil {
			t.Fatalf("put persistent: %v", err)
		}
	}
	rotateToNewDataFile(t, db, "kv")

	// Every key gets a short-TTL version whose index record expires below.
	for i := 0; i < n; i++ {
		key := []byte(fmt.Sprintf("ttl-key-%03d", i))
		if err := db.Update(func(tx *Tx) error {
			return tx.Put("kv", key, []byte("ttl"), 3600)
		}); err != nil {
			t.Fatalf("put ttl: %v", err)
		}
	}
	rotateToNewDataFile(t, db, "kv")

	if err := db.Update(func(tx *Tx) error {
		return tx.Put("kv", []byte("live"), []byte("live"), Persistent)
	}); err != nil {
		t.Fatalf("put live: %v", err)
	}

	// Expire the TTL versions without touching the persistent data entries.
	clk := ttl.NewMockClock(time.Now().UnixMilli())
	db.ttlService.SetClock(clk)
	clk.AdvanceTime(2 * time.Hour)

	stop := make(chan struct{})
	readerErr := make(chan error, 4)
	var readers sync.WaitGroup
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func() {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				if err := db.View(func(tx *Tx) error {
					_, err := tx.Get("kv", []byte("live"))
					return err
				}); err != nil {
					select {
					case readerErr <- err:
					default:
					}
					return
				}
			}
		}()
	}

	mergeErr := db.Merge()
	close(stop)
	readers.Wait()
	if mergeErr != nil {
		t.Fatalf("merge: %v", mergeErr)
	}
	select {
	case err := <-readerErr:
		t.Fatalf("concurrent view failed: %v", err)
	default:
	}

	bucket, err := db.bucketMgr.GetBucket(DataStructureBTree, "kv")
	if err != nil {
		t.Fatalf("get bucket: %v", err)
	}
	idx, exist := db.Index.BTree.exist(bucket.Id)
	if !exist {
		t.Fatal("kv bucket index missing")
	}

	// The expired records must still be in the BTree: merge must not delete
	// them while holding only the read lock.
	for i := 0; i < n; i++ {
		key := []byte(fmt.Sprintf("ttl-key-%03d", i))
		if _, ok := idx.FindForVerification(key); !ok {
			t.Fatalf("merge removed expired key %s from the BTree index", key)
		}
	}

	liveCount := 0
	for _, entry := range readMergedEntries(t, opts.Dir) {
		if entry.Meta.Ds != DataStructureBTree {
			continue
		}
		if bytes.Equal(entry.Value, []byte("ttl")) {
			t.Fatalf("expired entry for key %s was rewritten by the merge", entry.Key)
		}
		if bytes.Equal(entry.Value, []byte("live")) {
			liveCount++
		}
	}
	if liveCount != 1 {
		t.Fatalf("rewrote %d live entries, want 1", liveCount)
	}
}

// mergeV2CollectionReplayCase describes a cut-point snapshot regression: the
// concurrent operations are committed after prepare() rotated the active file
// and before rewrite() scans the pending files.
type mergeV2CollectionReplayCase struct {
	bucket     string
	ds         uint16
	setup      func(t *testing.T, db *DB)
	concurrent func(t *testing.T, db *DB)
	verify     func(t *testing.T, db *DB)
}

// runMergeV2Job executes a complete Merge V2 job on db. afterPrepare runs
// after prepare() rotated the active file and before rewrite() scans the
// pending files, so tests can deterministically commit "concurrent" writes to
// the new active file at the merge cut point.
func runMergeV2Job(t *testing.T, db *DB, afterPrepare func(t *testing.T, db *DB)) {
	t.Helper()

	job := &mergeV2Job{db: db}
	if err := job.prepare(); err != nil {
		t.Fatalf("prepare: %v", err)
	}
	defer job.finish()
	if err := job.enterWritingState(); err != nil {
		t.Fatalf("enterWritingState: %v", err)
	}

	if afterPrepare != nil {
		afterPrepare(t, db)
	}

	if err := job.rewrite(); err != nil {
		t.Fatalf("rewrite: %v", err)
	}
	if err := job.writeHints(); err != nil {
		t.Fatalf("writeHints: %v", err)
	}
	if err := job.finalizeOutputs(); err != nil {
		t.Fatalf("finalizeOutputs: %v", err)
	}
	if err := job.commit(); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if err := job.cleanupOldFiles(); err != nil {
		t.Fatalf("cleanupOldFiles: %v", err)
	}
}

// seedMergeV2Fillers writes filler entries through add until the DB has at
// least two data files, so a merge has something to do.
func seedMergeV2Fillers(t *testing.T, db *DB, batch int, add func(tx *Tx, key, value []byte) error) {
	t.Helper()

	filler := bytes.Repeat([]byte("f"), 512)
	seq := 0
	fillUntilMultipleFiles(t, db, func() {
		for i := 0; i < batch; i++ {
			key := []byte(fmt.Sprintf("merge-fill-%03d", seq))
			value := append(append([]byte{}, filler...), []byte(fmt.Sprintf("-%03d", seq))...)
			seq++
			if err := db.Update(func(tx *Tx) error { return add(tx, key, value) }); err != nil {
				t.Fatalf("seed filler %d: %v", seq, err)
			}
		}
	})
}

// testMergeV2CollectionReplay drives a merge up to the cut point, runs the
// concurrent collection operations against the new active file, completes the
// merge, and verifies the resulting state in memory and after a reopen. Both
// hint file modes are exercised because they replay the merge output through
// different recovery paths.
func testMergeV2CollectionReplay(t *testing.T, c *mergeV2CollectionReplayCase) {
	t.Helper()

	for _, enableHintFile := range []bool{false, true} {
		t.Run(fmt.Sprintf("hintfile=%t", enableHintFile), func(t *testing.T) {
			dir := t.TempDir()

			opts := DefaultOptions
			opts.Dir = dir
			opts.SegmentSize = 8 * 1024
			opts.EnableMergeV2 = true
			opts.EnableHintFile = enableHintFile
			opts.RWMode = FileIO

			db, err := Open(opts)
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			defer func() {
				if db != nil {
					_ = db.Close()
				}
			}()

			if err := db.Update(func(tx *Tx) error {
				return tx.NewBucket(c.ds, c.bucket)
			}); err != nil {
				t.Fatalf("create bucket: %v", err)
			}
			c.setup(t, db)

			// The operations below are committed to the active file created
			// by prepare(), i.e. after the merge cut point.
			runMergeV2Job(t, db, c.concurrent)

			c.verify(t, db)

			if err := db.Close(); err != nil {
				t.Fatalf("close db: %v", err)
			}
			db = nil

			db, err = Open(opts)
			if err != nil {
				t.Fatalf("reopen db: %v", err)
			}
			c.verify(t, db)
		})
	}
}

func TestMergeV2CollectionSnapshotListReplay(t *testing.T) {
	const bucket = "list-bucket"
	mainKey := []byte("list-target")
	poppedKey := []byte("list-popped-empty")
	singleKey := []byte("list-single")

	c := &mergeV2CollectionReplayCase{
		bucket: bucket,
		ds:     DataStructureList,
		setup: func(t *testing.T, db *DB) {
			t.Helper()
			if err := db.Update(func(tx *Tx) error {
				return tx.RPush(bucket, mainKey, []byte("a"), []byte("b"), []byte("c"), []byte("d"), []byte("e"), []byte("f"))
			}); err != nil {
				t.Fatalf("seed main list: %v", err)
			}
			if err := db.Update(func(tx *Tx) error {
				return tx.RPush(bucket, poppedKey, []byte("x"), []byte("y"))
			}); err != nil {
				t.Fatalf("seed emptied list: %v", err)
			}
			if err := db.Update(func(tx *Tx) error {
				return tx.RPush(bucket, singleKey, []byte("only"))
			}); err != nil {
				t.Fatalf("seed single-element list: %v", err)
			}
			if err := db.Update(func(tx *Tx) error {
				return tx.ExpireList(bucket, mainKey, 3600)
			}); err != nil {
				t.Fatalf("set list TTL: %v", err)
			}
			seedMergeV2Fillers(t, db, 16, func(tx *Tx, key, value []byte) error {
				return tx.RPush(bucket, key, value)
			})
		},
		concurrent: func(t *testing.T, db *DB) {
			t.Helper()
			ops := []struct {
				name string
				fn   func(tx *Tx) error
			}{
				{"LPop", func(tx *Tx) error { _, err := tx.LPop(bucket, mainKey); return err }},
				{"RPop", func(tx *Tx) error { _, err := tx.RPop(bucket, mainKey); return err }},
				{"LRem", func(tx *Tx) error { return tx.LRem(bucket, mainKey, 1, []byte("c")) }},
				{"LTrim", func(tx *Tx) error { return tx.LTrim(bucket, mainKey, 1, 2) }},
				{"LRemByIndex", func(tx *Tx) error { return tx.LRemByIndex(bucket, mainKey, 0) }},
				{"LPop first", func(tx *Tx) error { _, err := tx.LPop(bucket, poppedKey); return err }},
				{"LPop last", func(tx *Tx) error { _, err := tx.LPop(bucket, poppedKey); return err }},
				{"RPop last", func(tx *Tx) error { _, err := tx.RPop(bucket, singleKey); return err }},
			}
			for _, op := range ops {
				if err := db.Update(op.fn); err != nil {
					t.Fatalf("concurrent %s: %v", op.name, err)
				}
			}
		},
		verify: func(t *testing.T, db *DB) {
			t.Helper()
			if err := db.View(func(tx *Tx) error {
				items, err := tx.LRange(bucket, mainKey, 0, -1)
				if err != nil {
					return fmt.Errorf("LRange main list: %w", err)
				}
				if len(items) != 1 || !bytes.Equal(items[0], []byte("e")) {
					return fmt.Errorf("main list = %q, want [e]", items)
				}
				for _, key := range [][]byte{poppedKey, singleKey} {
					size, err := tx.LSize(bucket, key)
					if err != nil {
						return fmt.Errorf("LSize(%s): %w", key, err)
					}
					if size != 0 {
						return fmt.Errorf("LSize(%s) = %d, want 0", key, size)
					}
				}
				ttl, err := tx.GetListTTL(bucket, mainKey)
				if err != nil {
					return fmt.Errorf("GetListTTL: %w", err)
				}
				if ttl == 0 {
					return fmt.Errorf("main list TTL was lost by the merge")
				}
				return nil
			}); err != nil {
				t.Fatalf("verify: %v", err)
			}
		},
	}

	testMergeV2CollectionReplay(t, c)
}

func TestMergeV2CollectionSnapshotSortedSetReplay(t *testing.T) {
	const bucket = "zset-bucket"
	mainKey := []byte("zset-target")
	emptiedKey := []byte("zset-emptied")

	c := &mergeV2CollectionReplayCase{
		bucket: bucket,
		ds:     DataStructureSortedSet,
		setup: func(t *testing.T, db *DB) {
			t.Helper()
			if err := db.Update(func(tx *Tx) error {
				for i := 1; i <= 6; i++ {
					if err := tx.ZAdd(bucket, mainKey, float64(i), []byte(fmt.Sprintf("m%d", i))); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("seed main sorted set: %v", err)
			}
			if err := db.Update(func(tx *Tx) error {
				if err := tx.ZAdd(bucket, emptiedKey, 1, []byte("e1")); err != nil {
					return err
				}
				return tx.ZAdd(bucket, emptiedKey, 2, []byte("e2"))
			}); err != nil {
				t.Fatalf("seed emptied sorted set: %v", err)
			}
			seedMergeV2Fillers(t, db, 16, func(tx *Tx, key, value []byte) error {
				return tx.ZAdd(bucket, key, 1, value)
			})
		},
		concurrent: func(t *testing.T, db *DB) {
			t.Helper()
			ops := []struct {
				name string
				fn   func(tx *Tx) error
			}{
				{"ZPopMin", func(tx *Tx) error {
					_, err := tx.ZPopMin(bucket, mainKey)
					return err
				}},
				{"ZPopMax", func(tx *Tx) error {
					_, err := tx.ZPopMax(bucket, mainKey)
					return err
				}},
				{"ZAdd", func(tx *Tx) error {
					return tx.ZAdd(bucket, mainKey, 7, []byte("m7"))
				}},
				{"ZRemRangeByRank", func(tx *Tx) error {
					return tx.ZRemRangeByRank(bucket, mainKey, 1, 1)
				}},
				{"ZRemRangeByRank to empty", func(tx *Tx) error {
					return tx.ZRemRangeByRank(bucket, emptiedKey, 1, 2)
				}},
			}
			for _, op := range ops {
				if err := db.Update(op.fn); err != nil {
					t.Fatalf("concurrent %s: %v", op.name, err)
				}
			}
		},
		verify: func(t *testing.T, db *DB) {
			t.Helper()
			if err := db.View(func(tx *Tx) error {
				members, err := tx.ZMembers(bucket, mainKey)
				if err != nil {
					return fmt.Errorf("ZMembers main sorted set: %w", err)
				}
				got := make(map[string]float64, len(members))
				for member := range members {
					got[string(member.Value)] = member.Score
				}
				want := map[string]float64{"m3": 3, "m4": 4, "m5": 5, "m7": 7}
				if len(got) != len(want) {
					return fmt.Errorf("main sorted set = %v, want %v", got, want)
				}
				for value, score := range want {
					if gotScore, ok := got[value]; !ok || gotScore != score {
						return fmt.Errorf("main sorted set = %v, want %v", got, want)
					}
				}
				card, err := tx.ZCard(bucket, emptiedKey)
				if err != nil {
					return fmt.Errorf("ZCard emptied sorted set: %w", err)
				}
				if card != 0 {
					return fmt.Errorf("emptied sorted set card = %d, want 0", card)
				}
				return nil
			}); err != nil {
				t.Fatalf("verify: %v", err)
			}
		},
	}

	testMergeV2CollectionReplay(t, c)
}

func TestMergeV2CollectionSnapshotSetReplay(t *testing.T) {
	const bucket = "set-bucket"
	removedKey := []byte("set-removed")
	singleKey := []byte("set-single")

	c := &mergeV2CollectionReplayCase{
		bucket: bucket,
		ds:     DataStructureSet,
		setup: func(t *testing.T, db *DB) {
			t.Helper()
			if err := db.Update(func(tx *Tx) error {
				return tx.SAdd(bucket, removedKey, []byte("r1"), []byte("r2"), []byte("r3"))
			}); err != nil {
				t.Fatalf("seed removed set: %v", err)
			}
			if err := db.Update(func(tx *Tx) error {
				return tx.SAdd(bucket, singleKey, []byte("only"))
			}); err != nil {
				t.Fatalf("seed single-member set: %v", err)
			}
			seedMergeV2Fillers(t, db, 16, func(tx *Tx, key, value []byte) error {
				return tx.SAdd(bucket, key, value)
			})
		},
		concurrent: func(t *testing.T, db *DB) {
			t.Helper()
			ops := []struct {
				name string
				fn   func(tx *Tx) error
			}{
				{"SRem r1", func(tx *Tx) error { return tx.SRem(bucket, removedKey, []byte("r1")) }},
				{"SRem r2", func(tx *Tx) error { return tx.SRem(bucket, removedKey, []byte("r2")) }},
				{"SRem last r3", func(tx *Tx) error { return tx.SRem(bucket, removedKey, []byte("r3")) }},
				{"SRem single last", func(tx *Tx) error { return tx.SRem(bucket, singleKey, []byte("only")) }},
			}
			for _, op := range ops {
				if err := db.Update(op.fn); err != nil {
					t.Fatalf("concurrent %s: %v", op.name, err)
				}
			}
		},
		verify: func(t *testing.T, db *DB) {
			t.Helper()
			if err := db.View(func(tx *Tx) error {
				for _, key := range [][]byte{removedKey, singleKey} {
					hasKey, err := tx.SHasKey(bucket, key)
					if err != nil {
						return fmt.Errorf("SHasKey(%s): %w", key, err)
					}
					if !hasKey {
						return fmt.Errorf("set %s disappeared instead of being emptied", key)
					}
					card, err := tx.SCard(bucket, key)
					if err != nil {
						return fmt.Errorf("SCard(%s): %w", key, err)
					}
					if card != 0 {
						return fmt.Errorf("SCard(%s) = %d, want 0", key, card)
					}
					members, err := tx.SMembers(bucket, key)
					if err != nil {
						return fmt.Errorf("SMembers(%s): %w", key, err)
					}
					if len(members) != 0 {
						return fmt.Errorf("members(%s) = %q, want none", key, members)
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("verify: %v", err)
			}
		},
	}

	testMergeV2CollectionReplay(t, c)
}

// TestMergeV2BuildSetIdxIgnoresMissingSet covers replaying a SRem whose set no
// longer exists (e.g. its members were removed by an earlier pass): it must be
// treated as a no-op instead of failing Open().
func TestMergeV2BuildSetIdxIgnoresMissingSet(t *testing.T) {
	opts := DefaultOptions
	opts.Dir = t.TempDir()

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		_ = db.Close()
	}()

	const bucket = "set-bucket"
	if err := db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureSet, bucket)
	}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}

	b, err := db.bucketMgr.GetBucket(DataStructureSet, bucket)
	if err != nil {
		t.Fatalf("get bucket: %v", err)
	}

	entry := core.NewEntry().
		WithKey([]byte("missing-set")).
		WithValue([]byte("member")).
		WithMeta(core.NewMetaData().
			WithBucketId(b.Id).
			WithDs(DataStructureSet).
			WithFlag(DataDeleteFlag))
	record := core.NewRecord().WithKey(entry.Key).WithValue(entry.Value)

	if err := db.buildSetIdx(record, entry); err != nil {
		t.Fatalf("buildSetIdx on absent set: %v", err)
	}
}

// TestMergeV2ListTTLReplayAfterExpiry covers TTL'd list recovery through a
// merge: records written while the TTL was valid must be replayed even if it
// has expired since (Open() must not fail), a push after the TTL deadline
// re-creates the list, and the expired list itself must be gone.
func TestMergeV2ListTTLReplayAfterExpiry(t *testing.T) {
	const bucket = "list-bucket"
	expiredKey := []byte("expired-list")
	recreatedKey := []byte("recreated-list")

	cases := []struct {
		name    string
		hint    bool
		idxMode EntryIdxMode
	}{
		{name: "no-hint", hint: false, idxMode: HintKeyValAndRAMIdxMode},
		{name: "hint-value-mode", hint: true, idxMode: HintKeyValAndRAMIdxMode},
		{name: "hint-key-only-mode", hint: true, idxMode: HintKeyAndRAMIdxMode},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			opts := DefaultOptions
			opts.Dir = t.TempDir()
			opts.SegmentSize = 8 * 1024
			opts.EnableMergeV2 = true
			opts.EnableHintFile = tc.hint
			opts.EntryIdxMode = tc.idxMode
			opts.RWMode = FileIO
			opts.SyncEnable = false

			mc := ttl.NewMockClock(((time.Now().UnixMilli() / 1000) * 1000) + 960)
			db, err := Open(opts)
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			db.ttlService.SetClock(mc)
			defer func() {
				if db != nil {
					_ = db.Close()
				}
			}()

			if err := db.Update(func(tx *Tx) error {
				return tx.NewBucket(DataStructureList, bucket)
			}); err != nil {
				t.Fatalf("create bucket: %v", err)
			}

			// A list that expires, with pushes written after its TTL record.
			if err := db.Update(func(tx *Tx) error {
				return tx.RPush(bucket, expiredKey, []byte("a"), []byte("b"))
			}); err != nil {
				t.Fatalf("seed expired list: %v", err)
			}
			if err := db.Update(func(tx *Tx) error {
				return tx.ExpireList(bucket, expiredKey, 1)
			}); err != nil {
				t.Fatalf("expire list: %v", err)
			}
			if err := db.Update(func(tx *Tx) error {
				return tx.RPush(bucket, expiredKey, []byte("c"))
			}); err != nil {
				t.Fatalf("push after TTL record: %v", err)
			}

			// A second list that expires, is cleaned up and re-created.
			if err := db.Update(func(tx *Tx) error {
				return tx.RPush(bucket, recreatedKey, []byte("old"))
			}); err != nil {
				t.Fatalf("seed recreated list: %v", err)
			}
			if err := db.Update(func(tx *Tx) error {
				return tx.ExpireList(bucket, recreatedKey, 1)
			}); err != nil {
				t.Fatalf("expire recreated list: %v", err)
			}

			seedMergeV2Fillers(t, db, 16, func(tx *Tx, key, value []byte) error {
				return tx.RPush(bucket, key, value)
			})

			runMergeV2Job(t, db, nil)

			// Advance past the Unix second boundary (at ...960ms + 50ms): both lists
			// must still be alive under millisecond precision.
			mc.AdvanceTime(50 * time.Millisecond)
			if err := db.View(func(tx *Tx) error {
				if size, err := tx.LSize(bucket, expiredKey); err != nil || size != 3 {
					return fmt.Errorf("expired list size = %d, err = %v; want 3", size, err)
				}
				if size, err := tx.LSize(bucket, recreatedKey); err != nil || size != 1 {
					return fmt.Errorf("recreated list size = %d, err = %v; want 1", size, err)
				}
				return nil
			}); err != nil {
				t.Fatalf("verify before expiry: %v", err)
			}

			// Let both TTLs lapse, then re-create the second list. The
			// re-creation push lands in the active file.
			mc.AdvanceTime(1050 * time.Millisecond)
			if err := db.Update(func(tx *Tx) error {
				_, _ = tx.LSize(bucket, recreatedKey) // clears the expired TTL so RPush starts fresh
				return tx.RPush(bucket, recreatedKey, []byte("new"))
			}); err != nil {
				t.Fatalf("re-create list: %v", err)
			}

			if err := db.Close(); err != nil {
				t.Fatalf("close db: %v", err)
			}
			db = nil

			db, err = Open(opts)
			if err != nil {
				t.Fatalf("reopen db: %v", err)
			}
			db.ttlService.SetClock(mc)

			if err := db.View(func(tx *Tx) error {
				if _, err := tx.LSize(bucket, expiredKey); !errors.Is(err, ErrListNotFound) {
					return fmt.Errorf("expired list: LSize err = %v, want ErrListNotFound", err)
				}
				items, err := tx.LRange(bucket, recreatedKey, 0, -1)
				if err != nil {
					return fmt.Errorf("recreated list LRange: %w", err)
				}
				if len(items) != 1 || !bytes.Equal(items[0], []byte("new")) {
					return fmt.Errorf("recreated list = %q, want [new]", items)
				}
				return nil
			}); err != nil {
				t.Fatalf("verify after reopen: %v", err)
			}
		})
	}
}

// TestListTTLRefreshAcrossReopen pushes to a list, refreshes its TTL and
// reopens after the first TTL deadline has passed but before the refreshed one
// has. Every push written while a TTL was valid must survive the replay. This
// runs without a merge: a merge drops the stale TTL record, but a plain WAL
// replay still sees it.
func TestListTTLRefreshAcrossReopen(t *testing.T) {
	const bucket = "list-bucket"
	key := []byte("refreshed-list")

	opts := DefaultOptions
	opts.Dir = t.TempDir()
	opts.SyncEnable = false

	mc := ttl.NewMockClock(((time.Now().UnixMilli() / 1000) * 1000) + 960)
	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	db.ttlService.SetClock(mc)
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	if err := db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureList, bucket)
	}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	if err := db.Update(func(tx *Tx) error {
		return tx.RPush(bucket, key, []byte("a"), []byte("b"))
	}); err != nil {
		t.Fatalf("seed list: %v", err)
	}
	if err := db.Update(func(tx *Tx) error {
		return tx.ExpireList(bucket, key, 1)
	}); err != nil {
		t.Fatalf("set first TTL: %v", err)
	}
	if err := db.Update(func(tx *Tx) error {
		return tx.RPush(bucket, key, []byte("c"))
	}); err != nil {
		t.Fatalf("push under first TTL: %v", err)
	}
	if err := db.Update(func(tx *Tx) error {
		return tx.ExpireList(bucket, key, 3600)
	}); err != nil {
		t.Fatalf("refresh TTL: %v", err)
	}

	// Reopen after the first deadline but inside the refreshed one.
	mc.AdvanceTime(1500 * time.Millisecond)
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	db = nil

	db, err = Open(opts)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	db.ttlService.SetClock(mc)

	if err := db.View(func(tx *Tx) error {
		items, err := tx.LRange(bucket, key, 0, -1)
		if err != nil {
			return fmt.Errorf("LRange: %w", err)
		}
		want := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
		if len(items) != len(want) {
			return fmt.Errorf("items = %q, want %q", items, want)
		}
		for i := range want {
			if !bytes.Equal(items[i], want[i]) {
				return fmt.Errorf("items = %q, want %q", items, want)
			}
		}
		ttl, err := tx.GetListTTL(bucket, key)
		if err != nil {
			return fmt.Errorf("GetListTTL: %w", err)
		}
		if ttl == 0 {
			return fmt.Errorf("refreshed TTL was lost")
		}
		return nil
	}); err != nil {
		t.Fatalf("verify after reopen: %v", err)
	}
}

func TestParseMergeSeqBoundaries(t *testing.T) {
	cases := []struct {
		name    string
		wantSeq int
		wantOK  bool
	}{
		{"merge_0", 0, true},
		{"merge_0.dat", 0, true},
		{"merge_0.hint", 0, true},
		{"merge_42.hint", 42, true},
		{"merge_42.dat", 42, true},
		{"merge_-1", 0, false},
		{"merge_-1.dat", 0, false},
		{"merge_-1.hint", 0, false},
		{"merge_.dat", 0, false},
		{"merge_.hint", 0, false},
		{"merge_", 0, false},
		{"merge_abc.dat", 0, false},
		{"merge_1abc.dat", 0, false},
		{"merge_manifest.json", 0, false},
		{"merge_manifest.json.tmp", 0, false},
		{"0.dat", 0, false},
		// Only a known suffix may follow the sequence: truncating at any dot
		// would turn stray files into duplicates of an existing merge file.
		{"merge_0.bak", 0, false},
		{"merge_0.bak.dat", 0, false},
		{"merge_0.tmp.hint", 0, false},
		{"merge_0.dat.bak", 0, false},
		{"merge_0.dat.dat", 0, false},
		{"merge_0.hint.dat", 0, false},
	}

	for _, tc := range cases {
		seq, ok := parseMergeSeq(tc.name)
		if ok != tc.wantOK {
			t.Errorf("parseMergeSeq(%q) ok = %v, want %v", tc.name, ok, tc.wantOK)
			continue
		}
		if ok && seq != tc.wantSeq {
			t.Errorf("parseMergeSeq(%q) seq = %d, want %d", tc.name, seq, tc.wantSeq)
		}
	}
}

func TestEnumerateDataFileIDsRejectsNegativeIDs(t *testing.T) {
	dir := t.TempDir()

	createFile := func(name string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
	}

	createFile("0.dat")
	createFile("1.dat")
	createFile("-1.dat")
	createFile("-999.dat")
	createFile("merge_-1.dat")
	createFile("merge_0.dat")
	// Stray files that share the prefix of a real merge file must not be
	// enumerated as a second copy of sequence 0.
	createFile("merge_0.bak.dat")
	createFile("merge_0.tmp.hint")
	createFile("merge_0.dat.dat")

	userIDs, mergeIDs, err := enumerateDataFileIDs(dir)
	if err != nil {
		t.Fatalf("enumerateDataFileIDs failed: %v", err)
	}

	if len(userIDs) != 2 || userIDs[0] != 0 || userIDs[1] != 1 {
		t.Fatalf("userIDs = %v, want [0 1]", userIDs)
	}
	if len(mergeIDs) != 1 || mergeIDs[0] != GetMergeFileID(0) {
		t.Fatalf("mergeIDs = %v, want [%d]", mergeIDs, GetMergeFileID(0))
	}

	// A negative sequence must never wrap around into a positive file ID.
	for _, fid := range append(append([]int64(nil), userIDs...), mergeIDs...) {
		if fid == math.MaxInt64 {
			t.Fatalf("enumerated wrapped file ID %d from a negative merge sequence", fid)
		}
		if fid < 0 && !IsMergeFile(fid) {
			t.Fatalf("negative file ID %d is not a merge file ID", fid)
		}
	}
}

func TestPurgeMergeFilesRemovesOrphanHintsAndManifestTmp(t *testing.T) {
	dir := t.TempDir()

	createFile := func(name string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
			t.Fatalf("create %s: %v", name, err)
		}
	}

	createFile("0.dat")
	createFile("0.hint")
	createFile("merge_0.dat")
	createFile("merge_0.hint")
	createFile("merge_1.hint") // orphan: its data file is already gone
	createFile("merge_2.dat")
	createFile("merge_2.hint")
	// Stray files that merely share a merge file prefix are not merge files.
	createFile("merge_0.bak.dat")
	createFile("merge_0.tmp.hint")
	createFile("merge_2.bak.dat")
	createFile("merge_2.tmp.hint")
	createFile(mergeManifestFileName)
	createFile(mergeManifestFileName + mergeManifestTempFileSuffix)

	keep := map[int64]struct{}{GetMergeFileID(0): {}}
	if err := purgeMergeFiles(dir, keep); err != nil {
		t.Fatalf("purgeMergeFiles: %v", err)
	}

	for _, name := range []string{
		"0.dat", "0.hint", "merge_0.dat", "merge_0.hint", mergeManifestFileName,
		"merge_0.bak.dat", "merge_0.tmp.hint", "merge_2.bak.dat", "merge_2.tmp.hint",
	} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Errorf("%s should be preserved: %v", name, err)
		}
	}
	for _, name := range []string{"merge_1.hint", "merge_2.dat", "merge_2.hint", mergeManifestFileName + mergeManifestTempFileSuffix} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Errorf("%s should be purged, stat err = %v", name, err)
		}
	}
}

const leftoverBucket = "leftover-kv"

func openLeftoverMergeDB(t *testing.T) (*DB, Options) {
	t.Helper()

	opts := DefaultOptions
	opts.Dir = t.TempDir()
	opts.SegmentSize = 32 * KB
	opts.EnableMergeV2 = true
	opts.EnableHintFile = true

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() {
		if !db.IsClose() {
			_ = db.Close()
		}
	})
	return db, opts
}

func leftoverValue(tag string) []byte {
	return bytes.Repeat([]byte(tag), 128)
}

func leftoverPut(t *testing.T, db *DB, key string, value []byte) {
	t.Helper()
	if err := db.Update(func(tx *Tx) error {
		return tx.Put(leftoverBucket, []byte(key), value, Persistent)
	}); err != nil {
		t.Fatalf("put %s: %v", key, err)
	}
}

func leftoverDelete(t *testing.T, db *DB, key string) {
	t.Helper()
	if err := db.Update(func(tx *Tx) error {
		return tx.Delete(leftoverBucket, []byte(key))
	}); err != nil {
		t.Fatalf("delete %s: %v", key, err)
	}
}

func leftoverCreateBucket(t *testing.T, db *DB) {
	t.Helper()
	if err := db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, leftoverBucket)
	}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
}

// seedLeftoverData spreads keys over several data files and then overwrites and
// deletes part of them, so the old files hold stale values that would win a
// replay ordered after the merge files.
func seedLeftoverData(t *testing.T, db *DB) (map[string][]byte, []string) {
	t.Helper()
	leftoverCreateBucket(t, db)

	expected := make(map[string][]byte)
	var deleted []string

	for i := 0; i < 300; i++ {
		key := fmt.Sprintf("key-%04d", i)
		leftoverPut(t, db, key, leftoverValue("old"))
		expected[key] = leftoverValue("old")
	}
	for i := 0; i < 100; i++ {
		key := fmt.Sprintf("key-%04d", i)
		leftoverPut(t, db, key, leftoverValue("new"))
		expected[key] = leftoverValue("new")
	}
	for i := 100; i < 200; i++ {
		key := fmt.Sprintf("key-%04d", i)
		leftoverDelete(t, db, key)
		delete(expected, key)
		deleted = append(deleted, key)
	}

	return expected, deleted
}

// crashMergeAfterCommit stops the first merge right after its manifest was
// marked committed, so the old files and the manifest stay on disk while the
// database keeps running.
func crashMergeAfterCommit(t *testing.T, db *DB) {
	t.Helper()

	errCleanup := errors.New("simulated cleanup failure")
	mergeV2TestHookCommitted = func() error { return errCleanup }
	defer func() { mergeV2TestHookCommitted = nil }()

	if err := db.Merge(); !errors.Is(err, errCleanup) {
		t.Fatalf("first merge: expected simulated cleanup failure, got %v", err)
	}
}

// simulatePartialCleanup deletes part of the old files the committed manifest
// still refers to, as cleanupOldFiles does before failing midway, and returns
// the data file paths it leaves behind.
func simulatePartialCleanup(t *testing.T, db *DB) []string {
	t.Helper()
	dir := db.opt.Dir

	manifest, err := loadMergeManifest(dir)
	if err != nil {
		t.Fatalf("load leftover manifest: %v", err)
	}
	if manifest == nil {
		t.Fatal("a committed manifest should be left on disk")
	}
	if manifest.Status != manifestStatusCommitted {
		t.Fatalf("manifest status = %q, want %q", manifest.Status, manifestStatusCommitted)
	}

	var oldIDs []int64
	for _, fid := range manifest.PendingOldFileIDs {
		if IsMergeFile(fid) {
			continue
		}
		oldIDs = append(oldIDs, fid)
	}
	if len(oldIDs) < 2 {
		t.Fatalf("expected several old file IDs, got %v", oldIDs)
	}

	// An interrupted cleanup can leave any subset of the old files behind. The
	// oldest ones are kept on purpose: they carry the stale values and the puts
	// of the keys that were deleted later, so replaying them after the merge
	// files would visibly regress the data.
	half := len(oldIDs) / 2
	for _, fid := range oldIDs[half:] {
		for _, path := range []string{getDataPath(fid, dir), getHintPath(fid, dir)} {
			// Close cached descriptors first, as cleanupOldFiles does, because
			// Windows refuses to unlink a file that is still open.
			db.closeCachedFd(path)
			if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
				t.Fatalf("remove %s: %v", path, err)
			}
		}
	}

	var leftover []string
	for _, fid := range oldIDs[:half] {
		path := getDataPath(fid, dir)
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("leftover %s should still exist: %v", path, err)
		}
		leftover = append(leftover, path)
	}
	return leftover
}

func assertPathsRemoved(t *testing.T, paths []string) {
	t.Helper()
	for _, path := range paths {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Errorf("%s should have been removed, stat err = %v", path, err)
		}
	}
}

func assertNoMergeManifest(t *testing.T, dir string) {
	t.Helper()
	manifest, err := loadMergeManifest(dir)
	if err != nil {
		t.Fatalf("load manifest: %v", err)
	}
	if manifest != nil {
		t.Errorf("manifest should be gone, got %+v", manifest)
	}
	if _, err := os.Stat(filepath.Join(dir, mergeManifestFileName+mergeManifestTempFileSuffix)); !os.IsNotExist(err) {
		t.Errorf("manifest temp file should be gone, stat err = %v", err)
	}
}

func verifyLeftoverState(t *testing.T, db *DB, expected map[string][]byte, deleted []string) {
	t.Helper()

	if err := db.View(func(tx *Tx) error {
		for key, want := range expected {
			got, err := tx.Get(leftoverBucket, []byte(key))
			if err != nil {
				t.Errorf("get %s: %v", key, err)
				continue
			}
			if !bytes.Equal(got, want) {
				t.Errorf("key %s regressed: got %d bytes starting with %q, want %q", key, len(got), firstBytes(got), firstBytes(want))
			}
		}
		for _, key := range deleted {
			if _, err := tx.Get(leftoverBucket, []byte(key)); !errors.Is(err, ErrKeyNotFound) {
				t.Errorf("deleted key %s came back, err = %v", key, err)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("view: %v", err)
	}
}

func firstBytes(b []byte) string {
	if len(b) > 8 {
		return string(b[:8])
	}
	return string(b)
}

// writePostMergeData adds writes on top of a database that already ran a merge,
// so the newest values live in the newest files.
func writePostMergeData(t *testing.T, db *DB, expected map[string][]byte) {
	t.Helper()

	for i := 200; i < 250; i++ {
		key := fmt.Sprintf("key-%04d", i)
		leftoverPut(t, db, key, leftoverValue("post"))
		expected[key] = leftoverValue("post")
	}
	for i := 300; i < 400; i++ {
		key := fmt.Sprintf("key-%04d", i)
		leftoverPut(t, db, key, leftoverValue("post"))
		expected[key] = leftoverValue("post")
	}
}

func closeAndReopenLeftoverDB(t *testing.T, db *DB, opts Options) *DB {
	t.Helper()

	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}

	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	return reopened
}

// TestMergeV2LeftoverCommittedManifest covers a merge that was interrupted
// after its manifest was marked committed, while the database kept running.
// The next merge must recover that leftover state before it enumerates files
// or overwrites the manifest, otherwise an aborted merge leaves stale positive
// FileIDs next to the newer merge files and a restart replays them last.
func TestMergeV2LeftoverCommittedManifest(t *testing.T) {
	t.Run("SecondMergeSucceeds", func(t *testing.T) {
		db, opts := openLeftoverMergeDB(t)
		expected, deleted := seedLeftoverData(t, db)

		crashMergeAfterCommit(t, db)
		leftover := simulatePartialCleanup(t, db)

		writePostMergeData(t, db, expected)

		mergeV2TestHookEnteredWriting = func() error {
			// The leftovers must be gone before this merge enumerates files,
			// not merely cleaned up at the end of a successful merge.
			for _, path := range leftover {
				if _, err := os.Stat(path); err == nil {
					t.Errorf("leftover %s must be removed before the manifest is overwritten", path)
				}
			}
			return nil
		}
		defer func() { mergeV2TestHookEnteredWriting = nil }()

		err := db.Merge()
		if err != nil {
			t.Fatalf("second merge: %v", err)
		}

		assertPathsRemoved(t, leftover)
		assertNoMergeManifest(t, opts.Dir)

		db = closeAndReopenLeftoverDB(t, db, opts)
		defer func() { _ = db.Close() }()

		verifyLeftoverState(t, db, expected, deleted)
	})

	t.Run("SecondMergeAbortsAfterWritingState", func(t *testing.T) {
		db, opts := openLeftoverMergeDB(t)
		expected, deleted := seedLeftoverData(t, db)

		crashMergeAfterCommit(t, db)
		leftover := simulatePartialCleanup(t, db)

		writePostMergeData(t, db, expected)

		errAbort := errors.New("simulated abort after the writing state")
		mergeV2TestHookEnteredWriting = func() error {
			// prepare() must already have cleaned up the leftovers, before the
			// manifest of this merge replaced the committed one.
			for _, path := range leftover {
				if _, err := os.Stat(path); err == nil {
					t.Errorf("leftover %s must be removed before the manifest is overwritten", path)
				}
			}
			return errAbort
		}
		defer func() { mergeV2TestHookEnteredWriting = nil }()

		err := db.Merge()
		if !errors.Is(err, errAbort) {
			t.Fatalf("second merge: expected the simulated abort, got %v", err)
		}

		assertPathsRemoved(t, leftover)
		assertNoMergeManifest(t, opts.Dir)

		db = closeAndReopenLeftoverDB(t, db, opts)
		defer func() { _ = db.Close() }()

		verifyLeftoverState(t, db, expected, deleted)
	})

	t.Run("LeftoverRecoveryLeavesFewerThanTwoFiles", func(t *testing.T) {
		db, opts := openLeftoverMergeDB(t)
		leftoverCreateBucket(t, db)

		var deleted []string
		for i := 0; i < 300; i++ {
			key := fmt.Sprintf("key-%04d", i)
			leftoverPut(t, db, key, leftoverValue("old"))
			deleted = append(deleted, key)
		}
		// Every key is deleted again, so the merge writes no output file at all
		// and only the old files are left behind.
		for _, key := range deleted {
			leftoverDelete(t, db, key)
		}

		crashMergeAfterCommit(t, db)
		leftover := simulatePartialCleanup(t, db)

		if err := db.Merge(); !errors.Is(err, ErrDontNeedMerge) {
			t.Fatalf("second merge: expected ErrDontNeedMerge, got %v", err)
		}

		assertPathsRemoved(t, leftover)
		assertNoMergeManifest(t, opts.Dir)

		db = closeAndReopenLeftoverDB(t, db, opts)
		defer func() { _ = db.Close() }()

		verifyLeftoverState(t, db, map[string][]byte{}, deleted)
	})

	t.Run("PrepareFailsWhenLeftoverRecoveryFails", func(t *testing.T) {
		db, opts := openLeftoverMergeDB(t)
		expected, deleted := seedLeftoverData(t, db)

		if _, err := writeMergeManifest(opts.Dir, &mergeManifest{Status: "unknown"}); err != nil {
			t.Fatalf("write invalid manifest: %v", err)
		}

		if err := db.Merge(); err == nil {
			t.Fatal("expected prepare() to fail when leftover manifest recovery fails")
		}

		// db.mu must be released on failure so live reads keep working, and the
		// manifest must not have been overwritten.
		verifyLeftoverState(t, db, expected, deleted)
		manifest, err := loadMergeManifest(opts.Dir)
		if err != nil {
			t.Fatalf("load manifest: %v", err)
		}
		if manifest == nil || manifest.Status != "unknown" {
			t.Fatalf("manifest should remain untouched on recovery error, got %+v", manifest)
		}
	})
}

func TestMergeV2MMapHintKeyOnlyReadAndRetry(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("MMap RWMode tests are skipped on Windows")
	}

	const bucket = "mmap-bucket"
	newOpts := func(dir string) Options {
		opts := DefaultOptions
		opts.Dir = dir
		opts.SegmentSize = 8 * 1024
		opts.RWMode = MMap
		opts.EntryIdxMode = HintKeyAndRAMIdxMode
		opts.HintKeyAndRAMIdxCacheSize = 0
		opts.EnableMergeV2 = true
		opts.EnableHintFile = true
		opts.SyncEnable = true
		return opts
	}

	seedData := func(t *testing.T, db *DB) (live map[string][]byte, deleted []string) {
		t.Helper()
		if err := db.Update(func(tx *Tx) error {
			return tx.NewBucket(DataStructureBTree, bucket)
		}); err != nil {
			t.Fatalf("create bucket: %v", err)
		}

		live = make(map[string][]byte)
		valPad := strings.Repeat("v", 256)
		// Write enough keys across multiple segments with overwrites and deletes.
		for i := 0; i < 80; i++ {
			k := fmt.Sprintf("key-%03d", i)
			v1 := []byte(fmt.Sprintf("val1-%03d-%s", i, valPad))
			if err := db.Update(func(tx *Tx) error {
				return tx.Put(bucket, []byte(k), v1, Persistent)
			}); err != nil {
				t.Fatalf("put v1 %s: %v", k, err)
			}
			live[k] = v1
		}
		for i := 0; i < 30; i++ {
			k := fmt.Sprintf("key-%03d", i)
			v2 := []byte(fmt.Sprintf("val2-%03d-%s", i, valPad))
			if err := db.Update(func(tx *Tx) error {
				return tx.Put(bucket, []byte(k), v2, Persistent)
			}); err != nil {
				t.Fatalf("put v2 %s: %v", k, err)
			}
			live[k] = v2
		}
		for i := 30; i < 50; i++ {
			k := fmt.Sprintf("key-%03d", i)
			if err := db.Update(func(tx *Tx) error {
				return tx.Delete(bucket, []byte(k))
			}); err != nil {
				t.Fatalf("delete %s: %v", k, err)
			}
			delete(live, k)
			deleted = append(deleted, k)
		}
		return live, deleted
	}

	verifyData := func(t *testing.T, db *DB, live map[string][]byte, deleted []string) {
		t.Helper()
		if err := db.View(func(tx *Tx) error {
			for k, want := range live {
				got, err := tx.Get(bucket, []byte(k))
				if err != nil {
					return fmt.Errorf("get %s: %w", k, err)
				}
				if !bytes.Equal(got, want) {
					return fmt.Errorf("get %s mismatch", k)
				}
			}
			for _, k := range deleted {
				if _, err := tx.Get(bucket, []byte(k)); !errors.Is(err, ErrKeyNotFound) {
					return fmt.Errorf("deleted key %s: err = %v, want ErrKeyNotFound", k, err)
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("verify data: %v", err)
		}
	}

	t.Run("merge_and_immediate_read", func(t *testing.T) {
		opts := newOpts(t.TempDir())
		db, err := Open(opts)
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() {
			if db != nil {
				_ = db.Close()
			}
		}()

		live, deleted := seedData(t, db)
		if err := db.Merge(); err != nil {
			t.Fatalf("merge: %v", err)
		}

		for _, name := range []string{"merge_0.dat", "merge_0.hint"} {
			if _, err := os.Stat(filepath.Join(opts.Dir, name)); err != nil {
				t.Fatalf("expected %s after merge: %v", name, err)
			}
		}

		// Immediate read hits merge_0.dat with HintKeyAndRAMIdxCacheSize=0; must not EBADF.
		verifyData(t, db, live, deleted)

		if err := db.Close(); err != nil {
			t.Fatalf("close db: %v", err)
		}
		db = nil

		db, err = Open(opts)
		if err != nil {
			t.Fatalf("reopen db: %v", err)
		}
		verifyData(t, db, live, deleted)
	})

	t.Run("abort_and_retry_reuse_merge_path", func(t *testing.T) {
		opts := newOpts(t.TempDir())
		db, err := Open(opts)
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() {
			if db != nil {
				_ = db.Close()
			}
		}()

		live, deleted := seedData(t, db)

		origSyncDir := mergeSyncDir
		t.Cleanup(func() {
			mergeSyncDir = origSyncDir
		})

		failedOnce := false
		merge0Path := filepath.Join(opts.Dir, "merge_0.dat")
		mergeSyncDir = func(dir string) error {
			// Inject failure in finalizeOutputs after out.finalize() closed merge_0.dat.
			if !failedOnce {
				if _, statErr := os.Stat(merge0Path); statErr == nil {
					failedOnce = true
					return errors.New("injected finalize dir sync error")
				}
			}
			return origSyncDir(dir)
		}

		err = db.Merge()
		if err == nil || !strings.Contains(err.Error(), "injected finalize dir sync error") {
			t.Fatalf("expected injected finalize error, got %v", err)
		}
		if !failedOnce {
			t.Fatal("expected failure injection to trigger after merge_0.dat creation")
		}
		if _, statErr := os.Stat(merge0Path); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("aborted merge_0.dat should be removed, stat err = %v", statErr)
		}

		mergeSyncDir = origSyncDir
		if err := db.Merge(); err != nil {
			t.Fatalf("retry merge: %v", err)
		}
		if _, statErr := os.Stat(merge0Path); statErr != nil {
			t.Fatalf("expected retried merge_0.dat: %v", statErr)
		}

		// Immediate read after retrying on the reused merge_0.dat path must not EBADF.
		verifyData(t, db, live, deleted)

		if err := db.Close(); err != nil {
			t.Fatalf("close db: %v", err)
		}
		db = nil

		db, err = Open(opts)
		if err != nil {
			t.Fatalf("reopen db: %v", err)
		}
		verifyData(t, db, live, deleted)
	})
}

func TestMergeV2ListTTLPreservedInHintKeyOnlyMode(t *testing.T) {
	const bucket = "list-bucket"
	key := []byte("live-ttl-list")

	opts := DefaultOptions
	opts.Dir = t.TempDir()
	opts.SegmentSize = 8 * 1024
	opts.EnableMergeV2 = true
	opts.EnableHintFile = true
	opts.EntryIdxMode = HintKeyAndRAMIdxMode
	opts.RWMode = FileIO
	opts.SyncEnable = false

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer func() {
		if db != nil {
			_ = db.Close()
		}
	}()

	if err := db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureList, bucket)
	}); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	if err := db.Update(func(tx *Tx) error {
		return tx.RPush(bucket, key, []byte("a"), []byte("b"))
	}); err != nil {
		t.Fatalf("seed list: %v", err)
	}
	if err := db.Update(func(tx *Tx) error {
		return tx.ExpireList(bucket, key, 3600)
	}); err != nil {
		t.Fatalf("expire list: %v", err)
	}
	if err := db.Update(func(tx *Tx) error {
		return tx.RPush(bucket, key, []byte("c"))
	}); err != nil {
		t.Fatalf("push after expire: %v", err)
	}

	seedMergeV2Fillers(t, db, 16, func(tx *Tx, k, v []byte) error {
		return tx.RPush(bucket, k, v)
	})

	if err := db.Merge(); err != nil {
		t.Fatalf("merge v2: %v", err)
	}

	if _, err := os.Stat(filepath.Join(opts.Dir, "merge_0.hint")); err != nil {
		t.Fatalf("expected merge_0.hint: %v", err)
	}

	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	db = nil

	db, err = Open(opts)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}

	if err := db.View(func(tx *Tx) error {
		items, err := tx.LRange(bucket, key, 0, -1)
		if err != nil {
			return fmt.Errorf("LRange: %w", err)
		}
		want := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
		if len(items) != len(want) {
			return fmt.Errorf("items = %q, want %q", items, want)
		}
		for i := range want {
			if !bytes.Equal(items[i], want[i]) {
				return fmt.Errorf("items = %q, want %q", items, want)
			}
		}
		ttl, err := tx.GetListTTL(bucket, key)
		if err != nil {
			return fmt.Errorf("GetListTTL: %w", err)
		}
		if ttl == 0 {
			return fmt.Errorf("list TTL was lost after merge v2 + hint reopen")
		}
		return nil
	}); err != nil {
		t.Fatalf("verify after reopen: %v", err)
	}
}

func TestMergeV2ExpiredListBeforeMerge(t *testing.T) {
	const bucket = "list-bucket"
	expiredWithTrailingPush := []byte("expired-trailing-push")
	expiredSimple := []byte("expired-simple")

	for _, idxMode := range []EntryIdxMode{HintKeyAndRAMIdxMode, HintKeyValAndRAMIdxMode} {
		modeName := "hint-key-only"
		if idxMode == HintKeyValAndRAMIdxMode {
			modeName = "hint-key-val"
		}
		t.Run(modeName, func(t *testing.T) {
			opts := DefaultOptions
			opts.Dir = t.TempDir()
			opts.SegmentSize = 8 * 1024
			opts.EnableMergeV2 = true
			opts.EnableHintFile = true
			opts.EntryIdxMode = idxMode
			opts.RWMode = FileIO
			opts.SyncEnable = false

			mc := ttl.NewMockClock(((time.Now().UnixMilli() / 1000) * 1000) + 960)
			db, err := Open(opts)
			if err != nil {
				t.Fatalf("open db: %v", err)
			}
			db.ttlService.SetClock(mc)
			defer func() {
				if db != nil {
					_ = db.Close()
				}
			}()

			if err := db.Update(func(tx *Tx) error {
				return tx.NewBucket(DataStructureList, bucket)
			}); err != nil {
				t.Fatalf("create bucket: %v", err)
			}

			if err := db.Update(func(tx *Tx) error {
				return tx.RPush(bucket, expiredWithTrailingPush, []byte("a"), []byte("b"))
			}); err != nil {
				t.Fatalf("seed trailing list: %v", err)
			}
			if err := db.Update(func(tx *Tx) error {
				return tx.ExpireList(bucket, expiredWithTrailingPush, 1)
			}); err != nil {
				t.Fatalf("expire trailing list: %v", err)
			}
			if err := db.Update(func(tx *Tx) error {
				return tx.RPush(bucket, expiredWithTrailingPush, []byte("c"))
			}); err != nil {
				t.Fatalf("trailing push: %v", err)
			}

			if err := db.Update(func(tx *Tx) error {
				return tx.RPush(bucket, expiredSimple, []byte("x"), []byte("y"))
			}); err != nil {
				t.Fatalf("seed simple list: %v", err)
			}
			if err := db.Update(func(tx *Tx) error {
				return tx.ExpireList(bucket, expiredSimple, 1)
			}); err != nil {
				t.Fatalf("expire simple list: %v", err)
			}

			seedMergeV2Fillers(t, db, 16, func(tx *Tx, k, v []byte) error {
				return tx.RPush(bucket, k, v)
			})

			// Let both lists expire before merge without reading them first.
			mc.AdvanceTime(1100 * time.Millisecond)

			if err := db.Merge(); err != nil {
				t.Fatalf("merge v2: %v", err)
			}

			// Verify no entries for either expired list were rewritten into merge_*.dat.
			_, mergeIDs, err := enumerateDataFileIDs(opts.Dir)
			if err != nil {
				t.Fatalf("enumerateDataFileIDs: %v", err)
			}
			if len(mergeIDs) == 0 {
				t.Fatal("expected at least one merge output file")
			}
			for _, fid := range mergeIDs {
				fr, err := newFileRecovery(getDataPath(fid, opts.Dir), opts.BufferSizeOfRecovery)
				if err != nil {
					t.Fatalf("open merge file %d: %v", fid, err)
				}
				off := int64(0)
				for off < fr.size {
					entry, err := fr.readEntry(off)
					if err != nil || entry == nil {
						break
					}
					if bytes.Contains(entry.Key, expiredWithTrailingPush) || bytes.Contains(entry.Key, expiredSimple) {
						_ = fr.release()
						t.Fatalf("expired list entry (flag=%d key=%q) leaked into merge file %d", entry.Meta.Flag, entry.Key, fid)
					}
					off += entry.Size()
				}
				_ = fr.release()
			}

			if err := db.Close(); err != nil {
				t.Fatalf("close db: %v", err)
			}
			db = nil

			db, err = Open(opts)
			if err != nil {
				t.Fatalf("reopen db: %v", err)
			}
			db.ttlService.SetClock(mc)

			if err := db.View(func(tx *Tx) error {
				for _, k := range [][]byte{expiredWithTrailingPush, expiredSimple} {
					if _, err := tx.LSize(bucket, k); !errors.Is(err, ErrListNotFound) {
						return fmt.Errorf("LSize(%s): err = %v, want ErrListNotFound", k, err)
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("verify after reopen: %v", err)
			}
		})
	}
}

func TestListLegacySecondTimestampReplayAndMerge(t *testing.T) {
	const bucket = "list-bucket"
	baseSec := uint64(time.Now().Unix())

	liveKey := []byte("legacy-live")
	recreatedKey := []byte("legacy-recreated")
	expiredBeforeOpenKey := []byte("legacy-expired-open")
	expiredBeforeMergeKey := []byte("legacy-expired-merge")

	mergeModes := []struct {
		name          string
		enableMergeV2 bool
	}{
		{name: "merge-v1", enableMergeV2: false},
		{name: "merge-v2", enableMergeV2: true},
	}

	for _, mm := range mergeModes {
		for _, idxMode := range []EntryIdxMode{HintKeyAndRAMIdxMode, HintKeyValAndRAMIdxMode} {
			modeName := "hint-key-only"
			if idxMode == HintKeyValAndRAMIdxMode {
				modeName = "hint-key-val"
			}
			t.Run(mm.name+"/"+modeName, func(t *testing.T) {
				opts := DefaultOptions
				opts.Dir = t.TempDir()
				opts.SegmentSize = 8 * 1024
				opts.EnableMergeV2 = mm.enableMergeV2
				opts.EnableHintFile = true
				opts.EntryIdxMode = idxMode
				opts.RWMode = FileIO
				opts.SyncEnable = false

				db, err := Open(opts)
				if err != nil {
					t.Fatalf("open init db: %v", err)
				}
				if err := db.Update(func(tx *Tx) error {
					return tx.NewBucket(DataStructureList, bucket)
				}); err != nil {
					_ = db.Close()
					t.Fatalf("create bucket: %v", err)
				}
				b, err := db.bucketMgr.GetBucket(DataStructureList, bucket)
				if err != nil {
					_ = db.Close()
					t.Fatalf("get bucket: %v", err)
				}
				bucketID := b.Id
				if err := db.Close(); err != nil {
					t.Fatalf("close init db: %v", err)
				}

				legacyEntries := []*core.Entry{
					createTestEntry(bucketID, utils.EncodeListKey(liveKey, data.InitialListSeq+1), []byte("v1"), DataRPushFlag, Committed, Persistent, baseSec, 10, DataStructureList),
					createTestEntry(bucketID, liveKey, []byte("60"), DataExpireListFlag, Committed, Persistent, baseSec, 11, DataStructureList),
					createTestEntry(bucketID, utils.EncodeListKey(liveKey, data.InitialListSeq+2), []byte("v2"), DataRPushFlag, Committed, Persistent, baseSec+2, 12, DataStructureList),

					createTestEntry(bucketID, utils.EncodeListKey(recreatedKey, data.InitialListSeq+1), []byte("old"), DataRPushFlag, Committed, Persistent, baseSec-10, 13, DataStructureList),
					createTestEntry(bucketID, recreatedKey, []byte("2"), DataExpireListFlag, Committed, Persistent, baseSec-10, 14, DataStructureList),
					createTestEntry(bucketID, utils.EncodeListKey(recreatedKey, data.InitialListSeq+2), []byte("fresh"), DataRPushFlag, Committed, Persistent, baseSec-5, 15, DataStructureList),

					createTestEntry(bucketID, utils.EncodeListKey(expiredBeforeOpenKey, data.InitialListSeq+1), []byte("gone"), DataRPushFlag, Committed, Persistent, baseSec-10, 16, DataStructureList),
					createTestEntry(bucketID, expiredBeforeOpenKey, []byte("2"), DataExpireListFlag, Committed, Persistent, baseSec-10, 17, DataStructureList),

					createTestEntry(bucketID, utils.EncodeListKey(expiredBeforeMergeKey, data.InitialListSeq+1), []byte("expire-later"), DataRPushFlag, Committed, Persistent, baseSec, 18, DataStructureList),
					createTestEntry(bucketID, expiredBeforeMergeKey, []byte("10"), DataExpireListFlag, Committed, Persistent, baseSec, 19, DataStructureList),
				}

				f, err := os.OpenFile(getDataPath(0, opts.Dir), os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
				if err != nil {
					t.Fatalf("open 0.dat for write: %v", err)
				}
				for _, e := range legacyEntries {
					if _, err := f.Write(e.Encode()); err != nil {
						_ = f.Close()
						t.Fatalf("write legacy entry: %v", err)
					}
				}
				if err := f.Close(); err != nil {
					t.Fatalf("close 0.dat: %v", err)
				}

				mc := ttl.NewMockClock(int64((baseSec + 5) * 1000))
				db, err = Open(opts)
				if err != nil {
					t.Fatalf("open legacy db: %v", err)
				}
				db.ttlService.SetClock(mc)
				defer func() {
					if db != nil {
						_ = db.Close()
					}
				}()

				if err := db.View(func(tx *Tx) error {
					items, err := tx.LRange(bucket, liveKey, 0, -1)
					if err != nil {
						return fmt.Errorf("LRange live before merge: %w", err)
					}
					if len(items) != 2 || !bytes.Equal(items[0], []byte("v1")) || !bytes.Equal(items[1], []byte("v2")) {
						return fmt.Errorf("live before merge = %q, want [v1 v2]", items)
					}
					ttlSec, err := tx.GetListTTL(bucket, liveKey)
					if err != nil || ttlSec != 55 {
						return fmt.Errorf("live GetListTTL before merge = %d, err = %v; want 55", ttlSec, err)
					}

					recItems, err := tx.LRange(bucket, recreatedKey, 0, -1)
					if err != nil {
						return fmt.Errorf("LRange recreated before merge: %w", err)
					}
					if len(recItems) != 1 || !bytes.Equal(recItems[0], []byte("fresh")) {
						return fmt.Errorf("recreated before merge = %q, want [fresh]", recItems)
					}
					recTTL, err := tx.GetListTTL(bucket, recreatedKey)
					if err != nil || recTTL != 0 {
						return fmt.Errorf("recreated GetListTTL = %d, err = %v; want 0", recTTL, err)
					}

					if _, err := tx.LSize(bucket, expiredBeforeOpenKey); !errors.Is(err, ErrListNotFound) {
						return fmt.Errorf("expiredBeforeOpen LSize = %v, want ErrListNotFound", err)
					}

					expTTL, err := tx.GetListTTL(bucket, expiredBeforeMergeKey)
					if err != nil || expTTL != 5 {
						return fmt.Errorf("expiredBeforeMerge GetListTTL = %d, err = %v; want 5", expTTL, err)
					}
					return nil
				}); err != nil {
					t.Fatalf("verify replay: %v", err)
				}

				// Advance past expiredBeforeMergeKey's 10s TTL without reading it.
				mc.AdvanceTime(5 * time.Second)

				db.mu.RLock()
				l, exist := db.Index.List.exist(bucketID)
				if !exist {
					db.mu.RUnlock()
					t.Fatal("expected list index to exist")
				}
				if _, ok := l.Items[string(expiredBeforeMergeKey)]; !ok {
					db.mu.RUnlock()
					t.Fatal("expected expiredBeforeMergeKey to remain uncollected until merge")
				}
				db.mu.RUnlock()

				seedMergeV2Fillers(t, db, 16, func(tx *Tx, k, v []byte) error {
					return tx.RPush(bucket, k, v)
				})

				if err := db.Merge(); err != nil {
					t.Fatalf("merge: %v", err)
				}

				userIDs, mergeIDs, err := enumerateDataFileIDs(opts.Dir)
				if err != nil {
					t.Fatalf("enumerateDataFileIDs: %v", err)
				}
				allIDs := append(userIDs, mergeIDs...)
				for _, fid := range allIDs {
					fr, err := newFileRecovery(getDataPath(fid, opts.Dir), opts.BufferSizeOfRecovery)
					if err != nil {
						t.Fatalf("open data file %d: %v", fid, err)
					}
					off := int64(0)
					for off < fr.size {
						entry, err := fr.readEntry(off)
						if err != nil || entry == nil {
							break
						}
						if bytes.Contains(entry.Key, expiredBeforeMergeKey) || bytes.Contains(entry.Key, expiredBeforeOpenKey) {
							_ = fr.release()
							t.Fatalf("expired legacy list entry (%q) leaked into file %d", entry.Key, fid)
						}
						off += entry.Size()
					}
					_ = fr.release()
				}

				if err := db.Close(); err != nil {
					t.Fatalf("close merged db: %v", err)
				}
				db = nil

				db, err = Open(opts)
				if err != nil {
					t.Fatalf("reopen merged db: %v", err)
				}
				db.ttlService.SetClock(mc)

				if err := db.View(func(tx *Tx) error {
					for _, k := range [][]byte{expiredBeforeMergeKey, expiredBeforeOpenKey} {
						if _, err := tx.LSize(bucket, k); !errors.Is(err, ErrListNotFound) {
							return fmt.Errorf("%s after reopen: err = %v, want ErrListNotFound", k, err)
						}
					}
					recItems, err := tx.LRange(bucket, recreatedKey, 0, -1)
					if err != nil || len(recItems) != 1 || !bytes.Equal(recItems[0], []byte("fresh")) {
						return fmt.Errorf("recreated after reopen = %q, err = %v; want [fresh]", recItems, err)
					}
					recTTL, err := tx.GetListTTL(bucket, recreatedKey)
					if err != nil || recTTL != 0 {
						return fmt.Errorf("recreated GetListTTL after reopen = %d, err = %v; want 0", recTTL, err)
					}
					items, err := tx.LRange(bucket, liveKey, 0, -1)
					if err != nil || len(items) != 2 || !bytes.Equal(items[0], []byte("v1")) || !bytes.Equal(items[1], []byte("v2")) {
						return fmt.Errorf("live after reopen = %q, err = %v; want [v1 v2]", items, err)
					}
					ttlSec, err := tx.GetListTTL(bucket, liveKey)
					if err != nil || ttlSec != 50 {
						return fmt.Errorf("live GetListTTL after reopen = %d, err = %v; want 50", ttlSec, err)
					}
					return nil
				}); err != nil {
					t.Fatalf("verify after merge reopen: %v", err)
				}

				// At (baseSec + 59)*1000 + 999 (1ms remaining), live list must still be alive.
				mc.AdvanceTime(49_999 * time.Millisecond)
				txLSize(t, db, bucket, liveKey, 2, nil)
				txGetListTTL(t, db, bucket, liveKey, 1, nil)

				// At (baseSec + 60)*1000, live list must expire cleanly.
				mc.AdvanceTime(1 * time.Millisecond)
				txGetListTTL(t, db, bucket, liveKey, 0, ErrListNotFound)
				txLSize(t, db, bucket, liveKey, 0, ErrListNotFound)
			})
		}
	}
}

func TestMergeV2EnsureOutputRejectsExceedingSegmentSize(t *testing.T) {
	t.Run("unit check rejects size above SegmentSize without creating output", func(t *testing.T) {
		job := &mergeV2Job{db: &DB{opt: Options{SegmentSize: 128}}}
		out, err := job.ensureOutput(129)
		if !errors.Is(err, ErrDataSizeExceed) {
			t.Fatalf("ensureOutput(129) err = %v, want ErrDataSizeExceed", err)
		}
		if out != nil {
			t.Fatalf("expected nil output, got %+v", out)
		}
		if len(job.outputs) != 0 {
			t.Fatalf("expected 0 outputs created, got %d", len(job.outputs))
		}
	})

	t.Run("reopen with smaller SegmentSize aborts merge cleanly", func(t *testing.T) {
		const bucket = "bucket"
		dir := t.TempDir()

		opts := DefaultOptions
		opts.Dir = dir
		opts.SegmentSize = 4 * 1024
		opts.EnableMergeV2 = true
		opts.EntryIdxMode = HintKeyValAndRAMIdxMode
		opts.RWMode = FileIO
		opts.SyncEnable = false

		db, err := Open(opts)
		if err != nil {
			t.Fatalf("open init db: %v", err)
		}
		if err := db.Update(func(tx *Tx) error {
			return tx.NewBucket(DataStructureBTree, bucket)
		}); err != nil {
			_ = db.Close()
			t.Fatalf("create bucket: %v", err)
		}

		bigKey := []byte("big-key")
		bigVal := bytes.Repeat([]byte("B"), 1024)
		if err := db.Update(func(tx *Tx) error {
			return tx.Put(bucket, bigKey, bigVal, Persistent)
		}); err != nil {
			_ = db.Close()
			t.Fatalf("put big key: %v", err)
		}

		seedMergeV2Fillers(t, db, 12, func(tx *Tx, k, v []byte) error {
			return tx.Put(bucket, k, v, Persistent)
		})

		if err := db.Close(); err != nil {
			t.Fatalf("close init db: %v", err)
		}

		opts.SegmentSize = 512
		db, err = Open(opts)
		if err != nil {
			t.Fatalf("reopen with smaller SegmentSize: %v", err)
		}
		defer func() {
			if db != nil {
				_ = db.Close()
			}
		}()

		err = db.Merge()
		if !errors.Is(err, ErrDataSizeExceed) {
			t.Fatalf("db.Merge() err = %v, want ErrDataSizeExceed", err)
		}

		_, mergeIDs, err := enumerateDataFileIDs(dir)
		if err != nil {
			t.Fatalf("enumerateDataFileIDs: %v", err)
		}
		if len(mergeIDs) != 0 {
			t.Fatalf("expected aborted merge outputs to be cleaned up, found %v", mergeIDs)
		}
		if _, err := os.Stat(filepath.Join(dir, mergeManifestFileName)); !os.IsNotExist(err) {
			t.Fatalf("expected manifest to be removed after abort, stat err = %v", err)
		}

		if err := db.View(func(tx *Tx) error {
			got, err := tx.Get(bucket, bigKey)
			if err != nil {
				return err
			}
			if !bytes.Equal(got, bigVal) {
				return fmt.Errorf("bigKey value mismatch")
			}
			return nil
		}); err != nil {
			t.Fatalf("live read after aborted merge: %v", err)
		}

		if err := db.Close(); err != nil {
			t.Fatalf("close db: %v", err)
		}
		db = nil

		opts.SegmentSize = 4 * 1024
		db, err = Open(opts)
		if err != nil {
			t.Fatalf("reopen with original SegmentSize: %v", err)
		}
		if err := db.View(func(tx *Tx) error {
			got, err := tx.Get(bucket, bigKey)
			if err != nil {
				return err
			}
			if !bytes.Equal(got, bigVal) {
				return fmt.Errorf("bigKey value mismatch after reopen")
			}
			return nil
		}); err != nil {
			t.Fatalf("verify bigKey after reopen: %v", err)
		}
	})
}

func TestMergeV2WriteEntryShortWriteAborts(t *testing.T) {
	opts := DefaultOptions
	opts.EnableHintFile = false
	opts.SegmentSize = 1 << 16

	mock := &mockRWManager{shortWrite: 4}
	out := &mergeOutput{
		fileID:   GetMergeFileID(0),
		dataFile: &DataFile{rwManager: mock},
	}
	job := &mergeV2Job{
		db:          &DB{opt: opts},
		outputs:     []*mergeOutput{out},
		valueHasher: fnv.New32a(),
	}

	entry := createTestEntry(1, []byte("k"), []byte("value-payload"), DataSetFlag, Committed, Persistent, 1000, 1, DataStructureBTree)
	err := job.writeEntry(entry, 0, 0)
	if !errors.Is(err, io.ErrShortWrite) {
		t.Fatalf("writeEntry short write err = %v, want io.ErrShortWrite", err)
	}
	if out.writeOff != 0 {
		t.Fatalf("out.writeOff = %d, want 0 after short write", out.writeOff)
	}
	if len(job.lookup) != 0 {
		t.Fatalf("len(job.lookup) = %d, want 0 after short write", len(job.lookup))
	}
}

func TestMergeV2AbortClosesWithoutSyncAndHandlesPartialFinalize(t *testing.T) {
	t.Run("mock skips finalized outputs and closes unfinalized without sync", func(t *testing.T) {
		dir := t.TempDir()
		out0Data := filepath.Join(dir, "merge_0.dat")
		out0Hint := filepath.Join(dir, "merge_0.hint")
		out1Data := filepath.Join(dir, "merge_1.dat")
		out1Hint := filepath.Join(dir, "merge_1.hint")
		manifestPath := filepath.Join(dir, mergeManifestFileName)

		for _, p := range []string{out0Data, out0Hint, out1Data, out1Hint, manifestPath} {
			if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
				t.Fatalf("write temp %s: %v", p, err)
			}
		}

		mock0 := &mockRWManager{}
		hw0 := &failingHintWriter{}
		out0 := &mergeOutput{
			seq:       0,
			dataPath:  out0Data,
			hintPath:  out0Hint,
			dataFile:  &DataFile{rwManager: mock0},
			collector: NewHintCollector(GetMergeFileID(0), hw0, 10),
		}
		if err := out0.finalize(); err != nil {
			t.Fatalf("out0.finalize: %v", err)
		}

		mock1 := &mockRWManager{}
		hw1 := &failingHintWriter{
			writeErr: errors.New("unexpected write on abort"),
			syncErr:  errors.New("unexpected sync on abort"),
		}
		collector1 := NewHintCollector(GetMergeFileID(1), hw1, 10)
		if err := collector1.Add(&HintEntry{Key: []byte("buffered")}); err != nil {
			t.Fatalf("collector1.Add: %v", err)
		}
		out1 := &mergeOutput{
			seq:       1,
			dataPath:  out1Data,
			hintPath:  out1Hint,
			dataFile:  &DataFile{rwManager: mock1},
			collector: collector1,
		}

		job := &mergeV2Job{
			db:      &DB{opt: Options{Dir: dir}},
			outputs: []*mergeOutput{out0, out1},
		}

		sentinel := errors.New("abort reason")
		err := job.abort(sentinel)
		if !errors.Is(err, sentinel) {
			t.Fatalf("abort err = %v, want %v", err, sentinel)
		}
		if mock0.syncCalls != 1 || mock0.closeCalls != 1 || hw0.closeCalls != 1 {
			t.Fatalf("already-finalized out0 should not be double-closed/synced: mock(%d,%d) hw(%d)",
				mock0.syncCalls, mock0.closeCalls, hw0.closeCalls)
		}
		if mock1.syncCalls != 0 || mock1.closeCalls != 1 {
			t.Fatalf("unfinalized out1 dataFile sync=%d close=%d, want 0, 1", mock1.syncCalls, mock1.closeCalls)
		}
		if hw1.writeCalls != 0 || hw1.syncCalls != 0 || hw1.closeCalls != 1 {
			t.Fatalf("unfinalized out1 hintWriter write=%d sync=%d close=%d, want 0, 0, 1",
				hw1.writeCalls, hw1.syncCalls, hw1.closeCalls)
		}

		for _, p := range []string{out0Data, out0Hint, out1Data, out1Hint, manifestPath} {
			if _, statErr := os.Stat(p); !os.IsNotExist(statErr) {
				t.Fatalf("expected %s removed, stat err = %v", p, statErr)
			}
		}
	})

	t.Run("real DataFile and HintFileWriter cleanup on abort", func(t *testing.T) {
		dir := t.TempDir()
		opts := DefaultOptions
		opts.Dir = dir
		opts.SegmentSize = 4 * 1024
		opts.EnableHintFile = true
		opts.RWMode = FileIO

		fm := NewFileManager(opts.RWMode, 4, 0.5, opts.SegmentSize)
		defer func() { _ = fm.Close() }()

		job := &mergeV2Job{
			db: &DB{opt: opts, fm: fm},
		}
		out, err := job.newOutput()
		if err != nil {
			t.Fatalf("newOutput: %v", err)
		}
		if err := job.writeEntry(
			createTestEntry(1, []byte("k"), []byte("v"), DataSetFlag, Committed, Persistent, 1000, 1, DataStructureBTree),
			0, 0,
		); err != nil {
			t.Fatalf("writeEntry: %v", err)
		}
		if _, err := writeMergeManifest(dir, &mergeManifest{Status: manifestStatusWriting}); err != nil {
			t.Fatalf("writeMergeManifest: %v", err)
		}

		for _, p := range []string{out.dataPath, out.hintPath} {
			if _, err := os.Stat(p); err != nil {
				t.Fatalf("expected %s before abort: %v", p, err)
			}
		}

		sentinel := errors.New("abort real files")
		if err := job.abort(sentinel); err != sentinel {
			t.Fatalf("abort returned %v, want exact %v", err, sentinel)
		}

		for _, p := range []string{out.dataPath, out.hintPath, filepath.Join(dir, mergeManifestFileName)} {
			if _, err := os.Stat(p); !os.IsNotExist(err) {
				t.Fatalf("expected %s removed, stat err = %v", p, err)
			}
		}
	})
}

func TestMergeV2CleanupOldFilesSerializesWithBackup(t *testing.T) {
	t.Run("deterministic serialization against View lock", func(t *testing.T) {
		dir := t.TempDir()
		opts := DefaultOptions
		opts.Dir = dir
		opts.SegmentSize = 4 * 1024
		opts.SyncEnable = false

		db, err := Open(opts)
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = db.Close() }()

		oldData := filepath.Join(dir, "99.dat")
		oldHint := filepath.Join(dir, "99.hint")
		for _, p := range []string{oldData, oldHint} {
			if err := os.WriteFile(p, []byte("old"), 0o644); err != nil {
				t.Fatalf("write old file: %v", err)
			}
		}

		job := &mergeV2Job{
			db:       db,
			oldData:  []string{oldData},
			oldHints: []string{oldHint},
		}

		inView := make(chan struct{})
		releaseView := make(chan struct{})
		viewDone := make(chan error, 1)

		go func() {
			viewDone <- db.View(func(tx *Tx) error {
				close(inView)
				<-releaseView
				return nil
			})
		}()

		<-inView
		cleanupDone := make(chan error, 1)
		go func() {
			cleanupDone <- job.cleanupOldFiles()
		}()

		// Give cleanupOldFiles a moment to block on db.mu.Lock() while View holds RLock.
		time.Sleep(30 * time.Millisecond)
		if _, err := os.Stat(oldData); err != nil {
			close(releaseView)
			t.Fatalf("oldData removed while View held RLock: %v", err)
		}
		if _, err := os.Stat(oldHint); err != nil {
			close(releaseView)
			t.Fatalf("oldHint removed while View held RLock: %v", err)
		}

		close(releaseView)
		if err := <-viewDone; err != nil {
			t.Fatalf("view error: %v", err)
		}
		if err := <-cleanupDone; err != nil {
			t.Fatalf("cleanupOldFiles error: %v", err)
		}

		for _, p := range []string{oldData, oldHint} {
			if _, err := os.Stat(p); !os.IsNotExist(err) {
				t.Fatalf("expected %s removed after View released lock, err = %v", p, err)
			}
		}
	})

	t.Run("concurrent Merge with Backup and BackupTarGZ", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("Backup tests are skipped on Windows")
		}

		const bucket = "bucket"
		dir := t.TempDir()
		opts := DefaultOptions
		opts.Dir = dir
		opts.SegmentSize = 4 * 1024
		opts.EnableMergeV2 = true
		opts.EnableHintFile = false
		opts.SyncEnable = false

		db, err := Open(opts)
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = db.Close() }()

		if err := db.Update(func(tx *Tx) error {
			return tx.NewBucket(DataStructureBTree, bucket)
		}); err != nil {
			t.Fatalf("create bucket: %v", err)
		}

		expected := make(map[string][]byte)
		for round := 0; round < 3; round++ {
			seedMergeV2Fillers(t, db, 12, func(tx *Tx, k, v []byte) error {
				expected[string(k)] = append([]byte(nil), v...)
				return tx.Put(bucket, k, v, Persistent)
			})
		}

		var backupDirLatest string
		for iter := 0; iter < 3; iter++ {
			if iter > 0 {
				seedMergeV2Fillers(t, db, 12, func(tx *Tx, k, v []byte) error {
					expected[string(k)] = append([]byte(nil), v...)
					return tx.Put(bucket, k, v, Persistent)
				})
			}

			backupDir := filepath.Join(t.TempDir(), fmt.Sprintf("backup-%d", iter))
			backupDirLatest = backupDir

			stopBackup := make(chan struct{})
			backupErrCh := make(chan error, 1)
			go func(bDir string) {
				var tarBuf bytes.Buffer
				for {
					select {
					case <-stopBackup:
						backupErrCh <- nil
						return
					default:
					}
					_ = os.RemoveAll(bDir)
					if err := db.Backup(bDir); err != nil {
						backupErrCh <- fmt.Errorf("Backup: %w", err)
						return
					}
					tarBuf.Reset()
					if err := db.BackupTarGZ(&tarBuf); err != nil {
						backupErrCh <- fmt.Errorf("BackupTarGZ: %w", err)
						return
					}
				}
			}(backupDir)

			mergeErr := db.Merge()
			close(stopBackup)
			if backupErr := <-backupErrCh; backupErr != nil {
				t.Fatalf("iter %d concurrent backup failed: %v", iter, backupErr)
			}
			if mergeErr != nil {
				t.Fatalf("iter %d merge failed: %v", iter, mergeErr)
			}
		}

		// Final clean Backup snapshot after merges must reopen and contain all expected keys.
		finalBackup := backupDirLatest + "-final"
		if err := db.Backup(finalBackup); err != nil {
			t.Fatalf("final Backup: %v", err)
		}
		_ = os.Remove(filepath.Join(finalBackup, "nutsdb-flock"))

		backupOpts := opts
		backupOpts.Dir = finalBackup
		bdb, err := Open(backupOpts)
		if err != nil {
			t.Fatalf("open backed up db: %v", err)
		}
		defer func() { _ = bdb.Close() }()

		if err := bdb.View(func(tx *Tx) error {
			for k, want := range expected {
				got, err := tx.Get(bucket, []byte(k))
				if err != nil {
					return fmt.Errorf("backup Get(%s): %w", k, err)
				}
				if !bytes.Equal(got, want) {
					return fmt.Errorf("backup value mismatch for %s", k)
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("verify backup contents: %v", err)
		}
	})

	t.Run("concurrent Backup and BackupTarGZ during hint cleanup", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("Backup tests are skipped on Windows")
		}

		const bucket = "bucket"
		dir := t.TempDir()
		opts := DefaultOptions
		opts.Dir = dir
		opts.SegmentSize = 4 * 1024
		opts.EnableMergeV2 = true
		opts.EnableHintFile = true
		opts.SyncEnable = false

		db, err := Open(opts)
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer func() { _ = db.Close() }()

		if err := db.Update(func(tx *Tx) error {
			return tx.NewBucket(DataStructureBTree, bucket)
		}); err != nil {
			t.Fatalf("create bucket: %v", err)
		}

		expected := make(map[string][]byte)
		for round := 0; round < 3; round++ {
			seedMergeV2Fillers(t, db, 12, func(tx *Tx, k, v []byte) error {
				expected[string(k)] = append([]byte(nil), v...)
				return tx.Put(bucket, k, v, Persistent)
			})
		}

		stopBackup := make(chan struct{})
		backupErrCh := make(chan error, 1)
		backupStarted := make(chan struct{})
		var backupOnce sync.Once
		backupDir := filepath.Join(t.TempDir(), "backup-hint-cleanup")

		origHook := mergeV2TestHookCommitted
		t.Cleanup(func() {
			mergeV2TestHookCommitted = origHook
		})

		mergeV2TestHookCommitted = func() error {
			backupOnce.Do(func() {
				go func() {
					var tarBuf bytes.Buffer
					firstPass := true
					for {
						_ = os.RemoveAll(backupDir)
						if err := db.Backup(backupDir); err != nil {
							if firstPass {
								close(backupStarted)
							}
							backupErrCh <- fmt.Errorf("Backup: %w", err)
							return
						}
						tarBuf.Reset()
						if err := db.BackupTarGZ(&tarBuf); err != nil {
							if firstPass {
								close(backupStarted)
							}
							backupErrCh <- fmt.Errorf("BackupTarGZ: %w", err)
							return
						}
						if firstPass {
							firstPass = false
							close(backupStarted)
						}
						select {
						case <-stopBackup:
							backupErrCh <- nil
							return
						default:
						}
					}
				}()
				<-backupStarted
			})
			return nil
		}

		mergeErr := db.Merge()
		close(stopBackup)
		if backupErr := <-backupErrCh; backupErr != nil {
			t.Fatalf("concurrent backup during hint cleanup failed: %v", backupErr)
		}
		if mergeErr != nil {
			t.Fatalf("merge with hint cleanup backup failed: %v", mergeErr)
		}

		finalBackup := backupDir + "-final"
		if err := db.Backup(finalBackup); err != nil {
			t.Fatalf("final Backup: %v", err)
		}
		_ = os.Remove(filepath.Join(finalBackup, "nutsdb-flock"))

		backupOpts := opts
		backupOpts.Dir = finalBackup
		bdb, err := Open(backupOpts)
		if err != nil {
			t.Fatalf("open backed up db: %v", err)
		}
		defer func() { _ = bdb.Close() }()

		if err := bdb.View(func(tx *Tx) error {
			for k, want := range expected {
				got, err := tx.Get(bucket, []byte(k))
				if err != nil {
					return fmt.Errorf("backup Get(%s): %w", k, err)
				}
				if !bytes.Equal(got, want) {
					return fmt.Errorf("backup value mismatch for %s", k)
				}
			}
			return nil
		}); err != nil {
			t.Fatalf("verify backup contents: %v", err)
		}
	})
}

func TestMergeV2RewriteAbortsOnCloseCancellation(t *testing.T) {
	const bucket = "bucket"
	dir := t.TempDir()

	opts := DefaultOptions
	opts.Dir = dir
	opts.SegmentSize = 4 * 1024
	opts.EnableMergeV2 = true
	opts.EnableHintFile = true
	opts.SyncEnable = false

	db, err := Open(opts)
	if err != nil {
		t.Fatalf("open db: %v", err)
	}

	if err := db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, bucket)
	}); err != nil {
		_ = db.Close()
		t.Fatalf("create bucket: %v", err)
	}

	expected := make(map[string][]byte)
	seedMergeV2Fillers(t, db, 12, func(tx *Tx, k, v []byte) error {
		expected[string(k)] = append([]byte(nil), v...)
		return tx.Put(bucket, k, v, Persistent)
	})

	origHook := mergeV2TestHookOnRewriteEntry
	t.Cleanup(func() {
		mergeV2TestHookOnRewriteEntry = origHook
	})

	inRewrite := make(chan struct{})
	var once sync.Once
	ctx := db.statusMgr.Context()
	mergeV2TestHookOnRewriteEntry = func(*core.Entry) {
		once.Do(func() {
			close(inRewrite)
			<-ctx.Done()
		})
	}

	mergeErrCh := make(chan error, 1)
	go func() {
		mergeErrCh <- db.Merge()
	}()

	select {
	case <-inRewrite:
	case err := <-mergeErrCh:
		t.Fatalf("merge finished before hitting rewrite hook: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for merge to reach rewrite hook")
	}

	closeStart := time.Now()
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close() failed: %v", err)
	}
	if elapsed := time.Since(closeStart); elapsed > 5*time.Second {
		t.Fatalf("db.Close() took too long (%v)", elapsed)
	}

	select {
	case mergeErr := <-mergeErrCh:
		if !errors.Is(mergeErr, ErrDBClosed) {
			t.Fatalf("db.Merge() err = %v, want ErrDBClosed", mergeErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("db.Merge() did not return after db.Close()")
	}

	_, mergeIDs, err := enumerateDataFileIDs(dir)
	if err != nil {
		t.Fatalf("enumerateDataFileIDs: %v", err)
	}
	if len(mergeIDs) != 0 {
		t.Fatalf("expected aborted merge outputs to be cleaned up, found %v", mergeIDs)
	}
	if _, err := os.Stat(filepath.Join(dir, mergeManifestFileName)); !os.IsNotExist(err) {
		t.Fatalf("expected manifest removed after aborted merge, stat err = %v", err)
	}

	reopened, err := Open(opts)
	if err != nil {
		t.Fatalf("reopen db: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	if err := reopened.View(func(tx *Tx) error {
		for k, want := range expected {
			got, err := tx.Get(bucket, []byte(k))
			if err != nil {
				return fmt.Errorf("Get(%s): %w", k, err)
			}
			if !bytes.Equal(got, want) {
				return fmt.Errorf("value mismatch for %s", k)
			}
		}
		return nil
	}); err != nil {
		t.Fatalf("verify reopened db after canceled merge: %v", err)
	}
}
