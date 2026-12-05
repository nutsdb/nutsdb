package nutsdb

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRecoverMergeManifestWritingState(t *testing.T) {
	dir := t.TempDir()
	createFile := func(name string) {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644))
	}

	createFile("merge_0.dat")
	createFile("merge_0.hint")
	createFile("merge_1.dat")
	createFile("merge_1.hint")

	manifest := &mergeManifest{
		Status:            manifestStatusWriting,
		MergeSeqMax:       1,
		PendingOldFileIDs: []int64{GetMergeFileID(1), 0},
	}

	_, writeErr := writeMergeManifest(dir, manifest)
	require.NoError(t, writeErr)
	opts := DefaultOptions
	opts.Dir = dir
	db := &DB{opt: opts}

	require.NoError(t, db.recoverMergeManifest())

	manifestPath := filepath.Join(dir, mergeManifestFileName)
	_, err := os.Stat(manifestPath)
	require.Truef(t, os.IsNotExist(err), "manifest file should be removed")

	_, err = os.Stat(filepath.Join(dir, "merge_0.dat"))
	require.Truef(t, os.IsNotExist(err), "merge_0.dat should be removed")
	_, err = os.Stat(filepath.Join(dir, "merge_0.hint"))
	require.Truef(t, os.IsNotExist(err), "merge_0.hint should be removed")

	_, err = os.Stat(filepath.Join(dir, "merge_1.dat"))
	require.NoError(t, err)
	_, err = os.Stat(filepath.Join(dir, "merge_1.hint"))
	require.NoError(t, err)
}

func TestRecoverMergeManifestCommittedState(t *testing.T) {
	dir := t.TempDir()
	createFile := func(name string) {
		require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644))
	}

	createFile("0.dat")
	createFile("0.hint")
	createFile("1.dat")

	manifest := &mergeManifest{
		Status:            manifestStatusCommitted,
		PendingOldFileIDs: []int64{0, 1},
	}

	_, writeErr := writeMergeManifest(dir, manifest)
	require.NoError(t, writeErr)
	opts := DefaultOptions
	opts.Dir = dir
	db := &DB{opt: opts}

	require.NoError(t, db.recoverMergeManifest())

	manifestPath := filepath.Join(dir, mergeManifestFileName)
	_, err := os.Stat(manifestPath)
	require.Truef(t, os.IsNotExist(err), "manifest file should be removed")

	_, err = os.Stat(filepath.Join(dir, "0.dat"))
	require.Truef(t, os.IsNotExist(err), "0.dat should be removed")
	_, err = os.Stat(filepath.Join(dir, "0.hint"))
	require.Truef(t, os.IsNotExist(err), "0.hint should be removed")

	_, err = os.Stat(filepath.Join(dir, "1.dat"))
	require.Truef(t, os.IsNotExist(err), "1.dat should be removed")
	_, err = os.Stat(filepath.Join(dir, "1.hint"))
	require.Truef(t, os.IsNotExist(err), "1.hint should be removed")
}

func TestRecoverMergeManifestUnknownStatus(t *testing.T) {
	dir := t.TempDir()
	manifest := &mergeManifest{
		Status:            mergeManifestStatus("unexpected"),
		PendingOldFileIDs: []int64{0},
	}

	_, writeErr := writeMergeManifest(dir, manifest)
	require.NoError(t, writeErr)
	opts := DefaultOptions
	opts.Dir = dir
	db := &DB{opt: opts}

	err := db.recoverMergeManifest()
	require.Error(t, err)
	require.Contains(t, err.Error(), "unknown merge manifest status")

	manifestPath := filepath.Join(dir, mergeManifestFileName)
	_, statErr := os.Stat(manifestPath)
	require.NoError(t, statErr)
}

func TestRecoverMergeManifestWritingStatus(t *testing.T) {
	dir := t.TempDir()

	keepID := GetMergeFileID(0)
	manifest := &mergeManifest{
		Status:            manifestStatusWriting,
		PendingOldFileIDs: []int64{keepID, 0},
	}
	if _, err := writeMergeManifest(dir, manifest); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	mustTouch := func(name string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
			t.Fatalf("touch %s: %v", name, err)
		}
	}

	mustTouch("merge_0.dat")
	mustTouch("merge_0.hint")
	mustTouch("merge_1.dat")
	mustTouch("merge_1.hint")

	db := &DB{opt: Options{Dir: dir}}
	if err := db.recoverMergeManifest(); err != nil {
		t.Fatalf("recoverMergeManifest: %v", err)
	}

	if _, err := os.Stat(filepath.Join(dir, "merge_0.dat")); err != nil {
		t.Fatalf("merge_0.dat should be preserved: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "merge_1.dat")); !os.IsNotExist(err) {
		t.Fatalf("merge_1.dat should be purged, err=%v", err)
	}
	if manifest, err := loadMergeManifest(dir); err != nil || manifest != nil {
		t.Fatalf("manifest should be removed, got %v %v", manifest, err)
	}
}

func TestRecoverMergeManifestCommittedStatus(t *testing.T) {
	dir := t.TempDir()

	mustTouch := func(name string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
			t.Fatalf("touch %s: %v", name, err)
		}
	}

	mustTouch("0.dat")
	mustTouch("0.hint")

	manifest := &mergeManifest{
		Status:            manifestStatusCommitted,
		PendingOldFileIDs: []int64{0, 1},
	}
	if _, err := writeMergeManifest(dir, manifest); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	db := &DB{opt: Options{Dir: dir}}
	if err := db.recoverMergeManifest(); err != nil {
		t.Fatalf("recover committed: %v", err)
	}

	if _, err := os.Stat(filepath.Join(dir, "0.dat")); !os.IsNotExist(err) {
		t.Fatalf("0.dat should be removed, err=%v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "0.hint")); !os.IsNotExist(err) {
		t.Fatalf("0.hint should be removed, err=%v", err)
	}
	if manifest, err := loadMergeManifest(dir); err != nil || manifest != nil {
		t.Fatalf("manifest should be removed, got %v %v", manifest, err)
	}
}

func TestRecoverMergeManifestUnknownStatusFails(t *testing.T) {
	dir := t.TempDir()
	manifest := &mergeManifest{Status: "unknown"}
	if _, err := writeMergeManifest(dir, manifest); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	db := &DB{opt: Options{Dir: dir}}
	if err := db.recoverMergeManifest(); err == nil {
		t.Fatal("recoverMergeManifest should fail on unknown status")
	}
}

func TestRecoverMergeManifestWritingPurgesOrphanHintsAndManifestTmp(t *testing.T) {
	dir := t.TempDir()

	mustTouch := func(name string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
			t.Fatalf("touch %s: %v", name, err)
		}
	}

	mustTouch("merge_0.dat")
	mustTouch("merge_0.hint")
	mustTouch("merge_1.hint") // orphan: its data file is already gone
	mustTouch("merge_2.dat")
	mustTouch("merge_2.hint")
	mustTouch("0.dat")

	manifest := &mergeManifest{
		Status:            manifestStatusWriting,
		PendingOldFileIDs: []int64{GetMergeFileID(0), 0},
	}
	if _, err := writeMergeManifest(dir, manifest); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	// Written after the manifest, as a crash between the temp write and the
	// rename would leave it.
	mustTouch(mergeManifestFileName + mergeManifestTempFileSuffix)

	db := &DB{opt: Options{Dir: dir}}
	if err := db.recoverMergeManifest(); err != nil {
		t.Fatalf("recoverMergeManifest: %v", err)
	}

	for _, name := range []string{"merge_0.dat", "merge_0.hint", "0.dat"} {
		if _, err := os.Stat(filepath.Join(dir, name)); err != nil {
			t.Errorf("%s should be preserved: %v", name, err)
		}
	}
	for _, name := range []string{"merge_1.hint", "merge_2.dat", "merge_2.hint", mergeManifestFileName + mergeManifestTempFileSuffix, mergeManifestFileName} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Errorf("%s should be purged, stat err = %v", name, err)
		}
	}
}

func TestRecoverMergeManifestCommittedRemovesManifestTmp(t *testing.T) {
	dir := t.TempDir()

	mustTouch := func(name string) {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644); err != nil {
			t.Fatalf("touch %s: %v", name, err)
		}
	}

	mustTouch("0.dat")

	manifest := &mergeManifest{
		Status:            manifestStatusCommitted,
		PendingOldFileIDs: []int64{0},
	}
	if _, err := writeMergeManifest(dir, manifest); err != nil {
		t.Fatalf("write manifest: %v", err)
	}
	mustTouch(mergeManifestFileName + mergeManifestTempFileSuffix)

	db := &DB{opt: Options{Dir: dir}}
	if err := db.recoverMergeManifest(); err != nil {
		t.Fatalf("recoverMergeManifest: %v", err)
	}

	for _, name := range []string{"0.dat", mergeManifestFileName, mergeManifestFileName + mergeManifestTempFileSuffix} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Errorf("%s should be removed, stat err = %v", name, err)
		}
	}
}

func TestRecoverMergeManifestClosesCachedFds(t *testing.T) {
	dir := t.TempDir()

	dataPath := filepath.Join(dir, "0.dat")
	if err := os.WriteFile(dataPath, []byte("x"), 0o644); err != nil {
		t.Fatalf("write data file: %v", err)
	}

	db := &DB{opt: Options{Dir: dir}, fm: NewFileManager(FileIO, 8, 0.5, 4*1024)}
	t.Cleanup(func() { _ = db.fm.Close() })
	if _, err := db.fm.GetDataFile(dataPath, 4*1024); err != nil {
		t.Fatalf("open data file through the fd cache: %v", err)
	}
	if _, ok := db.fm.fdm.Cache[dataPath]; !ok {
		t.Fatalf("fd for %s should be cached", dataPath)
	}

	manifest := &mergeManifest{
		Status:            manifestStatusCommitted,
		PendingOldFileIDs: []int64{0},
	}
	if _, err := writeMergeManifest(dir, manifest); err != nil {
		t.Fatalf("write manifest: %v", err)
	}

	if err := db.recoverMergeManifest(); err != nil {
		t.Fatalf("recoverMergeManifest: %v", err)
	}

	if _, ok := db.fm.fdm.Cache[dataPath]; ok {
		t.Errorf("cached fd for the removed file %s should have been closed", dataPath)
	}
}

func TestRecoverMergeManifestRemovesOrphanTmpWithoutManifest(t *testing.T) {
	dir := t.TempDir()

	tmpPath := filepath.Join(dir, mergeManifestFileName+mergeManifestTempFileSuffix)
	if err := os.WriteFile(tmpPath, []byte("partial"), 0o644); err != nil {
		t.Fatalf("write manifest tmp: %v", err)
	}

	db := &DB{opt: Options{Dir: dir}}
	if err := db.recoverMergeManifest(); err != nil {
		t.Fatalf("recoverMergeManifest: %v", err)
	}

	if _, err := os.Stat(tmpPath); !os.IsNotExist(err) {
		t.Errorf("orphan manifest temp file should be removed, stat err = %v", err)
	}
}
