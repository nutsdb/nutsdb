package nutsdb

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

const (
	mergeDurabilityBucket = "durability"
	mergeDurabilityKeys   = 120
)

// mergeDurabilityHooks records every durability step of a merge V2 run and can
// fail one of them, so that the crash-consistency barrier can be asserted.
type mergeDurabilityHooks struct {
	mu     sync.Mutex
	events []string

	// hookErr, when set, is consulted by every hook with the event it just
	// recorded and the full history; returning an error makes that hook fail.
	hookErr func(event string, events []string) error
}

func (h *mergeDurabilityHooks) record(event string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.events = append(h.events, event)
	if h.hookErr != nil {
		return h.hookErr(event, h.events)
	}
	return nil
}

func (h *mergeDurabilityHooks) snapshot() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.events...)
}

// previousEvent returns the event recorded right before the last one.
func previousEvent(events []string) string {
	if len(events) < 2 {
		return ""
	}
	return events[len(events)-2]
}

func manifestStatusOf(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return "unknown"
	}
	var manifest mergeManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return "unknown"
	}
	return string(manifest.Status)
}

type recordingMergeHintWriter struct {
	inner hintWriter
	hooks *mergeDurabilityHooks
	name  string
}

func (w *recordingMergeHintWriter) Write(entry *HintEntry) error { return w.inner.Write(entry) }

func (w *recordingMergeHintWriter) Sync() error {
	if err := w.hooks.record("hint-sync:" + w.name); err != nil {
		return err
	}
	return w.inner.Sync()
}

func (w *recordingMergeHintWriter) Close() error { return w.inner.Close() }

// installMergeDurabilityHooks replaces the merge durability hooks with
// recording ones for the duration of the test.
func installMergeDurabilityHooks(t *testing.T) *mergeDurabilityHooks {
	t.Helper()
	h := &mergeDurabilityHooks{}

	origSyncFile := mergeSyncFile
	origSyncDir := mergeSyncDir
	origRename := mergeRenameFile
	origRemove := mergeRemoveFile
	origDataSync := mergeSyncDataFile
	origHintWriter := mergeNewHintWriter

	mergeSyncFile = func(f *os.File) error {
		if err := h.record("manifest-sync:" + manifestStatusOf(f.Name())); err != nil {
			return err
		}
		return origSyncFile(f)
	}
	mergeSyncDir = func(dir string) error {
		if err := h.record("dir-sync"); err != nil {
			return err
		}
		return origSyncDir(dir)
	}
	mergeRenameFile = func(oldPath, newPath string) error {
		if err := h.record("manifest-rename:" + manifestStatusOf(oldPath)); err != nil {
			return err
		}
		return origRename(oldPath, newPath)
	}
	mergeRemoveFile = func(path string) error {
		if err := h.record("remove:" + filepath.Base(path)); err != nil {
			return err
		}
		return origRemove(path)
	}
	mergeSyncDataFile = func(f *DataFile) error {
		if err := h.record("output-sync:" + filepath.Base(f.path)); err != nil {
			return err
		}
		return origDataSync(f)
	}
	mergeNewHintWriter = func(path string) (hintWriter, error) {
		writer, err := origHintWriter(path)
		if err != nil {
			return nil, err
		}
		return &recordingMergeHintWriter{inner: writer, hooks: h, name: filepath.Base(path)}, nil
	}

	t.Cleanup(func() {
		mergeSyncFile = origSyncFile
		mergeSyncDir = origSyncDir
		mergeRenameFile = origRename
		mergeRemoveFile = origRemove
		mergeSyncDataFile = origDataSync
		mergeNewHintWriter = origHintWriter
	})

	return h
}

// eventIndexes returns the positions of the events matching match.
func eventIndexes(events []string, match func(string) bool) []int {
	var indexes []int
	for i, event := range events {
		if match(event) {
			indexes = append(indexes, i)
		}
	}
	return indexes
}

func isDirSyncEvent(event string) bool { return event == "dir-sync" }

func isRemoveEvent(event string) bool { return strings.HasPrefix(event, "remove:") }

func isOldDataFileRemoveEvent(event string) bool {
	if !strings.HasPrefix(event, "remove:") {
		return false
	}
	name := strings.TrimPrefix(event, "remove:")
	return strings.HasSuffix(name, DataSuffix) && !strings.HasPrefix(name, mergeFilePrefix())
}

// distinctEventNames returns the distinct suffixes of the events with prefix.
func distinctEventNames(events []string, prefix string) map[string]struct{} {
	names := make(map[string]struct{})
	for _, event := range events {
		if strings.HasPrefix(event, prefix) {
			names[strings.TrimPrefix(event, prefix)] = struct{}{}
		}
	}
	return names
}

// requireDirSyncBeforeManifestRemoval checks that the removals recorded before
// the manifest removal are made durable by a dir sync that precedes it, and
// that removing the manifest is followed by a dir sync as well.
func requireDirSyncBeforeManifestRemoval(t *testing.T, events []string) {
	t.Helper()

	manifestRemovals := eventIndexes(events, func(event string) bool {
		return event == "remove:"+mergeManifestFileName
	})
	require.Lenf(t, manifestRemovals, 1, "expected exactly one manifest removal in %v", events)
	manifestIdx := manifestRemovals[0]

	lastRemove := -1
	for i, event := range events {
		if i >= manifestIdx {
			break
		}
		if isRemoveEvent(event) {
			lastRemove = i
		}
	}
	require.GreaterOrEqualf(t, lastRemove, 0, "expected file removals before the manifest removal in %v", events)
	require.Less(t, lastRemove, manifestIdx)

	between := 0
	for _, i := range eventIndexes(events, isDirSyncEvent) {
		if i > lastRemove && i < manifestIdx {
			between++
		}
	}
	require.Equalf(t, 1, between, "the removals must be made durable before the manifest is removed: %v", events)
	require.Less(t, manifestIdx+1, len(events), "removing the manifest must be followed by a dir sync: %v", events)
	require.Equal(t, "dir-sync", events[manifestIdx+1])
}

func mergeDurabilityOptions(dir string, customize ...func(*Options)) Options {
	opts := DefaultOptions
	opts.Dir = dir
	opts.SegmentSize = 8 * 1024
	opts.EnableMergeV2 = true
	opts.EnableHintFile = true
	opts.RWMode = FileIO
	for _, apply := range customize {
		apply(&opts)
	}
	return opts
}

func openMergeDurabilityDB(t *testing.T, dir string, customize ...func(*Options)) *DB {
	t.Helper()

	db, err := Open(mergeDurabilityOptions(dir, customize...))
	require.NoError(t, err)
	// A failed assertion must not leave descriptors open: Windows then fails
	// to remove the temporary directory of the test.
	t.Cleanup(func() {
		if !db.IsClose() {
			_ = db.Close()
		}
	})
	require.NoError(t, db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, mergeDurabilityBucket)
	}))

	fillUntilMultipleFiles(t, db, func() {
		for i := 0; i < mergeDurabilityKeys; i++ {
			key := []byte(fmt.Sprintf("durability-key-%03d", i))
			value := bytes.Repeat([]byte("v"), 100)
			require.NoError(t, db.Update(func(tx *Tx) error {
				return tx.Put(mergeDurabilityBucket, key, value, Persistent)
			}))
		}
	})

	return db
}

func reopenMergeDurabilityDB(t *testing.T, dir string, customize ...func(*Options)) *DB {
	t.Helper()
	db, err := Open(mergeDurabilityOptions(dir, customize...))
	require.NoError(t, err)
	return db
}

func requireAllMergeDurabilityKeys(t *testing.T, db *DB) {
	t.Helper()
	require.NoError(t, db.View(func(tx *Tx) error {
		for i := 0; i < mergeDurabilityKeys; i++ {
			got, err := tx.Get(mergeDurabilityBucket, []byte(fmt.Sprintf("durability-key-%03d", i)))
			require.NoError(t, err)
			require.Equal(t, bytes.Repeat([]byte("v"), 100), got)
		}
		return nil
	}))
}

func requireNoMergeOutputs(t *testing.T, dir string) {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(dir, "merge_*"))
	require.NoError(t, err)
	require.Empty(t, matches, "merge outputs must be cleaned up after an aborted merge")

	for _, name := range []string{mergeManifestFileName, mergeManifestFileName + mergeManifestTempFileSuffix} {
		_, err := os.Stat(filepath.Join(dir, name))
		require.Truef(t, os.IsNotExist(err), "%s must not remain after an aborted merge", name)
	}
}

func requireMergeOutputs(t *testing.T, dir string) {
	t.Helper()
	for _, pattern := range []string{"merge_*.dat", "merge_*.hint"} {
		matches, err := filepath.Glob(filepath.Join(dir, pattern))
		require.NoError(t, err)
		require.NotEmptyf(t, matches, "%s must survive a committed merge", pattern)
	}
}

// TestMergeV2DurabilityBarrierOrder pins the order of the durability steps of
// a full merge: every output is synced and their directory entries made durable
// before the manifest says committed, the manifest itself is fsynced before it
// is renamed, the old files are unlinked only after the committed manifest is
// durable, and those unlinks are durable before the manifest is removed.
func TestMergeV2DurabilityBarrierOrder(t *testing.T) {
	dir := t.TempDir()
	db := openMergeDurabilityDB(t, dir)
	hooks := installMergeDurabilityHooks(t)

	require.NoError(t, db.mergeV2())
	require.NoError(t, db.Close())

	events := hooks.snapshot()

	outputSyncs := eventIndexes(events, func(event string) bool { return strings.HasPrefix(event, "output-sync:") })
	hintSyncs := eventIndexes(events, func(event string) bool { return strings.HasPrefix(event, "hint-sync:") })
	dirSyncs := eventIndexes(events, isDirSyncEvent)
	committedSyncs := eventIndexes(events, func(event string) bool { return event == "manifest-sync:committed" })
	committedRenames := eventIndexes(events, func(event string) bool { return event == "manifest-rename:committed" })
	writingRenames := eventIndexes(events, func(event string) bool { return event == "manifest-rename:writing" })

	require.Len(t, writingRenames, 1, "the writing manifest must be published exactly once")
	require.Len(t, committedSyncs, 1, "the committed manifest must be synced exactly once")
	require.Len(t, committedRenames, 1, "the committed manifest must be renamed exactly once")
	committedSyncIdx := committedSyncs[0]
	committedRenameIdx := committedRenames[0]

	// The barrier must be exercised across several outputs and several old files.
	require.GreaterOrEqualf(t, len(distinctEventNames(events, "output-sync:")), 2,
		"expected at least two synced merge outputs in %v", events)
	require.GreaterOrEqual(t, len(outputSyncs), 2)
	require.GreaterOrEqual(t, len(hintSyncs), 2)

	require.NotEmpty(t, outputSyncs)
	require.NotEmpty(t, hintSyncs)
	firstOutputSync := outputSyncs[0]
	if hintSyncs[0] < firstOutputSync {
		firstOutputSync = hintSyncs[0]
	}
	lastOutputSync := outputSyncs[len(outputSyncs)-1]
	if hintSyncs[len(hintSyncs)-1] > lastOutputSync {
		lastOutputSync = hintSyncs[len(hintSyncs)-1]
	}

	// No dir sync may land between two output syncs: every output must be
	// synced before the directory is synced for the committed manifest.
	for _, i := range dirSyncs {
		require.Falsef(t, i > firstOutputSync && i < lastOutputSync,
			"dir sync at %d happens while outputs are still being synced: %v", i, events)
	}

	// The finalizeOutputs dir sync sits between the last output sync and the
	// committed manifest sync, and it is the only one in that window.
	finalizeDirSyncs := 0
	for _, i := range dirSyncs {
		if i > lastOutputSync && i < committedSyncIdx {
			finalizeDirSyncs++
		}
	}
	require.Equalf(t, 1, finalizeDirSyncs,
		"exactly one dir sync must make the merge outputs durable before the committed manifest: %v", events)

	require.Less(t, committedSyncIdx, committedRenameIdx)
	require.Less(t, committedRenameIdx+1, len(events), "the committed rename must be followed by a dir sync: %v", events)
	require.Equal(t, "dir-sync", events[committedRenameIdx+1], "the committed rename must be made durable")

	// Old files are unlinked only after the committed manifest is durable.
	oldRemoves := eventIndexes(events, isOldDataFileRemoveEvent)
	require.GreaterOrEqualf(t, len(distinctEventNames(events, "remove:")), 2,
		"expected at least two removed files in %v", events)
	require.GreaterOrEqualf(t, len(oldRemoves), 2, "expected at least two old data files to be removed in %v", events)
	require.Greaterf(t, oldRemoves[0], committedRenameIdx+1,
		"old files must not be removed before the committed manifest is durable: %v", events)

	requireDirSyncBeforeManifestRemoval(t, events)
}

// TestMergeV2FinalizeOutputsDirSyncFailureAborts covers a power loss before
// the merge outputs are durable in the directory: the merge must roll back
// completely and keep the old files.
func TestMergeV2FinalizeOutputsDirSyncFailureAborts(t *testing.T) {
	dir := t.TempDir()
	db := openMergeDurabilityDB(t, dir)
	hooks := installMergeDurabilityHooks(t)

	errInjected := errors.New("injected output dir sync failure")
	hooks.hookErr = func(event string, events []string) error {
		if event != "dir-sync" {
			return nil
		}
		if prev := previousEvent(events); strings.HasPrefix(prev, "output-sync:") || strings.HasPrefix(prev, "hint-sync:") {
			return errInjected
		}
		return nil
	}

	err := db.mergeV2()
	require.ErrorIs(t, err, errInjected)
	hooks.hookErr = nil

	requireNoMergeOutputs(t, dir)
	requireAllMergeDurabilityKeys(t, db)
	require.NoError(t, db.Close())

	reopened, err := Open(mergeDurabilityOptions(dir))
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()
	requireAllMergeDurabilityKeys(t, reopened)
}

// TestMergeV2CommittedManifestSyncFailureAborts covers a failure while fsyncing
// the committed manifest tmp file: nothing was published yet, so the merge
// rolls back and the old files stay untouched.
func TestMergeV2CommittedManifestSyncFailureAborts(t *testing.T) {
	dir := t.TempDir()
	db := openMergeDurabilityDB(t, dir)
	hooks := installMergeDurabilityHooks(t)

	errInjected := errors.New("injected committed manifest sync failure")
	hooks.hookErr = func(event string, events []string) error {
		if event == "manifest-sync:committed" {
			return errInjected
		}
		return nil
	}

	err := db.mergeV2()
	require.ErrorIs(t, err, errInjected)
	hooks.hookErr = nil

	requireNoMergeOutputs(t, dir)
	requireAllMergeDurabilityKeys(t, db)
	require.NoError(t, db.Close())

	reopened, err := Open(mergeDurabilityOptions(dir))
	require.NoError(t, err)
	defer func() { _ = reopened.Close() }()
	requireAllMergeDurabilityKeys(t, reopened)
}

// TestMergeV2DirSyncFailureAfterCommittedRename covers a failure right after
// the committed manifest was renamed onto disk. The merge must not roll back,
// and the indexes must already point at the merge files: recovery deletes the
// old files, which can happen while this process is still running.
func TestMergeV2DirSyncFailureAfterCommittedRename(t *testing.T) {
	cases := []struct {
		name      string
		customize func(*Options)
	}{
		{name: "default"},
		{name: "hint-key-and-ram-idx", customize: func(opts *Options) {
			opts.EntryIdxMode = HintKeyAndRAMIdxMode
			opts.HintKeyAndRAMIdxCacheSize = 0
		}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			var customize []func(*Options)
			if tc.customize != nil {
				customize = append(customize, tc.customize)
			}
			db := openMergeDurabilityDB(t, dir, customize...)
			hooks := installMergeDurabilityHooks(t)

			errInjected := errors.New("injected dir sync failure after committed rename")
			hooks.hookErr = func(event string, events []string) error {
				if event == "dir-sync" && previousEvent(events) == "manifest-rename:committed" {
					return errInjected
				}
				return nil
			}

			err := db.mergeV2()
			require.ErrorIs(t, err, errInjected)
			hooks.hookErr = nil

			manifest, err := loadMergeManifest(dir)
			require.NoError(t, err)
			require.NotNil(t, manifest, "the committed manifest must not be removed")
			require.Equal(t, manifestStatusCommitted, manifest.Status)

			requireMergeOutputs(t, dir)
			var oldPaths []string
			for _, fid := range manifest.PendingOldFileIDs {
				if IsMergeFile(fid) {
					continue
				}
				path := getDataPath(fid, dir)
				_, err := os.Stat(path)
				require.NoErrorf(t, err, "old data file %d must not be deleted before the manifest is durable", fid)
				oldPaths = append(oldPaths, path)
			}
			require.NotEmpty(t, oldPaths)

			// Recovery runs against the committed manifest while the database
			// stays live: the old files go away, so any index entry still
			// pointing at them would fail to read. The cached descriptors of
			// the old files are closed first, as cleanupOldFiles does, because
			// Windows refuses to unlink a file that is still open.
			for _, path := range oldPaths {
				require.NoError(t, db.fm.fdm.CloseByPath(path))
			}
			require.NoError(t, db.recoverMergeManifest())
			for _, path := range oldPaths {
				require.NoFileExists(t, path)
			}
			requireAllMergeDurabilityKeys(t, db)

			require.NoError(t, db.Close())

			reopened := reopenMergeDurabilityDB(t, dir, customize...)
			defer func() { _ = reopened.Close() }()
			requireAllMergeDurabilityKeys(t, reopened)
		})
	}
}

// TestRecoverMergeManifestSyncsDirBeforeManifestRemoval checks that recovery
// makes the file removals durable before it removes the manifest it acted on.
func TestRecoverMergeManifestSyncsDirBeforeManifestRemoval(t *testing.T) {
	t.Run("writing", func(t *testing.T) {
		dir := t.TempDir()
		for _, name := range []string{"merge_0.dat", "merge_0.hint", "merge_1.dat", "merge_1.hint"} {
			require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644))
		}
		manifest := &mergeManifest{
			Status:            manifestStatusWriting,
			MergeSeqMax:       0,
			PendingOldFileIDs: []int64{GetMergeFileID(0), 0},
		}
		_, err := writeMergeManifest(dir, manifest)
		require.NoError(t, err)

		hooks := installMergeDurabilityHooks(t)
		db := &DB{opt: Options{Dir: dir}}
		require.NoError(t, db.recoverMergeManifest())

		events := hooks.snapshot()
		require.GreaterOrEqual(t, len(eventIndexes(events, isRemoveEvent)), 2, "stale merge files must be purged: %v", events)
		requireDirSyncBeforeManifestRemoval(t, events)
	})

	t.Run("committed", func(t *testing.T) {
		dir := t.TempDir()
		for _, name := range []string{"0.dat", "0.hint", "1.dat", "1.hint"} {
			require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte("x"), 0o644))
		}
		manifest := &mergeManifest{
			Status:            manifestStatusCommitted,
			PendingOldFileIDs: []int64{0, 1},
		}
		_, err := writeMergeManifest(dir, manifest)
		require.NoError(t, err)

		hooks := installMergeDurabilityHooks(t)
		db := &DB{opt: Options{Dir: dir}}
		require.NoError(t, db.recoverMergeManifest())

		events := hooks.snapshot()
		require.GreaterOrEqual(t, len(eventIndexes(events, isOldDataFileRemoveEvent)), 2, "old data files must be removed: %v", events)
		requireDirSyncBeforeManifestRemoval(t, events)
	})
}

func TestWriteMergeManifestDurability(t *testing.T) {
	dir := t.TempDir()
	hooks := installMergeDurabilityHooks(t)

	renamed, err := writeMergeManifest(dir, &mergeManifest{Status: manifestStatusCommitted})
	require.NoError(t, err)
	require.True(t, renamed)
	require.Equal(t, []string{"manifest-sync:committed", "manifest-rename:committed", "dir-sync"}, hooks.snapshot())

	// A failing tmp sync publishes nothing and leaves no tmp file behind.
	errInjected := errors.New("injected manifest sync failure")
	hooks.hookErr = func(event string, events []string) error {
		if strings.HasPrefix(event, "manifest-sync:") {
			return errInjected
		}
		return nil
	}
	renamed, err = writeMergeManifest(dir, &mergeManifest{Status: manifestStatusWriting})
	require.ErrorIs(t, err, errInjected)
	require.False(t, renamed)
	_, statErr := os.Stat(filepath.Join(dir, mergeManifestFileName+mergeManifestTempFileSuffix))
	require.True(t, os.IsNotExist(statErr), "manifest tmp must be cleaned up")

	// A failing dir sync happens after the rename: the manifest is published.
	hooks.hookErr = func(event string, events []string) error {
		if event == "dir-sync" {
			return errInjected
		}
		return nil
	}
	renamed, err = writeMergeManifest(dir, &mergeManifest{Status: manifestStatusWriting})
	require.ErrorIs(t, err, errInjected)
	require.True(t, renamed)
	loaded, err := loadMergeManifest(dir)
	require.NoError(t, err)
	require.Equal(t, manifestStatusWriting, loaded.Status)
}

func TestRemoveMergeManifestSyncsDir(t *testing.T) {
	dir := t.TempDir()
	_, err := writeMergeManifest(dir, &mergeManifest{Status: manifestStatusWriting})
	require.NoError(t, err)

	hooks := installMergeDurabilityHooks(t)
	require.NoError(t, removeMergeManifest(dir))
	require.Equal(t, []string{"remove:" + mergeManifestFileName, "dir-sync"}, hooks.snapshot())

	errInjected := errors.New("injected dir sync failure")
	hooks.hookErr = func(event string, events []string) error {
		if event == "dir-sync" {
			return errInjected
		}
		return nil
	}
	require.ErrorIs(t, removeMergeManifest(dir), errInjected)
	require.NoFileExists(t, filepath.Join(dir, mergeManifestFileName))
}

// TestHintCollectorCloseSyncsHintFile documents that the hint output of a
// merge is fsynced when its collector is closed, which is what makes the hint
// files durable before the committed manifest is written.
func TestHintCollectorCloseSyncsHintFile(t *testing.T) {
	writer := &recordingHintWriter{}
	collector := NewHintCollector(1, writer, 8)
	require.NoError(t, collector.Add(&HintEntry{Key: []byte("k")}))
	require.NoError(t, collector.Close())
	require.GreaterOrEqual(t, writer.syncs, 1, "closing the hint collector must fsync the hint file")
}

// TestRecoverMergeManifestDirSyncFailuresKeepManifest checks that if syncing
// the directory after deleting files fails during recovery, the manifest stays
// on disk so a retry can finish the barrier.
func TestRecoverMergeManifestDirSyncFailuresKeepManifest(t *testing.T) {
	errInjected := errors.New("injected recovery dir sync failure")

	t.Run("writing", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "merge_1.dat"), []byte("x"), 0o644))
		_, err := writeMergeManifest(dir, &mergeManifest{
			Status:            manifestStatusWriting,
			PendingOldFileIDs: []int64{0},
		})
		require.NoError(t, err)

		hooks := installMergeDurabilityHooks(t)
		hooks.hookErr = func(event string, events []string) error {
			if event == "dir-sync" {
				return errInjected
			}
			return nil
		}

		db := &DB{opt: Options{Dir: dir}}
		require.ErrorIs(t, db.recoverMergeManifest(), errInjected)
		require.FileExists(t, filepath.Join(dir, mergeManifestFileName))
	})

	t.Run("committed", func(t *testing.T) {
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "0.dat"), []byte("x"), 0o644))
		_, err := writeMergeManifest(dir, &mergeManifest{
			Status:            manifestStatusCommitted,
			PendingOldFileIDs: []int64{0},
		})
		require.NoError(t, err)

		hooks := installMergeDurabilityHooks(t)
		hooks.hookErr = func(event string, events []string) error {
			if event == "dir-sync" {
				return errInjected
			}
			return nil
		}

		db := &DB{opt: Options{Dir: dir}}
		require.ErrorIs(t, db.recoverMergeManifest(), errInjected)
		require.FileExists(t, filepath.Join(dir, mergeManifestFileName))
	})
}

// TestMergeV2CleanupOldFilesDirSyncFailureKeepsManifest verifies that a dir-sync
// failure after unlinking old files stops cleanup before removing the manifest.
func TestMergeV2CleanupOldFilesDirSyncFailureKeepsManifest(t *testing.T) {
	dir := t.TempDir()
	db := openMergeDurabilityDB(t, dir)
	hooks := installMergeDurabilityHooks(t)

	errInjected := errors.New("injected cleanup dir sync failure")
	hooks.hookErr = func(event string, events []string) error {
		prev := previousEvent(events)
		if event == "dir-sync" && isRemoveEvent(prev) && prev != "remove:"+mergeManifestFileName {
			return errInjected
		}
		return nil
	}

	err := db.mergeV2()
	require.ErrorIs(t, err, errInjected)
	hooks.hookErr = nil

	require.FileExists(t, filepath.Join(dir, mergeManifestFileName))
	requireAllMergeDurabilityKeys(t, db)
	require.NoError(t, db.Close())

	reopened := reopenMergeDurabilityDB(t, dir)
	defer func() { _ = reopened.Close() }()
	require.NoFileExists(t, filepath.Join(dir, mergeManifestFileName))
	requireAllMergeDurabilityKeys(t, reopened)
}

// TestMergeV2AbortNoOpOnceCommitted verifies the defensive guard inside abort():
// once job.committed is true, abort must leave merge outputs and the manifest intact.
func TestMergeV2AbortNoOpOnceCommitted(t *testing.T) {
	dir := t.TempDir()
	dataPath := getMergeDataPath(dir, 0)
	hintPath := getMergeHintPath(dir, 0)
	require.NoError(t, os.WriteFile(dataPath, []byte("data"), 0o644))
	require.NoError(t, os.WriteFile(hintPath, []byte("hint"), 0o644))
	_, err := writeMergeManifest(dir, &mergeManifest{Status: manifestStatusCommitted})
	require.NoError(t, err)

	sentinel := errors.New("post-commit error")
	job := &mergeV2Job{
		db:        &DB{opt: Options{Dir: dir}},
		committed: true,
		outputs: []*mergeOutput{{
			seq:       0,
			dataPath:  dataPath,
			hintPath:  hintPath,
			finalized: true,
		}},
	}

	require.ErrorIs(t, job.abort(sentinel), sentinel)
	require.FileExists(t, dataPath)
	require.FileExists(t, hintPath)
	require.FileExists(t, filepath.Join(dir, mergeManifestFileName))
}

// TestMergeV2NewOutputHintWriterCreateFailureCleansDataFile checks that a hint
// writer creation failure propagates the error and removes the newly created
// merge data file.
func TestMergeV2NewOutputHintWriterCreateFailureCleansDataFile(t *testing.T) {
	dir := t.TempDir()

	// Exercise the default mergeNewHintWriter error branch directly.
	_, err := mergeNewHintWriter(filepath.Join(dir, "missing-subdir", "merge_0.hint"))
	require.Error(t, err)

	opts := mergeDurabilityOptions(dir)
	db, err := Open(opts)
	require.NoError(t, err)
	defer func() { _ = db.Close() }()

	origHintWriter := mergeNewHintWriter
	errInjected := errors.New("injected hint writer create failure")
	mergeNewHintWriter = func(path string) (hintWriter, error) {
		return nil, errInjected
	}
	t.Cleanup(func() { mergeNewHintWriter = origHintWriter })

	job := &mergeV2Job{db: db}
	out, err := job.newOutput()
	require.Nil(t, out)
	require.ErrorIs(t, err, errInjected)
	require.NoFileExists(t, getMergeDataPath(dir, 0))
}
