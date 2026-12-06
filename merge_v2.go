package nutsdb

import (
	"errors"
	"fmt"
	"hash"
	"hash/fnv"
	"io"
	"os"
	"sort"

	"github.com/nutsdb/nutsdb/internal/core"
	"github.com/nutsdb/nutsdb/internal/data"
	"github.com/nutsdb/nutsdb/internal/utils"
	"github.com/xujiajun/utils/strconv2"
)

// mergeV2Job manages the entire merge operation lifecycle.
//
// # Memory Efficiency Design
//
// The commit phase keeps only minimal per-entry metadata instead of retaining the
// rewritten entries themselves. In large-scale merges (e.g., 10GB+ of data), this
// design choice provides significant memory savings:
//
//   - Previous approach: ~145 bytes per entry (with staleness metadata)
//   - Current approach: ~66 bytes per entry (minimal metadata + source position)
//
// # Index Update Safety
//
// Each lookup entry remembers the source file ID and offset of the entry it was
// copied from. At commit time an index record is repointed to the merge file only
// when it still references that exact entry (see updateRecordLocationIfUnchanged).
// The comparison is on file position, not timestamp, so a concurrent update is
// never clobbered even when it carries an equal or older timestamp (same
// millisecond/second clock resolution, clock skew, or PutWithTimestamp).
//
// # Correctness Guarantee via Index Rebuild
//
// Stale entries (those updated concurrently during merge) may be written to hint files.
// This is safe because of the file ordering guarantee during index rebuild:
//
//  1. Merge files use negative FileIDs (starting from math.MinInt64)
//  2. Normal data files use positive FileIDs (starting from 0)
//  3. Index rebuild processes files in ascending FileID order
//  4. Therefore: merge files are always processed BEFORE normal files
//
// Example scenario:
//   - Merge begins: entry "foo" at File#3, timestamp=1000
//   - During merge: concurrent update writes "foo" to File#4, timestamp=2000
//   - Merge writes stale version to MergeFile#-9223372036854775808
//   - On restart/rebuild:
//     Step 1: Load MergeFile (fileID=-9223372036854775808) → index["foo"] = {ts:1000, stale}
//     Step 2: Load File#3 → skipped (merged away)
//     Step 3: Load File#4 → index["foo"] = {ts:2000, fresh} ✓ Overwrites stale value
//
// This design trades hint file size and rebuild time for dramatically reduced memory usage
// during merge operations, which is critical for Bitcask-based systems that already
// consume significant memory for in-memory indexes.
type mergeV2Job struct {
	db             *DB
	pending        []int64
	outputs        []*mergeOutput
	lookup         []*mergeLookupEntry
	manifest       *mergeManifest
	oldData        []string
	oldHints       []string
	outputSeqBase  int
	valueHasher    hash.Hash32
	onRewriteEntry func(*core.Entry)

	// Collection cut-point snapshot. List, set and sorted set operations such
	// as LPop, ZPopMin or SRem are not idempotent: replaying one against a
	// merge file that already omitted the entries it removed in-memory would
	// remove different, still-live entries. rewriteFile therefore filters
	// collection entries against their liveness at the moment the active file
	// was rotated (the cut point), so the operations replayed from the new
	// active file apply to exactly the state they originally applied to.
	// BTree entries are idempotent and stay guarded by the live index.
	hasCollectionSnapshot bool
	collectionLivePos     map[mergeFilePos]struct{}
	listLiveTTL           map[mergeListTTLKey]mergeListTTLVal

	// committed is set as soon as the committed manifest has been renamed onto
	// disk. From that point the merge must never be rolled back: recovery acts
	// on the committed manifest by deleting the old files, so removing the
	// merge files or the manifest would lose the data the manifest points at.
	committed bool
}

// mergeFilePos identifies an entry by its location in a data file.
type mergeFilePos struct {
	fid int64
	off uint64
}

// mergeListTTLKey identifies a list key for cut-point TTL tracking.
type mergeListTTLKey struct {
	bucketID core.BucketId
	key      string
}

// mergeListTTLVal is the TTL state of a list key at the merge cut point.
type mergeListTTLVal struct {
	ttl       uint32
	timestamp uint64
}

// mergeLookupEntry tracks minimal information needed to update indexes at commit time.
// origFileID and origDataPos identify the exact entry version that was rewritten, so the
// index is repointed only when it still references that version.
type mergeLookupEntry struct {
	hint         *HintEntry     // Hint entry containing key and location metadata
	origFileID   int64          // File ID of the entry that was rewritten
	origDataPos  uint64         // Offset of the rewritten entry in its source file
	valueHash    uint32         // Hash of the value for Set/SortedSet duplicate detection
	hasValueHash bool           // Indicates if valueHash is valid
	collector    *HintCollector // Hint file collector for writing hints
}

// mergeOutput represents a single merge output file with its associated hint file.
// Each merge operation may produce multiple output files to respect segment size limits.
type mergeOutput struct {
	seq       int            // Sequence number within this merge operation
	fileID    int64          // File ID (negative for merge files)
	dataFile  *DataFile      // Output data file handle
	collector *HintCollector // Hint file collector for this output
	dataPath  string         // Path to the data file
	hintPath  string         // Path to the hint file
	writeOff  int64          // Current write offset in the data file
	finalized bool           // Whether this output has been finalized
	closed    bool           // Whether this output has been closed
}

// mergeV2TestHookCommitted, when set by a test, runs right after the merge is
// committed. A non-nil error stops the merge there, as if the process had died.
var mergeV2TestHookCommitted func() error

// mergeV2TestHookEnteredWriting, when set by a test, runs right after the
// manifest has been written in the writing state. A non-nil error aborts the
// merge there.
var mergeV2TestHookEnteredWriting func() error

// mergeV2TestHookOnRewriteEntry, when set by a test, runs for each entry
// right before it is checked for cancellation and written during rewrite.
var mergeV2TestHookOnRewriteEntry func(*core.Entry)

func (job *mergeV2Job) checkCancelled() error {
	if job == nil || job.db == nil {
		return nil
	}
	if job.db.statusMgr != nil {
		if job.db.statusMgr.isClosingOrClosed() {
			return ErrDBClosed
		}
		if ctx := job.db.statusMgr.Context(); ctx != nil {
			select {
			case <-ctx.Done():
				return ErrDBClosed
			default:
			}
		}
	}
	if job.db.mergeWorker != nil {
		if ctx := job.db.mergeWorker.lifecycle.Context(); ctx != nil {
			select {
			case <-ctx.Done():
				return ErrDBClosed
			default:
			}
		}
	}
	return nil
}

// mergeV2 executes the complete merge operation using the V2 algorithm.
// This is the main entry point for the merge process, orchestrating all phases.
func (db *DB) mergeV2() error {
	job := &mergeV2Job{db: db}

	// Prepare merge job - validate state and enumerate files
	if err := job.prepare(); err != nil {
		return err
	}
	defer job.finish()

	// Enter writing state - prepare for merge operations
	if err := job.enterWritingState(); err != nil {
		return job.abort(err)
	}
	if mergeV2TestHookEnteredWriting != nil {
		if err := mergeV2TestHookEnteredWriting(); err != nil {
			return job.abort(err)
		}
	}

	// Rewrite phase - process all pending files and create merge outputs
	if err := job.rewrite(); err != nil {
		return job.abort(err)
	}

	// Write the hints of the rewritten entries to the merge hint files
	if err := job.writeHints(); err != nil {
		return job.abort(err)
	}

	// Finalize outputs - flush the hint files and sync the merge files. This
	// must happen before commit: once the manifest says committed, recovery
	// removes the old files and the merge files are all that is left.
	if err := job.finalizeOutputs(); err != nil {
		return job.abort(err)
	}

	// Commit phase - mark the merge committed and update indexes
	if err := job.commit(); err != nil {
		if job.committed {
			// The committed manifest is already on disk. Aborting here would
			// delete the merge files it points at while the old files are
			// still there, and recovery would then drop everything. Leave the
			// files alone and let recovery finish the merge on the next open.
			return err
		}
		return job.abort(err)
	}
	if mergeV2TestHookCommitted != nil {
		if err := mergeV2TestHookCommitted(); err != nil {
			return err
		}
	}

	// Clean up old files to reclaim disk space
	if err := job.cleanupOldFiles(); err != nil {
		return fmt.Errorf("cleanup old files: %w", err)
	}

	return nil
}

// prepare initializes the merge job by validating state, enumerating files, and setting up the database.
// It ensures the database is ready for merge and creates a new active file for ongoing writes.
func (job *mergeV2Job) prepare() error {
	job.db.mu.Lock()
	if err := job.checkCancelled(); err != nil {
		job.db.mu.Unlock()
		return err
	}

	// Note: Concurrent merge prevention is handled by mergeWorker.performMerge()
	// which sets the isMerging flag before calling this method

	// A previous merge may have been interrupted after its manifest was marked
	// committed, leaving old files behind while the database kept running.
	// Recover that state first: enumerating now would pick the stale old files
	// up again, and entering the writing state would overwrite the manifest
	// that records they must be removed, so an aborted merge would leave stale
	// positive FileIDs next to the newer merge files and replay them last.
	if err := job.db.recoverMergeManifest(); err != nil {
		job.db.mu.Unlock()
		return fmt.Errorf("failed to recover leftover merge manifest: %w", err)
	}

	// Enumerate all data files (both user and merge files)
	userIDs, mergeIDs, err := enumerateDataFileIDs(job.db.opt.Dir)
	if err != nil {
		job.db.mu.Unlock()
		return fmt.Errorf("failed to enumerate data file IDs: %w", err)
	}

	// Collect all pending files for merging
	job.pending = append(job.pending, userIDs...)
	job.pending = append(job.pending, mergeIDs...)

	// Determine next merge sequence number based on existing merge files
	maxSeq := -1
	for _, fid := range mergeIDs {
		seq := GetMergeSeq(fid)
		if seq > maxSeq {
			maxSeq = seq
		}
	}
	if maxSeq >= 0 {
		job.outputSeqBase = maxSeq + 1
	}

	// Skip merge if there are fewer than 2 files
	if len(job.pending) < 2 {
		job.db.mu.Unlock()
		return ErrDontNeedMerge
	}

	// Sort files by ID for consistent processing order
	sort.Slice(job.pending, func(i, j int) bool { return job.pending[i] < job.pending[j] })

	// Use the shared rotation path so directory metadata is synced and the
	// current active file remains usable if creating the next one fails.
	if err := job.db.rotateActiveFile(); err != nil {
		job.db.mu.Unlock()
		return fmt.Errorf("failed to rotate active file for merge: %w", err)
	}

	// Capture the collection indexes at the cut point, while the index still
	// reflects exactly the state of the sealed files. Concurrent collection
	// operations committed after this point land in the new active file and
	// must not hide the entries they removed from the rewrite.
	job.snapshotCollections()

	job.db.mu.Unlock()

	return nil
}

// snapshotCollections records the positions of every live list, set and sorted
// set entry that belongs to a pending file, plus the list TTL state, as of the
// merge cut point. The caller must hold db.mu.
func (job *mergeV2Job) snapshotCollections() {
	if job.db.Index == nil {
		return
	}

	pending := make(map[int64]struct{}, len(job.pending))
	for _, fid := range job.pending {
		pending[fid] = struct{}{}
	}

	job.collectionLivePos = make(map[mergeFilePos]struct{})
	job.listLiveTTL = make(map[mergeListTTLKey]mergeListTTLVal)
	now := job.db.nowMillis()

	recordPos := func(r *core.Record) {
		if r == nil {
			return
		}
		if _, ok := pending[r.FileID]; !ok {
			return
		}
		job.collectionLivePos[mergeFilePos{fid: r.FileID, off: r.DataPos}] = struct{}{}
	}

	for bucketID, list := range job.db.Index.List.Idx {
		for key, items := range list.Items {
			ttl, hasTTL := list.TTL[key]
			// Read-only expiry check: do not mutate the index while snapshotting.
			if hasTTL && data.IsListTTLExpired(ttl, list.TimeStamp[key], now) {
				continue
			}
			for _, r := range items.All() {
				recordPos(r)
			}
			if hasTTL {
				job.listLiveTTL[mergeListTTLKey{bucketID: bucketID, key: key}] = mergeListTTLVal{
					ttl:       ttl,
					timestamp: list.TimeStamp[key],
				}
			}
		}
	}

	for _, set := range job.db.Index.Set.Idx {
		for _, members := range set.M {
			for _, r := range members {
				recordPos(r)
			}
		}
	}

	for _, sortedSet := range job.db.Index.SortedSet.Idx {
		for _, sl := range sortedSet.M {
			for _, node := range sl.dict {
				if node == nil {
					continue
				}
				recordPos(node.record)
			}
		}
	}

	job.hasCollectionSnapshot = true
}

// isLiveAtCutPoint reports whether a collection entry was live when the merge
// started. The snapshot is immutable once prepare() returns, so no lock is
// needed. BTree entries must not use this check; they are idempotent and are
// validated against the live index instead.
func (job *mergeV2Job) isLiveAtCutPoint(entry *core.Entry, fid int64, off uint64) bool {
	if entry.Meta.Ds == DataStructureList && entry.Meta.Flag == DataExpireListFlag {
		v, ok := job.listLiveTTL[mergeListTTLKey{
			bucketID: entry.Meta.BucketId,
			key:      string(entry.Key),
		}]
		if !ok || v.timestamp != entry.Meta.Timestamp {
			return false
		}
		t, err := strconv2.StrToInt64(string(entry.Value))
		return err == nil && v.ttl == uint32(t)
	}

	_, ok := job.collectionLivePos[mergeFilePos{fid: fid, off: off}]
	return ok
}

// finish cleans up the merge job.
// Always called via defer to ensure cleanup even if merge fails.
// Note: The isMerging flag is managed by mergeWorker.performMerge()
func (job *mergeV2Job) finish() {
	// No-op: State is managed by mergeWorker
}

// enterWritingState initializes the merge job for writing entries.
// Creates the merge manifest and prepares necessary data structures.
func (job *mergeV2Job) enterWritingState() error {
	// Initialize lookup entries for tracking merged entries
	job.lookup = make([]*mergeLookupEntry, 0)

	// Create merge manifest to track merge progress
	job.manifest = &mergeManifest{
		Status:            manifestStatusWriting,
		MergeSeqMax:       -1,
		PendingOldFileIDs: append([]int64(nil), job.pending...),
	}

	// Initialize value hasher for Set/SortedSet duplicate detection
	if job.valueHasher == nil {
		job.valueHasher = fnv.New32a()
	}

	// Write initial manifest under db.mu so concurrent Backup/BackupTarGZ
	// cannot observe the temporary manifest file mid-rename.
	if job.db != nil {
		job.db.mu.Lock()
		defer job.db.mu.Unlock()
	}
	if err := job.checkCancelled(); err != nil {
		return err
	}
	if _, err := writeMergeManifest(job.db.opt.Dir, job.manifest); err != nil {
		return err
	}
	return nil
}

// rewrite processes all pending files and rewrites their valid entries to merge outputs.
// This is the main phase where data compaction happens.
func (job *mergeV2Job) rewrite() error {
	for _, fid := range job.pending {
		if err := job.checkCancelled(); err != nil {
			return err
		}
		if err := job.rewriteFile(fid); err != nil {
			return err
		}
	}

	// Only rewriteFile reads the cut-point snapshot; release it before the
	// hint/sync/commit phases so large collection indexes are not kept alive
	// longer than the rewrite needs them.
	job.collectionLivePos = nil
	job.listLiveTTL = nil

	return nil
}

// finalizeOutputs ensures all output files are properly closed and synced to disk.
// This must be called after all entries have been written.
func (job *mergeV2Job) finalizeOutputs() error {
	for _, out := range job.outputs {
		if err := job.checkCancelled(); err != nil {
			return err
		}
		if err := out.finalize(); err != nil {
			return err
		}
	}
	// The directory entries of the new merge files must be durable before the
	// manifest says committed: recovery deletes the old files as soon as it
	// sees a committed manifest, so a merge file whose name did not survive a
	// power loss would take the data with it.
	if err := mergeSyncDir(job.db.opt.Dir); err != nil {
		return fmt.Errorf("sync merge output dir: %w", err)
	}
	return nil
}

// writeHints adds the hint of every rewritten entry to the hint collector of
// its merge output. The collectors are flushed when the outputs are finalized.
// Note: We don't validate staleness here. If an entry was updated concurrently during merge,
// we'll write the stale version to the hint file. This is safe because during index rebuild,
// merge files (negative FileIDs) are processed before normal files (positive FileIDs), so
// newer values will overwrite stale ones. This tradeoff saves significant memory.
func (job *mergeV2Job) writeHints() error {
	for _, entry := range job.lookup {
		if err := job.checkCancelled(); err != nil {
			return err
		}
		if entry == nil {
			continue
		}
		if entry.collector != nil && entry.hint != nil {
			if err := entry.collector.Add(entry.hint); err != nil {
				return fmt.Errorf("failed to add hint to collector: %w", err)
			}
		}
	}
	return nil
}

// commit marks the merge committed in the manifest and then points the
// in-memory indexes at the merge files. The merge outputs must already be
// finalized: from the committed manifest on, recovery treats the old files as
// replaced. The indexes are repointed as soon as the committed manifest is
// renamed onto disk, so they never keep pointing at old files that recovery is
// allowed to delete.
func (job *mergeV2Job) commit() error {
	job.db.mu.Lock()
	defer job.db.mu.Unlock()

	if err := job.checkCancelled(); err != nil {
		return err
	}

	// Update merge manifest with completion status
	if len(job.outputs) == 0 {
		job.manifest.MergeSeqMax = -1
	} else {
		job.manifest.MergeSeqMax = job.outputs[len(job.outputs)-1].seq
	}
	job.manifest.Status = manifestStatusCommitted
	renamed, err := writeMergeManifest(job.db.opt.Dir, job.manifest)
	job.committed = renamed
	if !renamed {
		return err
	}

	// Update in-memory indexes (for current runtime correctness)
	// This ensures the database continues to work correctly after merge.
	// It runs even when the directory sync after the rename failed: the
	// committed manifest is on disk, so recovery may delete the old files
	// while this process is still running.
	for _, entry := range job.lookup {
		if entry == nil {
			continue
		}
		job.applyLookup(entry)
	}
	if err != nil {
		return err
	}

	// Prepare list of old files for cleanup
	job.oldData = job.oldData[:0]
	job.oldHints = job.oldHints[:0]
	for _, fid := range job.pending {
		job.oldData = append(job.oldData, getDataPath(fid, job.db.opt.Dir))
		job.oldHints = append(job.oldHints, getHintPath(fid, job.db.opt.Dir))
	}

	return nil
}

// cleanupOldFiles removes the old data and hint files that were merged, as well as the manifest file.
// This is called after a successful merge to reclaim disk space.
func (job *mergeV2Job) cleanupOldFiles() error {
	if job.db != nil {
		job.db.mu.Lock()
		defer job.db.mu.Unlock()
	}

	// Close and remove old data files
	for _, path := range job.oldData {
		if job.db != nil && job.db.fm != nil && job.db.fm.fdm != nil {
			_ = job.db.fm.fdm.CloseByPath(path)
		}
		if err := mergeRemoveFile(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	// Remove old hint files
	for _, path := range job.oldHints {
		if err := mergeRemoveFile(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	// The unlinks must be durable before the manifest goes away: a manifest
	// that is already gone while an old file is still there would let the old
	// data come back on the next open.
	if err := mergeSyncDir(job.db.opt.Dir); err != nil {
		return fmt.Errorf("sync dir after removing old files: %w", err)
	}
	// Remove the merge manifest file
	return removeMergeManifest(job.db.opt.Dir)
}

// abort cleans up all created files when a merge fails and returns the original error.
// It ensures no partial merge state is left behind and combines any cleanup errors.
func (job *mergeV2Job) abort(err error) error {
	if job.committed {
		// The committed manifest is already on disk: deleting the merge files
		// or the manifest now would lose both the old and the new data.
		return err
	}

	var errs []error

	// Close unfinalized output handles without flushing or syncing before deleting
	// them, then unlink outputs and manifest under db.mu so concurrent backups
	// do not observe transient partial removals.
	for _, out := range job.outputs {
		if out != nil {
			if closeErr := out.close(); closeErr != nil {
				errs = append(errs, fmt.Errorf("failed to close output %d: %w", out.seq, closeErr))
			}
		}
	}

	if job.db != nil {
		job.db.mu.Lock()
		defer job.db.mu.Unlock()
	}

	for _, out := range job.outputs {
		if out == nil {
			continue
		}
		if out.dataPath != "" {
			if removeErr := mergeRemoveFile(out.dataPath); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
				errs = append(errs, fmt.Errorf("failed to remove data file %s: %w", out.dataPath, removeErr))
			}
		}
		if out.hintPath != "" {
			if removeErr := mergeRemoveFile(out.hintPath); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
				errs = append(errs, fmt.Errorf("failed to remove hint file %s: %w", out.hintPath, removeErr))
			}
		}
	}

	// Clean up merge manifest file
	if manifestErr := removeMergeManifest(job.db.opt.Dir); manifestErr != nil {
		errs = append(errs, fmt.Errorf("failed to remove merge manifest: %w", manifestErr))
	}

	// If there are cleanup errors, add them to the original error
	if len(errs) > 0 {
		return fmt.Errorf("merge aborted with error: %w, cleanup errors: %v", err, errs)
	}

	return err
}

// rewriteFile processes a single data file during merge, rewriting valid entries to new merge files.
// It reads entries sequentially, filters out invalid/expired entries, and rewrites remaining entries.
func (job *mergeV2Job) rewriteFile(fid int64) error {
	path := getDataPath(fid, job.db.opt.Dir)
	fr, err := newFileRecovery(path, job.db.opt.BufferSizeOfRecovery)
	if err != nil {
		return fmt.Errorf("failed to create file recovery for %s: %w", path, err)
	}
	defer func() {
		_ = fr.release()
	}()

	off := int64(0)
	for off < fr.size {
		if err := job.checkCancelled(); err != nil {
			return err
		}

		entry, err := fr.readEntry(off)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, ErrIndexOutOfBound) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, core.ErrHeaderSizeOutOfBounds) {
				break
			}
			return fmt.Errorf("merge rewrite read entry at offset %d: %w", off, err)
		}
		if entry == nil {
			break
		}
		sz := entry.Size()

		// Validate entry size to prevent issues with invalid data
		if sz <= 0 {
			off++
			continue
		}

		entryOff := off
		off += sz

		// Skip filter entries
		if entry.IsFilter() {
			continue
		}
		// Skip expired entries
		if job.db.ttlService.IsExpired(entry.Meta.TTL, entry.Meta.Timestamp) {
			continue
		}

		// Check if entry is still pending merge (not overwritten by newer version).
		// Collections are checked against the cut-point snapshot: their operations
		// are not idempotent, so a concurrent pop/removal replayed from the new
		// active file must find the entries it removed in the merge file. BTree
		// entries are idempotent and keep checking the live index under the lock.
		var pending bool
		if job.hasCollectionSnapshot && !entry.IsBelongsToBTree() {
			pending = job.isLiveAtCutPoint(entry, fid, uint64(entryOff))
		} else {
			job.db.mu.RLock()
			pending = job.db.isPendingMergeEntry(entry, fid, uint64(entryOff))
			job.db.mu.RUnlock()
		}
		if !pending {
			continue
		}

		// Only the last entry of a transaction is written with the Committed
		// status, so the status can't tell whether an entry is live. Being
		// still referenced by the index can: it means the entry belongs to a
		// committed transaction. Mark the copy as committed so that it is
		// recovered on its own when the merge file is scanned without a
		// hint file.
		entry.Meta.Status = Committed

		// Allow custom processing of entries during rewrite
		if job.onRewriteEntry != nil {
			job.onRewriteEntry(entry)
		}
		if mergeV2TestHookOnRewriteEntry != nil {
			mergeV2TestHookOnRewriteEntry(entry)
		}

		if err := job.checkCancelled(); err != nil {
			return err
		}

		if err := job.writeEntry(entry, fid, uint64(entryOff)); err != nil {
			return fmt.Errorf("failed to write entry: %w", err)
		}
	}

	return nil
}

// writeEntry writes an entry to the appropriate merge output file and creates the corresponding hint entry.
// It also calculates value hashes for Set and SortedSet data structures to support duplicate detection.
// origFileID and origDataPos locate the source entry so that commit can repoint the index only if it
// still references that entry.
func (job *mergeV2Job) writeEntry(entry *core.Entry, origFileID int64, origDataPos uint64) error {
	if entry == nil {
		return fmt.Errorf("cannot write nil entry")
	}

	data := entry.Encode()
	if len(data) == 0 {
		return fmt.Errorf("encoded entry is empty")
	}

	// Get or create appropriate output file for this entry size
	out, err := job.ensureOutput(int64(len(data)))
	if err != nil {
		return fmt.Errorf("failed to ensure output: %w", err)
	}

	if out == nil {
		return fmt.Errorf("output is nil")
	}

	// Write the encoded entry data to the output file
	offset := out.writeOff
	n, err := out.dataFile.WriteAt(data, offset)
	if err != nil {
		return fmt.Errorf("failed to write data at offset %d: %w", offset, err)
	}
	if n != len(data) {
		return fmt.Errorf("short write at offset %d: wrote %d of %d bytes: %w", offset, n, len(data), io.ErrShortWrite)
	}
	out.writeOff += int64(n)

	// Create hint entry for fast index lookup
	hint := newHintEntryFromEntry(entry, out.fileID, uint64(offset))

	lookupEntry := &mergeLookupEntry{
		hint:        hint,
		origFileID:  origFileID,
		origDataPos: origDataPos,
		collector:   out.collector,
	}

	// For Set and SortedSet, compute value hash to handle duplicate detection
	if entry.Meta.Ds == DataStructureSet || entry.Meta.Ds == DataStructureSortedSet {
		h := job.valueHasher
		h.Reset()
		if _, err := h.Write(entry.Value); err != nil {
			return fmt.Errorf("failed to compute value hash: %w", err)
		}
		lookupEntry.valueHash = h.Sum32()
		lookupEntry.hasValueHash = true
	}

	// Store lookup entry for later index update during commit phase
	job.lookup = append(job.lookup, lookupEntry)

	return nil
}

// ensureOutput returns the appropriate output file for writing entries of the given size.
// If no output exists or the current output would exceed segment size, creates a new output.
func (job *mergeV2Job) ensureOutput(size int64) (*mergeOutput, error) {
	if size <= 0 {
		return nil, fmt.Errorf("invalid size: %d", size)
	}
	if size > job.db.opt.SegmentSize {
		return nil, fmt.Errorf("%w: entry size %d exceeds segment size %d", ErrDataSizeExceed, size, job.db.opt.SegmentSize)
	}

	// If no outputs exist yet, create the first one
	if len(job.outputs) == 0 {
		return job.newOutput()
	}

	// Get the current output file
	cur := job.outputs[len(job.outputs)-1]
	if cur == nil {
		return job.newOutput()
	}

	// Check if adding this entry would exceed the segment size limit
	if cur.writeOff+size > job.db.opt.SegmentSize {
		return job.newOutput()
	}

	return cur, nil
}

// newOutput creates a new merge output file with associated hint file collector.
// It generates unique file IDs using merge sequence numbers and cleans up any existing files.
func (job *mergeV2Job) newOutput() (*mergeOutput, error) {
	seq := job.outputSeqBase + len(job.outputs)
	fileID := GetMergeFileID(seq)
	dataPath := getMergeDataPath(job.db.opt.Dir, seq)
	hintPath := getMergeHintPath(job.db.opt.Dir, seq)

	// Clean up any existing files from previous failed merges
	if err := mergeRemoveFile(dataPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("failed to remove old data file %s: %w", dataPath, err)
	}
	if err := mergeRemoveFile(hintPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("failed to remove old hint file %s: %w", hintPath, err)
	}

	// Create the data file with merge-specific file ID
	dataFile, err := job.db.fm.GetDataFileByID(job.db.opt.Dir, fileID, job.db.opt.SegmentSize)
	if err != nil {
		return nil, fmt.Errorf("failed to get data file: %w", err)
	}

	// Create hint file writer and collector if hint files are enabled
	var collector *HintCollector
	if job.db.opt.EnableHintFile {
		hintWriter, err := mergeNewHintWriter(hintPath)
		if err != nil {
			// If hint writer creation fails, clean up the created data file
			_ = dataFile.Close()
			_ = mergeRemoveFile(dataPath)
			return nil, fmt.Errorf("failed to create hint writer: %w", err)
		}
		collector = NewHintCollector(fileID, hintWriter, DefaultHintCollectorFlushEvery)
	}

	out := &mergeOutput{
		seq:       seq,
		fileID:    fileID,
		dataFile:  dataFile,
		collector: collector,
		dataPath:  dataPath,
		hintPath:  hintPath,
	}
	job.outputs = append(job.outputs, out)
	return out, nil
}

// finalize properly closes and syncs the output files, ensuring data is persisted to disk.
// This method can be called multiple times safely (idempotent operation).
func (out *mergeOutput) finalize() error {
	if out.finalized {
		return nil
	}

	var errs []error

	// Close hint collector and flush any pending hints. HintCollector.Close
	// flushes and fsyncs the hint file before closing it, so the hints are
	// durable once this returns.
	if out.collector != nil {
		if err := out.collector.Close(); err != nil && !errors.Is(err, errHintCollectorClosed) {
			errs = append(errs, fmt.Errorf("failed to close hint collector: %w", err))
		}
	}

	// Sync data file to ensure all writes are persisted to disk
	if out.dataFile != nil {
		if err := mergeSyncDataFile(out.dataFile); err != nil {
			errs = append(errs, fmt.Errorf("failed to sync data file: %w", err))
		}
		// Close the data file
		if err := out.dataFile.Close(); err != nil {
			errs = append(errs, fmt.Errorf("failed to close data file: %w", err))
		}
	}

	// Mark as closed and finalized to prevent double-finalization or re-closing
	out.closed = true
	out.finalized = true

	// Return any errors that occurred during finalization
	if len(errs) > 0 {
		return fmt.Errorf("finalize errors: %v", errs)
	}

	return nil
}

// close releases output handles without flushing or syncing, used when aborting a merge.
func (out *mergeOutput) close() error {
	if out.closed || out.finalized {
		return nil
	}

	var errs []error

	if out.collector != nil {
		if err := out.collector.Abort(); err != nil {
			errs = append(errs, fmt.Errorf("failed to close hint collector: %w", err))
		}
	}

	if out.dataFile != nil {
		if err := out.dataFile.Close(); err != nil {
			errs = append(errs, fmt.Errorf("failed to close data file: %w", err))
		}
	}

	out.closed = true

	if len(errs) > 0 {
		return fmt.Errorf("close errors: %v", errs)
	}

	return nil
}

// updateRecordLocationIfUnchanged repoints a record at the merge copy of the entry it
// references. The record is updated only when it still points at the exact source entry
// that was rewritten; key, value, timestamp, TTL and size are identical between the two
// copies, so only the location changes. If the record has moved since the rewrite, a
// concurrent write replaced it and it must keep its newer location, no matter how the
// timestamps compare.
func updateRecordLocationIfUnchanged(record *core.Record, entry *mergeLookupEntry) bool {
	if record.FileID != entry.origFileID || record.DataPos != entry.origDataPos {
		return false
	}
	record.FileID = entry.hint.FileID
	record.DataPos = entry.hint.DataPos
	return true
}

// applyLookup updates in-memory indexes with the merged entry's new location.
// This ensures runtime correctness even if concurrent updates happened during merge.
// The function handles all supported data structures: BTree, Set, List, and SortedSet.
//
// A record is repointed only when it still references the exact entry that was rewritten.
// Concurrent writes during the merge replace the index record with one that has a newer
// location, and matching on that position (instead of comparing timestamps) keeps the
// newer entry intact even when its timestamp is equal to or older than the merged one.
func (job *mergeV2Job) applyLookup(entry *mergeLookupEntry) {
	if entry == nil || entry.hint == nil {
		return
	}

	hint := entry.hint
	bucketID := core.BucketId(hint.BucketId)

	switch hint.Ds {
	case DataStructureBTree:
		// Update BTree index with the new file location if the record is unchanged
		bt, exist := job.db.Index.BTree.exist(bucketID)
		if !exist {
			return
		}
		// FindForVerification avoids the TTL expiration side effects of Find
		// while commit holds db.mu; the position check below decides the update.
		record, ok := bt.FindForVerification(hint.Key)
		if !ok || record == nil {
			return
		}
		updateRecordLocationIfUnchanged(record, entry)

	case DataStructureSet:
		// Update Set index using value hash for duplicate detection
		setIdx, exist := job.db.Index.Set.exist(bucketID)
		if !exist {
			return
		}
		members, ok := setIdx.M[string(hint.Key)]
		if !ok {
			return
		}
		// Value hash is required for Set to identify the specific member
		if !entry.hasValueHash {
			return
		}
		record, ok := members[entry.valueHash]
		if !ok || record == nil {
			return
		}
		updateRecordLocationIfUnchanged(record, entry)

	case DataStructureList:
		// Update List index entries (only push operations are merged)
		if hint.Flag != DataLPushFlag && hint.Flag != DataRPushFlag {
			return
		}
		listIdx, exist := job.db.Index.List.exist(bucketID)
		if !exist {
			return
		}
		// Decode list key to extract user key and sequence number
		userKey, seq := decodeListKey(hint.Key)
		if userKey == nil {
			return
		}
		items, ok := listIdx.Items[string(userKey)]
		if !ok {
			return
		}
		// Find the specific list item by sequence number
		record, ok := items.Find(utils.ConvertUint64ToBigEndianBytes(seq))
		if !ok || record == nil {
			return
		}
		updateRecordLocationIfUnchanged(record, entry)

	case DataStructureSortedSet:
		// Update SortedSet index using both key and value hash
		sortedIdx, exist := job.db.Index.SortedSet.exist(bucketID)
		if !exist {
			return
		}
		// Extract member key from the encoded key
		key, _ := splitStringFloat64Str(string(hint.Key), SeparatorForZSetKey)
		if key == "" {
			return
		}
		sl, ok := sortedIdx.M[key]
		if !ok {
			return
		}
		// Value hash is required for SortedSet to identify the specific member
		if !entry.hasValueHash {
			return
		}
		node, ok := sl.dict[entry.valueHash]
		if !ok || node == nil {
			return
		}
		record := node.record
		if record == nil {
			return
		}
		updateRecordLocationIfUnchanged(record, entry)
	}
}
