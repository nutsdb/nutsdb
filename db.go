// Copyright 2019 The nutsdb Author. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package nutsdb

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/bwmarrin/snowflake"
	"github.com/gofrs/flock"
	"github.com/nutsdb/nutsdb/internal/core"
	"github.com/nutsdb/nutsdb/internal/data"
	"github.com/nutsdb/nutsdb/internal/fileio"
	"github.com/nutsdb/nutsdb/internal/ttl"
	"github.com/nutsdb/nutsdb/internal/utils"
	"github.com/xujiajun/utils/filesystem"
	"github.com/xujiajun/utils/strconv2"
)

// ScanNoLimit represents the data scan no limit flag
const ScanNoLimit int = -1
const KvWriteChCapacity = 1000
const FLockName = "nutsdb-flock"

type (
	// SnowflakeManager manages snowflake node initialization and caching
	SnowflakeManager struct {
		node    *snowflake.Node
		once    sync.Once
		nodeNum int64
	}

	// DB represents a collection of buckets that persist on disk.
	DB struct {
		opt                     Options // the database options
		Index                   *Index
		ActiveFile              *DataFile
		MaxFileID               int64
		mu                      sync.RWMutex
		KeyCount                int // total key number ,include expired, deleted, repeated.
		statusMgr               *StatusManager
		transactionMgr          *txManager
		mergeWorker             *mergeWorker
		fm                      *FileManager
		flock                   *flock.Flock
		commitBuffer            *bytes.Buffer
		writeCh                 chan *request
		ttlService              *ttl.Service
		RecordCount             int64 // current valid record count, exclude deleted, repeated
		bucketMgr               *BucketManager
		hintKeyAndRAMIdxModeLru *utils.LRUCache // lru cache for HintKeyAndRAMIdxMode
		snowflakeMgr            *SnowflakeManager
		watchMgr                *watchManager
	}
)

// NewSnowflakeManager creates a new SnowflakeManager with the given node number
func NewSnowflakeManager(nodeNum int64) *SnowflakeManager {
	return &SnowflakeManager{
		nodeNum: nodeNum,
	}
}

// GetNode returns the snowflake node, initializing it once.
// If initialization fails, it will fatal the program.
func (sm *SnowflakeManager) GetNode() *snowflake.Node {
	sm.once.Do(func() {
		var err error
		sm.node, err = snowflake.NewNode(sm.nodeNum)
		if err != nil {
			utils.GetLogger().Printf("Failed to initialize snowflake node with nodeNum=%d: %v", sm.nodeNum, err)
			panic(err)
		}
	})
	return sm.node
}

// open returns a newly initialized DB object.
func open(opt Options) (*DB, error) {
	db := &DB{
		MaxFileID:               0,
		opt:                     opt,
		KeyCount:                0,
		fm:                      NewFileManager(opt.RWMode, opt.MaxFdNumsInCache, opt.CleanFdsCacheThreshold, opt.SegmentSize),
		writeCh:                 make(chan *request, KvWriteChCapacity),
		hintKeyAndRAMIdxModeLru: utils.NewLruCache(opt.HintKeyAndRAMIdxCacheSize),
		snowflakeMgr:            NewSnowflakeManager(opt.NodeNum),
	}

	db.ttlService = ttl.NewService(ttl.NewRealClock(), opt.TTLConfig, db.handleExpiredKeys)

	db.Index = db.newIndex()

	db.commitBuffer = createNewBufferWithSize(int(db.opt.CommitBufferSize))

	if ok := filesystem.PathIsExist(db.opt.Dir); !ok {
		if err := os.MkdirAll(db.opt.Dir, os.ModePerm); err != nil {
			return nil, err
		}
	}

	fileLock := flock.New(filepath.Join(opt.Dir, FLockName))
	if ok, err := fileLock.TryLock(); err != nil {
		return nil, err
	} else if !ok {
		return nil, ErrDirLocked
	}

	db.flock = fileLock

	if bm, err := NewBucketManager(opt.Dir); err == nil {
		bm.syncEnable = opt.SyncEnable
		db.bucketMgr = bm
	} else {
		return nil, err
	}

	if err := db.rebuildBucketManager(); err != nil {
		return nil, fmt.Errorf("db.rebuildBucketManager err:%s", err)
	}

	if err := db.recoverMergeManifest(); err != nil {
		return nil, fmt.Errorf("recover merge manifest: %w", err)
	}

	if err := db.buildIndexes(); err != nil {
		if db.ActiveFile != nil && db.ActiveFile.rwManager != nil {
			_ = db.ActiveFile.rwManager.Release()
		}
		if db.fm != nil {
			_ = db.fm.Close()
		}
		if db.flock != nil && db.flock.Locked() {
			_ = db.flock.Unlock()
		}
		if db.bucketMgr != nil {
			_ = db.bucketMgr.Close()
		}
		return nil, fmt.Errorf("db.buildIndexes error: %s", err)
	}

	if db.opt.EnableWatch {
		db.watchMgr = NewWatchManager()
	}

	smConfig := DefaultStatusManagerConfig()
	smConfig.ShutdownTimeout = 30 * time.Second

	db.statusMgr = NewStatusManager(smConfig)

	db.transactionMgr = newTxManager(db, db.statusMgr)

	mergeConfig := MergeConfig{
		MergeInterval:   opt.MergeInterval,
		EnableAutoMerge: opt.MergeInterval > 0,
	}
	db.mergeWorker = newMergeWorker(db, db.statusMgr, mergeConfig)

	if err := db.statusMgr.RegisterComponent("TransactionManager", db.transactionMgr); err != nil {
		return nil, fmt.Errorf("failed to register TransactionManager: %w", err)
	}

	if err := db.statusMgr.RegisterComponent("MergeWorker", db.mergeWorker); err != nil {
		return nil, fmt.Errorf("failed to register MergeWorker: %w", err)
	}

	if err := db.statusMgr.RegisterComponent("TTLService", db.ttlService); err != nil {
		return nil, fmt.Errorf("failed to register TTLService: %w", err)
	}

	if db.watchMgr != nil {
		if err := db.statusMgr.RegisterComponent("WatchManager", db.watchMgr); err != nil {
			return nil, fmt.Errorf("failed to register WatchManager: %w", err)
		}
	}

	if err := db.statusMgr.Start(); err != nil {
		if db.flock != nil && db.flock.Locked() {
			_ = db.flock.Unlock()
		}
		return nil, fmt.Errorf("failed to start components: %w", err)
	}

	// Kick off doWrites goroutine so writes are processed asynchronously
	db.statusMgr.Add(1)
	go db.doWrites()

	return db, nil
}

// Open returns a newly initialized DB object with Option.
func Open(opt Options, opts ...Option) (*DB, error) {
	op := &opt
	for _, do := range opts {
		do(op)
	}
	return open(*op)
}

// Update executes a function within a managed read/write transaction.
func (db *DB) Update(fn func(tx *Tx) error) error {
	if fn == nil {
		return ErrFn
	}

	return db.managed(true, fn)
}

// View executes a function within a managed read-only transaction.
func (db *DB) View(fn func(tx *Tx) error) error {
	if fn == nil {
		return ErrFn
	}

	return db.managed(false, fn)
}

// Backup copies the database to file directory at the given dir.
func (db *DB) Backup(dir string) error {
	return db.View(func(tx *Tx) error {
		return copyDir(db.opt.Dir, dir, func(path string) bool {
			return filepath.Clean(path) == filepath.Join(filepath.Clean(db.opt.Dir), FLockName)
		})
	})
}

// BackupTarGZ Backup copy the database to writer.
func (db *DB) BackupTarGZ(w io.Writer) error {
	// The directory lock file is held open by this DB (and locked on Windows),
	// so it must not be archived; reading it fails with a lock error there.
	lockPath := filepath.Join(db.opt.Dir, FLockName)
	skipLock := func(path string) bool {
		return filepath.Clean(path) == filepath.Clean(lockPath)
	}
	return db.View(func(tx *Tx) error {
		return utils.TarGZCompress(w, db.opt.Dir, skipLock)
	})
}

// copyDir copies src recursively to dst, skipping files matched by skip.
func copyDir(src, dst string, skip func(path string) bool) error {
	srcInfo, err := os.Stat(src)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(dst, srcInfo.Mode()); err != nil {
		return err
	}
	return copyDirContents(src, dst, skip)
}

func copyDirContents(src, dst string, skip func(path string) bool) error {
	entries, err := os.ReadDir(src)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		srcPath := filepath.Join(src, entry.Name())
		if skip != nil && skip(srcPath) {
			continue
		}
		dstPath := filepath.Join(dst, entry.Name())
		info, err := entry.Info()
		if err != nil {
			return err
		}
		if info.IsDir() {
			if err := os.MkdirAll(dstPath, info.Mode()); err != nil {
				return err
			}
			if err := copyDirContents(srcPath, dstPath, skip); err != nil {
				return err
			}
			continue
		}

		source, err := os.Open(srcPath)
		if err != nil {
			return err
		}
		target, err := os.OpenFile(dstPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, info.Mode())
		if err != nil {
			_ = source.Close()
			return err
		}
		_, copyErr := io.Copy(target, source)
		sourceCloseErr := source.Close()
		targetCloseErr := target.Close()
		if copyErr != nil {
			return copyErr
		}
		if sourceCloseErr != nil {
			return sourceCloseErr
		}
		if targetCloseErr != nil {
			return targetCloseErr
		}
		if err := os.Chmod(dstPath, info.Mode()); err != nil {
			return err
		}
	}
	return nil
}

// Close releases all db resources.
func (db *DB) Close() error {
	if db.statusMgr.isClosed() {
		return ErrDBClosed
	}

	// Use StatusManager to shut down all registered components
	if err := db.statusMgr.Close(); err != nil {
		return err
	}

	// Release remaining resources
	err := db.release()
	if err != nil {
		return err
	}

	return nil
}

// release set all obj in the db instance to nil
func (db *DB) release() error {
	GCEnable := db.opt.GCWhenClose

	if db.ActiveFile != nil && db.ActiveFile.rwManager != nil {
		err := db.ActiveFile.rwManager.Release()
		if err != nil {
			return err
		}
	}

	db.ActiveFile = nil

	if db.fm != nil {
		err := db.fm.Close()
		if err != nil {
			return err
		}
	}

	// Close TTL service first to stop the scanner goroutine
	if db.ttlService != nil {
		if err := db.ttlService.Stop(5 * time.Second); err != nil {
			utils.GetLogger().Printf("TTLService stop error: %v", err)
		}
	}

	// Now safe to release Index as all background services are stopped
	db.Index = nil

	if db.flock != nil && db.flock.Locked() {
		err := db.flock.Unlock()
		if err != nil {
			return err
		}
	}

	db.fm = nil

	db.commitBuffer = nil

	if db.bucketMgr != nil {
		if err := db.bucketMgr.Close(); err != nil {
			return err
		}
	}

	if db.watchMgr != nil {
		if err := db.watchMgr.close(); err != nil {
			utils.GetLogger().Printf("watch manager closed already")
		}
	}

	if GCEnable {
		runtime.GC()
	}

	return nil
}

// rotateActiveFile seals the active data file and makes a new, empty data
// file the active one. The caller must hold db.mu.
func (db *DB) rotateActiveFile() error {
	if !db.opt.SyncEnable && db.opt.RWMode == MMap {
		if err := db.ActiveFile.rwManager.Sync(); err != nil {
			return fmt.Errorf("failed to sync active file: %w", err)
		}
	}

	nextFileID := db.MaxFileID + 1
	activeFile, err := db.fm.GetDataFile(getDataPath(nextFileID, db.opt.Dir), db.opt.SegmentSize)
	if err != nil {
		return err
	}
	if db.opt.SyncEnable {
		if err := syncDir(db.opt.Dir); err != nil {
			_ = activeFile.Release()
			return err
		}
	}
	if err := db.ActiveFile.rwManager.Release(); err != nil {
		_ = activeFile.Release()
		return err
	}

	db.MaxFileID = nextFileID
	db.ActiveFile = activeFile
	db.ActiveFile.fileID = nextFileID
	return nil
}

func (db *DB) getValueByRecord(record *core.Record) ([]byte, error) {
	if record == nil {
		return nil, ErrRecordIsNil
	}

	if record.Value != nil {
		return record.Value, nil
	}

	// firstly we find data in cache
	if db.getHintKeyAndRAMIdxCacheSize() > 0 {
		if value := db.hintKeyAndRAMIdxModeLru.Get(record); value != nil {
			return value.(*core.Entry).Value, nil
		}
	}

	dirPath := getDataPath(record.FileID, db.opt.Dir)
	df, err := db.fm.GetDataFileReadOnly(dirPath, db.opt.SegmentSize)
	if err != nil {
		return nil, err
	}
	defer func(rwManager fileio.RWManager) {
		err := rwManager.Release()
		if err != nil {
			return
		}
	}(df.rwManager)

	payloadSize := int64(len(record.Key)) + int64(record.ValueSize)
	item, err := df.ReadEntry(int(record.DataPos), payloadSize)
	if err != nil {
		return nil, fmt.Errorf("read err. pos %d, key %s, err %s", record.DataPos, record.Key, err)
	}

	// saved in cache
	if db.getHintKeyAndRAMIdxCacheSize() > 0 {
		item = db.useCachedHintEntry(record, item)
	}

	return item.Value, nil
}

// useCachedHintEntry inserts item when record is not cached.
// When record is already present, the cached entry is kept and item is dropped.
func (db *DB) useCachedHintEntry(record *core.Record, item *core.Entry) *core.Entry {
	actual, loaded := db.hintKeyAndRAMIdxModeLru.GetOrAdd(record, item)
	if loaded {
		return actual.(*core.Entry)
	}
	return item
}

func (db *DB) commitTransaction(tx *Tx) error {
	var err error
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic when committing tx, err is %+v", r)
		}
	}()

	tx.lock()
	err = tx.Commit()
	return err
}

func (db *DB) writeRequests(reqs []*request) error {
	var err error
	if len(reqs) == 0 {
		return nil
	}

	done := func(err error) {
		for _, r := range reqs {
			r.Err = err
			r.Wg.Done()
		}
	}

	for _, req := range reqs {
		tx := req.tx

		cerr := db.commitTransaction(tx)

		if cerr != nil {
			err = cerr
		}
	}

	done(err)
	return err
}

// MaxBatchCount returns max possible entries in batch
func (db *DB) getMaxBatchCount() int64 {
	return db.opt.MaxBatchCount
}

// MaxBatchSize returns max possible batch size
func (db *DB) getMaxBatchSize() int64 {
	return db.opt.MaxBatchSize
}

func (db *DB) getMaxWriteRecordCount() int64 {
	return db.opt.MaxWriteRecordCount
}

func (db *DB) getHintKeyAndRAMIdxCacheSize() int {
	return db.opt.HintKeyAndRAMIdxCacheSize
}

// getSnowflakeNode returns a cached snowflake node, creating it once if needed.
func (db *DB) getSnowflakeNode() *snowflake.Node {
	return db.snowflakeMgr.GetNode()
}

func (db *DB) doWrites() {
	defer db.statusMgr.Done()
	pendingCh := make(chan struct{}, 1)
	writeRequests := func(reqs []*request) {
		if err := db.writeRequests(reqs); err != nil {
			utils.GetLogger().Printf("writeRequests fail, err=%v", err)
			panic(err)
		}
		<-pendingCh
	}

	reqs := make([]*request, 0, 10)
	var r *request
	var ok bool
	ctx := db.statusMgr.Context()
	for {
		select {
		case <-ctx.Done():
			goto closedCase
		case r, ok = <-db.writeCh:
			if !ok {
				goto closedCase
			}
		}

		for {
			reqs = append(reqs, r)

			if len(reqs) >= 3*KvWriteChCapacity {
				pendingCh <- struct{}{} // blocking.
				goto writeCase
			}

			select {
			// Either push to pending, or continue to pick from writeCh.
			case <-ctx.Done():
				goto closedCase
			case r, ok = <-db.writeCh:
				if !ok {
					goto closedCase
				}
			case pendingCh <- struct{}{}:
				goto writeCase
			}
		}

	closedCase:
		// Drain pending requests and fail them, since we're shutting down.
		for {
			select {
			case r = <-db.writeCh:
				reqs = append(reqs, r)
			default:
				for _, req := range reqs {
					req.Err = ErrDBClosed
					req.Wg.Done()
				}
				return
			}
		}

	writeCase:
		go writeRequests(reqs)
		reqs = make([]*request, 0, 10)
	}
}

// setActiveFile sets the ActiveFile (DataFile object).
func (db *DB) setActiveFile() (err error) {
	activeFilePath := getDataPath(db.MaxFileID, db.opt.Dir)
	db.ActiveFile, err = db.fm.GetDataFile(activeFilePath, db.opt.SegmentSize)
	if err != nil {
		return
	}
	if db.opt.SyncEnable {
		if err = syncDir(db.opt.Dir); err != nil {
			return err
		}
	}

	db.ActiveFile.fileID = db.MaxFileID

	return nil
}

// syncDir fsyncs dir so that a newly created data file's name is durable.
// Windows cannot fsync a directory handle and persists directory entries itself.
func syncDir(dir string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer func() { _ = d.Close() }()
	if err := d.Sync(); err != nil && !errors.Is(err, syscall.EINVAL) {
		return err
	}
	return nil
}

// getMaxFileIDAndFileIds returns max fileId and fileIds.
func (db *DB) getMaxFileIDAndFileIDs() (maxFileID int64, dataFileIds []int64) {
	userIDs, mergeIDs, err := enumerateDataFileIDs(db.opt.Dir)
	if err != nil {
		return 0, nil
	}

	if len(userIDs) > 0 {
		maxFileID = userIDs[len(userIDs)-1]
	}

	dataFileIds = make([]int64, 0, len(userIDs)+len(mergeIDs))
	dataFileIds = append(dataFileIds, userIDs...)
	dataFileIds = append(dataFileIds, mergeIDs...)

	if len(dataFileIds) > 1 {
		sort.Slice(dataFileIds, func(i, j int) bool { return dataFileIds[i] < dataFileIds[j] })
	}

	if len(dataFileIds) == 0 {
		return maxFileID, nil
	}

	return maxFileID, dataFileIds
}

func (db *DB) parseDataFiles(dataFileIds []int64) (err error) {
	var (
		off      int64
		f        *fileRecovery
		fID      int64
		dataInTx core.DataInTx
	)

	parseDataInTx := func() error {
		for _, entry := range dataInTx.Es {
			// if this bucket is not existed in bucket manager right now
			// its because it already deleted in the feature WAL utils.GetLogger().
			// so we can just ignore here.
			bucketId := entry.Meta.BucketId
			if _, err := db.bucketMgr.GetBucketById(bucketId); errors.Is(err, ErrBucketNotExist) {
				continue
			}

			record := db.createRecordByModeWithFidAndOff(entry.Fid, uint64(entry.Off), &entry.Entry)

			if err := db.buildIdxes(record, &entry.Entry); err != nil && !isNothingToRemove(entry.Entry.Meta.Flag, err) {
				return err
			}

			db.KeyCount++

		}
		return nil
	}

	activeTailZeroStart := func(curOff int64) int64 {
		if dataInTx.TxId != 0 {
			for _, held := range dataInTx.Es {
				if held.Fid == fID {
					return held.Off
				}
			}
		}
		return curOff
	}

	readEntriesFromFile := func() error {
		for {
			entry, entryLen, err := f.readEntryWithSize(off)
			if err != nil {
				if fID == db.MaxFileID {
					isTornErr := errors.Is(err, io.EOF) ||
						errors.Is(err, io.ErrUnexpectedEOF) ||
						errors.Is(err, core.ErrHeaderSizeOutOfBounds) ||
						errors.Is(err, ErrIndexOutOfBound) ||
						errors.Is(err, ErrEntryZero)
					if !isTornErr && errors.Is(err, ErrCrc) {
						tailAfter, probeErr := f.isTornTailAfter(off + entryLen)
						if probeErr != nil {
							_ = f.release()
							return probeErr
						}
						if !tailAfter {
							_ = f.release()
							return err
						}
						isTornErr = true
					}
					if isTornErr {
						zeroFrom := activeTailZeroStart(off)
						if clearErr := f.zeroTail(zeroFrom); clearErr != nil {
							_ = f.release()
							return clearErr
						}
						dataInTx.Reset()
						off = zeroFrom
						_ = f.release()
						break
					}
				}
				// whatever which logic branch it will choose, we will release the fd.
				_ = f.release()
				if errors.Is(err, io.EOF) || errors.Is(err, ErrIndexOutOfBound) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, ErrEntryZero) || errors.Is(err, core.ErrHeaderSizeOutOfBounds) {
					break
				}
				if off >= db.opt.SegmentSize {
					break
				}

				return err
			}

			if entry == nil {
				if fID == db.MaxFileID && dataInTx.TxId != 0 {
					zeroFrom := activeTailZeroStart(off)
					if clearErr := f.zeroTail(zeroFrom); clearErr != nil {
						_ = f.release()
						return clearErr
					}
					dataInTx.Reset()
					off = zeroFrom
					_ = f.release()
				}
				break
			}

			entryWhenRecovery := &core.EntryWhenRecovery{
				Entry: *entry,
				Fid:   fID,
				Off:   off,
			}
			if dataInTx.TxId != 0 && !dataInTx.IsSameTx(entryWhenRecovery) {
				dataInTx.Reset()
			}
			if dataInTx.TxId == 0 {
				dataInTx.TxId = entry.Meta.TxID
				dataInTx.StartOff = off
			}
			dataInTx.AppendEntry(entryWhenRecovery)

			if entry.Meta.Status == Committed {
				err := parseDataInTx()
				if err != nil {
					_ = f.release()
					return err
				}
				dataInTx.Reset()
			}

			off += entry.Size()
		}

		if fID == db.MaxFileID {
			db.ActiveFile.ActualSize = off
			db.ActiveFile.writeOff = off
		}

		return nil
	}

	var skipHint map[int64]bool
	for i := 0; i < len(dataFileIds); i++ {
		off = 0
		fID = dataFileIds[i]

		// Try to load hint file first if enabled
		if db.opt.EnableHintFile && !skipHint[fID] {
			hintLoaded, hintErr := db.loadHintFile(fID)
			if hintErr != nil {
				utils.GetLogger().Printf("Warning: failed to load hint file of file %d, falling back to scanning its data file: %v", fID, hintErr)
			}

			if hintLoaded {
				// Hint file loaded successfully, skip scanning data file
				continue
			}

			if errors.Is(hintErr, errHintApplyFailed) {
				if skipHint == nil {
					skipHint = make(map[int64]bool)
				}
				skipHint[fID] = true
				db.Index = db.newIndex()
				db.KeyCount = 0
				if db.ttlService != nil {
					db.ttlService = ttl.NewService(ttl.NewRealClock(), db.opt.TTLConfig, db.handleExpiredKeys)
				}
				if db.hintKeyAndRAMIdxModeLru != nil {
					db.hintKeyAndRAMIdxModeLru.Clear()
				}
				dataInTx.Reset()
				i = -1
				continue
			}
		}

		// Fall back to scanning data file
		dataPath := getDataPath(fID, db.opt.Dir)
		f, err = newFileRecovery(dataPath, db.opt.BufferSizeOfRecovery)
		if err != nil {
			return err
		}
		err = readEntriesFromFile()
		if err != nil {
			return err
		}
		_ = f.release()
	}

	// compute the valid record count and save it in db.RecordCount
	db.RecordCount, err = db.getRecordCount()
	return
}

// errHintApplyFailed indicates loadHintFile failed in Phase 2 after applying
// at least one entry, so parseDataFiles must reset indexes and replay cleanly.
var errHintApplyFailed = errors.New("hint apply failed")

// hintStagedEntry is a fully validated and prefetched hint entry, ready to be
// applied to the indexes.
type hintStagedEntry struct {
	record *core.Record
	entry  *core.Entry
}

// hintEntryNeedsValue reports whether building the index of this hint entry
// needs its value even in HintKeyAndRAMIdxMode. Set and SortedSet index their
// members by the value, and the list entries below carry parameters that are
// only stored in the value.
func hintEntryNeedsValue(hintEntry *HintEntry) bool {
	switch hintEntry.Ds {
	case DataStructureSet, DataStructureSortedSet:
		return true
	case DataStructureList:
		switch hintEntry.Flag {
		case DataExpireListFlag, DataLRemFlag, DataLTrimFlag, DataLRemByIndex:
			return true
		}
	}
	return false
}

// validateHintEntry checks the structural invariants that buildIdxes assumes
// on the fields stored in the hint file, so that a corrupted entry can neither
// panic nor be silently dropped while the indexes are rebuilt.
func validateHintEntry(fid int64, segmentSize int64, hintEntry *HintEntry) error {
	if hintEntry.FileID != fid {
		return ErrHintFileCorrupted
	}

	if hintEntry.DataPos > uint64(math.MaxInt) {
		return ErrHintFileCorrupted
	}
	if segmentSize > 0 {
		if hintEntry.DataPos >= uint64(segmentSize) ||
			uint64(hintEntry.KeySize)+uint64(hintEntry.ValueSize) > uint64(segmentSize)-hintEntry.DataPos {
			return ErrHintFileCorrupted
		}
	}

	switch hintEntry.Ds {
	case DataStructureBTree, DataStructureSet:
		switch hintEntry.Flag {
		case DataSetFlag, DataDeleteFlag:
		default:
			return ErrHintFileCorrupted
		}
	case DataStructureSortedSet:
		switch hintEntry.Flag {
		case DataZAddFlag:
			// ZAdd keys are "<user key>|<score>".
			parts := strings.Split(string(hintEntry.Key), SeparatorForZSetKey)
			if len(parts) != 2 {
				return ErrHintFileCorrupted
			}
			if _, err := strconv2.StrToFloat64(parts[1]); err != nil {
				return ErrHintFileCorrupted
			}
		case DataZRemFlag, DataZRemRangeByRankFlag, DataZPopMaxFlag, DataZPopMinFlag:
		default:
			return ErrHintFileCorrupted
		}
	case DataStructureList:
		switch hintEntry.Flag {
		case DataLPushFlag, DataRPushFlag:
			// Push keys are prefixed with an 8-byte sequence number.
			if len(hintEntry.Key) < 8 {
				return ErrHintFileCorrupted
			}
		case DataLTrimFlag:
			// LTrim keys are "<user key>|<start>".
			if !bytes.Contains(hintEntry.Key, []byte(SeparatorForListKey)) {
				return ErrHintFileCorrupted
			}
		case DataLPopFlag, DataRPopFlag, DataLRemFlag, DataLRemByIndex, DataExpireListFlag, DataDeleteFlag:
		default:
			return ErrHintFileCorrupted
		}
	default:
		return ErrHintFileCorrupted
	}

	return nil
}

// validateHintEntryValue checks the invariants buildIdxes assumes on the value
// of a hint entry.
func validateHintEntryValue(hintEntry *HintEntry, value []byte) error {
	switch {
	case hintEntry.Ds == DataStructureList && hintEntry.Flag == DataExpireListFlag:
		t, err := strconv2.StrToInt64(string(value))
		if err != nil || t < 0 || t > math.MaxUint32 {
			return ErrHintFileCorrupted
		}
	case hintEntry.Ds == DataStructureList && hintEntry.Flag == DataLRemByIndex:
		if _, err := utils.UnmarshalInts(value); err != nil {
			return ErrHintFileCorrupted
		}
	case hintEntry.Ds == DataStructureList && hintEntry.Flag == DataLRemFlag:
		// LRem values are "<count>|<value>".
		if !bytes.Contains(value, []byte(SeparatorForListKey)) {
			return ErrHintFileCorrupted
		}
	case hintEntry.Ds == DataStructureSortedSet && hintEntry.Flag == DataZRemRangeByRankFlag:
		// ZRemRangeByRank values are "<start>|<end>".
		if !bytes.Contains(value, []byte(SeparatorForZSetKey)) {
			return ErrHintFileCorrupted
		}
	}

	return nil
}

// loadHintFile loads a single hint file and rebuilds indexes.
//
// It works in two phases: every entry of the hint file is read, validated and
// prefetched without touching the indexes, and only once the whole file has
// been consumed are the staged entries applied. A truncated or corrupted hint
// file therefore leaves no partial state behind, and the caller can fall back
// to scanning the data file.
func (db *DB) loadHintFile(fid int64) (bool, error) {
	hintPath := getHintPath(fid, db.opt.Dir)

	// Check if hint file exists
	if _, err := os.Stat(hintPath); err != nil {
		if os.IsNotExist(err) {
			return false, nil // Hint file doesn't exist, need to scan data file
		}
		return false, err
	}

	reader := &HintFileReader{}
	if err := reader.Open(hintPath); err != nil {
		return false, err
	}
	defer func() {
		if err := reader.Close(); err != nil {
			// Log error but don't fail the operation
			utils.GetLogger().Printf("Warning: failed to close hint file reader: %v", err)
		}
	}()

	// Phase 1: read, validate and prefetch every entry without mutating the indexes.
	var staged []hintStagedEntry

	for {
		hintEntry, err := reader.Read()
		if err != nil {
			if err == io.EOF {
				break // End of file
			}
			return false, err
		}

		if hintEntry == nil {
			continue
		}

		if err := validateHintEntry(fid, db.opt.SegmentSize, hintEntry); err != nil {
			return false, err
		}

		// Check if bucket exists
		if _, err := db.bucketMgr.GetBucketById(hintEntry.BucketId); err != nil {
			if errors.Is(err, ErrBucketNotExist) {
				continue // Skip if bucket doesn't exist
			}
			return false, err
		}

		// Create a record from hint entry
		record := core.NewRecord()
		record.WithKey(hintEntry.Key).
			WithFileId(hintEntry.FileID).
			WithDataPos(hintEntry.DataPos).
			WithValueSize(hintEntry.ValueSize).
			WithTimestamp(hintEntry.Timestamp).
			WithTTL(hintEntry.TTL).
			WithTxID(0) // TxID is not stored in hint file

		// Create an entry from hint entry
		entry := core.NewEntry()
		entry.WithKey(hintEntry.Key)

		// Create metadata
		meta := core.NewMetaData()
		meta.WithBucketId(hintEntry.BucketId).
			WithKeySize(hintEntry.KeySize).
			WithValueSize(hintEntry.ValueSize).
			WithTimeStamp(hintEntry.Timestamp).
			WithTTL(hintEntry.TTL).
			WithFlag(hintEntry.Flag).
			WithStatus(hintEntry.Status).
			WithDs(hintEntry.Ds).
			WithTxID(0) // TxID is not stored in hint file

		entry.WithMeta(meta)

		// In HintKeyValAndRAMIdxMode, we need to load the value from data file
		if db.opt.EntryIdxMode == HintKeyValAndRAMIdxMode {
			value, err := db.getValueByRecord(record)
			if err != nil {
				// If we can't load the value, we can't use this entry in HintKeyValAndRAMIdxMode
				return false, err
			}
			if err := validateHintEntryValue(hintEntry, value); err != nil {
				return false, err
			}
			entry.WithValue(value)
			record.WithValue(value)
		} else if db.opt.EntryIdxMode == HintKeyAndRAMIdxMode {
			// In HintKeyAndRAMIdxMode the value is still needed for Set and
			// SortedSet (the member hash is the index key), for list TTL
			// records (the TTL is stored in the value, not in the metadata) and
			// for the list operations whose parameters live in the value.
			if hintEntryNeedsValue(hintEntry) {
				value, err := db.getValueByRecord(record)
				if err != nil {
					return false, err
				}
				if err := validateHintEntryValue(hintEntry, value); err != nil {
					return false, err
				}
				entry.WithValue(value)
				// Don't set record.WithValue for HintKeyAndRAMIdxMode, as we only need it for index building
			}
		}

		staged = append(staged, hintStagedEntry{record: record, entry: entry})
	}

	// Phase 2: the whole hint file was read, validated and prefetched, so the
	// staged entries can be applied to the indexes.
	for i, item := range staged {
		if err := db.buildIdxes(item.record, item.entry); err != nil {
			if i > 0 {
				return false, fmt.Errorf("%w: %w", errHintApplyFailed, err)
			}
			return false, err
		}
	}

	db.KeyCount += len(staged)

	return true, nil
}

func (db *DB) getRecordCount() (int64, error) {
	var res int64

	// Iterate through the BTree indices
	for _, btree := range db.Index.BTree.Idx {
		res += int64(btree.Count())
	}

	// Iterate through the List indices
	for _, listItem := range db.Index.List.Idx {
		for key := range listItem.Items {
			curLen, err := listItem.Size(key)
			if errors.Is(err, ErrListNotFound) {
				// Size already removed the expired list from the index.
				continue
			}
			if err != nil {
				return res, err
			}
			res += int64(curLen)
		}
	}

	// Iterate through the Set indices
	for _, setItem := range db.Index.Set.Idx {
		for key := range setItem.M {
			res += int64(setItem.SCard(key))
		}
	}

	// Iterate through the SortedSet indices
	for _, zsetItem := range db.Index.SortedSet.Idx {
		for key := range zsetItem.M {
			curLen, err := zsetItem.ZCard(key)
			if err != nil {
				return res, err
			}
			res += int64(curLen)
		}
	}

	return res, nil
}

func (db *DB) buildBTreeIdx(record *core.Record, entry *core.Entry) error {
	key, meta := entry.Key, entry.Meta

	bucket, err := db.bucketMgr.GetBucketById(meta.BucketId)
	if err != nil {
		return err
	}
	bucketId := bucket.Id

	bTree := db.Index.BTree.GetWithDefault(bucketId)

	if db.ttlService.IsExpired(record.TTL, record.Timestamp) || meta.Flag == DataDeleteFlag {
		bTree.Delete(key)
		db.ttlService.DeregisterKeyFromActiveExpiration(bucketId, key)
	} else {
		bTree.InsertRecord(record.Key, record)
	}
	return nil
}

// isNothingToRemove reports whether applying an entry failed only because the
// element to remove was already gone, for example when one Tx pops the last
// element of a list twice. Such an entry has no effect. It is already on disk,
// so treating it as a failure would make every later Open fail.
func isNothingToRemove(flag core.DataFlag, err error) bool {
	switch flag {
	case DataLPopFlag, DataRPopFlag, DataLRemFlag, DataLRemByIndex, DataLTrimFlag,
		DataZRemFlag, DataZRemRangeByRankFlag, DataZPopMaxFlag, DataZPopMinFlag:
	default:
		return false
	}
	return errors.Is(err, ErrListNotFound) || errors.Is(err, ErrEmptyList) ||
		errors.Is(err, ErrSortedSetIsEmpty) || errors.Is(err, ErrSortedSetMemberNotExist)
}

func (db *DB) buildIdxes(record *core.Record, entry *core.Entry) error {
	meta := entry.Meta
	switch meta.Ds {
	case DataStructureBTree:
		if err := db.buildBTreeIdx(record, entry); err != nil {
			return err
		}
	case DataStructureList:
		if err := db.buildListIdx(record, entry); err != nil {
			return err
		}
	case DataStructureSet:
		if err := db.buildSetIdx(record, entry); err != nil {
			return err
		}
	case DataStructureSortedSet:
		if err := db.buildSortedSetIdx(record, entry); err != nil {
			return err
		}
	default:
		panic(fmt.Sprintf("there is an unexpected data structure that is unimplemented in our database.:%d", meta.Ds))
	}

	db.registerKeyForActiveExpiration(record, entry)

	return nil
}

// registerKeyForActiveExpiration registers a key with TTL in the timing wheel for active expiration.
func (db *DB) registerKeyForActiveExpiration(record *core.Record, entry *core.Entry) {
	if db.ttlService == nil {
		return
	}

	meta := entry.Meta

	if meta.TTL > 0 && meta.Flag != DataDeleteFlag {
		if db.ttlService.IsExpired(record.TTL, record.Timestamp) {
			return
		}

		// Deregister old TTL before registering new one (handles TTL updates)
		db.ttlService.DeregisterKeyFromActiveExpiration(meta.BucketId, entry.Key)

		db.ttlService.RegisterKeyForActiveExpiration(
			meta.BucketId,
			entry.Key,
			meta.Ds,
			meta.TTL,
			meta.Timestamp,
		)
	}
}

// buildSetIdx builds set index when opening the DB.
func (db *DB) buildSetIdx(record *core.Record, entry *core.Entry) error {
	key, val, meta := entry.Key, entry.Value, entry.Meta

	bucket, err := db.bucketMgr.GetBucketById(entry.Meta.BucketId)
	if err != nil {
		return err
	}
	bucketId := bucket.Id

	s := db.Index.Set.GetWithDefault(bucketId)

	switch meta.Flag {
	case DataSetFlag:
		if err := s.SAdd(string(key), [][]byte{val}, []*core.Record{record}); err != nil {
			return fmt.Errorf("when build SetIdx SAdd index err: %s", err)
		}
	case DataDeleteFlag:
		// A SRem can be the only surviving record of a set whose members were
		// merged away or removed by an earlier replay step; an absent set means
		// the removal already took effect, not an error.
		if err := s.SRem(string(key), val); err != nil && !errors.Is(err, ErrSetNotExist) {
			return fmt.Errorf("when build SetIdx SRem index err: %s", err)
		}
	}

	return nil
}

// buildSortedSetIdx builds sorted set index when opening the DB.
func (db *DB) buildSortedSetIdx(record *core.Record, entry *core.Entry) error {
	key, val, meta := entry.Key, entry.Value, entry.Meta

	bucket, err := db.bucketMgr.GetBucketById(entry.Meta.BucketId)
	if err != nil {
		return err
	}
	bucketId := bucket.Id

	ss := db.Index.SortedSet.GetWithDefault(bucketId)

	switch meta.Flag {
	case DataZAddFlag:
		keyAndScore := strings.Split(string(key), SeparatorForZSetKey)
		if len(keyAndScore) == 2 {
			key := keyAndScore[0]
			score, _ := strconv2.StrToFloat64(keyAndScore[1])
			err = ss.ZAdd(key, SCORE(score), val, record)
		}
	case DataZRemFlag:
		_, err = ss.ZRem(string(key), val)
	case DataZRemRangeByRankFlag:
		start, end := splitIntIntStr(string(val), SeparatorForZSetKey)
		err = ss.ZRemRangeByRank(string(key), start, end)
	case DataZPopMaxFlag:
		_, _, err = ss.ZPopMax(string(key))
	case DataZPopMinFlag:
		_, _, err = ss.ZPopMin(string(key))
	}

	// We don't need to panic if sorted set is not found.
	if err != nil && !errors.Is(err, ErrSortedSetNotFound) {
		return fmt.Errorf("when build sortedSetIdx err: %w", err)
	}

	return nil
}

// buildListIdx builds List index when opening the DB.
func (db *DB) buildListIdx(record *core.Record, entry *core.Entry) error {
	key, val, meta := entry.Key, entry.Value, entry.Meta

	bucket, err := db.bucketMgr.GetBucketById(entry.Meta.BucketId)
	if err != nil {
		return err
	}
	bucketId := bucket.Id

	l := db.Index.List.GetWithDefault(bucketId)

	if db.ttlService.IsExpired(meta.TTL, meta.Timestamp) {
		return nil
	}

	switch meta.Flag {
	case DataExpireListFlag:
		t, _ := strconv2.StrToInt64(string(val))
		ttl := uint32(t)
		l.TTL[string(key)] = ttl
		l.TimeStamp[string(key)] = meta.Timestamp
	case DataDeleteFlag:
		// Clear the whole key so a list re-created later in the log starts
		// fresh instead of inheriting stale TTL state.
		listKey := string(key)
		delete(l.Items, listKey)
		delete(l.TTL, listKey)
		delete(l.TimeStamp, listKey)
		delete(l.Seq, listKey)
	default:
		// Replay is driven by the record's own timestamp, not by the wall
		// clock at Open time: a record written while the list TTL was still
		// valid must be applied even if the TTL has expired since, otherwise
		// Open() fails or silently loses data. A push written after the TTL
		// deadline re-creates the list and starts from clean state.
		listKey, ok := listEntryUserKey(entry)
		var (
			ttl       uint32
			timestamp uint64
			restore   bool
		)
		if ok {
			ttl, restore = l.TTL[listKey]
			timestamp = l.TimeStamp[listKey]
			if restore && ttl > 0 {
				isPush := meta.Flag == DataLPushFlag || meta.Flag == DataRPushFlag
				refMillis := db.nowMillis()
				expireTS := data.NormalizeListTimestampMillis(timestamp, refMillis)
				pushTS := data.NormalizeListTimestampMillis(meta.Timestamp, refMillis)
				if isPush && data.IsListTTLExpired(ttl, expireTS, pushTS) {
					delete(l.Items, listKey)
					delete(l.TTL, listKey)
					delete(l.TimeStamp, listKey)
					delete(l.Seq, listKey)
					restore = false
				} else {
					// Hide the TTL so its expiry cannot fail the replay; it is
					// restored below and expires the list lazily.
					delete(l.TTL, listKey)
					delete(l.TimeStamp, listKey)
				}
			}
		}
		switch meta.Flag {
		case DataLPushFlag:
			err = l.LPush(string(key), record)
		case DataRPushFlag:
			err = l.RPush(string(key), record)
		case DataLRemFlag:
			err = db.buildListLRemIdx(val, l, key)
		case DataLPopFlag:
			_, err = l.LPop(string(key))
		case DataRPopFlag:
			_, err = l.RPop(string(key))
		case DataLTrimFlag:
			newKey, start := splitStringIntStr(string(key), SeparatorForListKey)
			end, _ := strconv2.StrToInt(string(val))
			err = l.LTrim(newKey, start, end)
		case DataLRemByIndex:
			indexes, _ := utils.UnmarshalInts(val)
			err = l.LRemByIndex(string(key), indexes)
		}
		if restore {
			l.TTL[listKey] = ttl
			l.TimeStamp[listKey] = timestamp
		}
	}

	if err != nil {
		return fmt.Errorf("when build listIdx err: %w", err)
	}

	return nil
}

// listEntryUserKey returns the user-facing list key of a list entry. Push
// records encode the key with a sequence prefix; LTrim records append the
// start index to it.
func listEntryUserKey(entry *core.Entry) (string, bool) {
	switch entry.Meta.Flag {
	case DataLPushFlag, DataRPushFlag:
		if len(entry.Key) < 8 {
			return "", false
		}
		userKey, _ := decodeListKey(entry.Key)
		return string(userKey), true
	case DataLTrimFlag:
		key, _ := splitStringIntStr(string(entry.Key), SeparatorForListKey)
		return key, true
	default:
		return string(entry.Key), true
	}
}

func (db *DB) buildListLRemIdx(value []byte, l *data.List, key []byte) error {
	count, newValue := splitIntStringStr(string(value), SeparatorForListKey)

	return l.LRem(string(key), count, func(r *core.Record) (bool, error) {
		v, err := db.getValueByRecord(r)
		if err != nil {
			return false, err
		}
		return bytes.Equal([]byte(newValue), v), nil
	})
}

// buildIndexes builds indexes when db initialize resource.
func (db *DB) buildIndexes() (err error) {
	var (
		maxFileID   int64
		dataFileIds []int64
	)

	maxFileID, dataFileIds = db.getMaxFileIDAndFileIDs()

	// init db.ActiveFile
	db.MaxFileID = maxFileID

	// set ActiveFile
	if err = db.setActiveFile(); err != nil {
		return
	}

	if len(dataFileIds) == 0 {
		return
	}

	// build hint index
	return db.parseDataFiles(dataFileIds)
}

func (db *DB) createRecordByModeWithFidAndOff(fid int64, off uint64, entry *core.Entry) *core.Record {
	record := core.NewRecord()

	// Hint reload leaves TxID zero, so every index mode keeps the entry position.
	record.WithKey(entry.Key).
		WithTimestamp(entry.Meta.Timestamp).
		WithTTL(entry.Meta.TTL).
		WithTxID(entry.Meta.TxID).
		WithFileId(fid).
		WithDataPos(off).
		WithValueSize(uint32(len(entry.Value)))

	if db.opt.EntryIdxMode == HintKeyValAndRAMIdxMode {
		record.WithValue(entry.Value)
	}

	return record
}

// managed calls a block of code that is fully contained in a transaction.
func (db *DB) managed(writable bool, fn func(tx *Tx) error) (err error) {
	var tx *Tx

	tx, err = db.Begin(writable)
	if err != nil {
		return err
	}
	finished := false
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("panic when executing tx, err is %+v", r)
		}
		if !finished {
			// fn panicked or called runtime.Goexit, as t.FailNow does. Release the
			// database lock held by the transaction. This is a no-op if the
			// transaction is already closed.
			_ = tx.Rollback()
		}
	}()

	if err = fn(tx); err == nil {
		err = tx.Commit()
	} else {
		if db.opt.ErrorHandler != nil {
			db.opt.ErrorHandler.HandleError(err)
		}

		if errRollback := tx.Rollback(); errRollback != nil {
			err = fmt.Errorf("%v. Rollback err: %v", err, errRollback)
		}
	}
	finished = true

	return err
}

func (db *DB) sendToWriteCh(tx *Tx) (*request, error) {
	req := requestPool.Get().(*request)
	req.reset()
	req.Wg.Add(1)
	req.tx = tx
	req.IncrRef()     // for db write
	db.writeCh <- req // Handled in doWrites.
	return req, nil
}

func (db *DB) nowMillis() uint64 {
	var ms int64
	if db != nil && db.ttlService != nil {
		ms = db.ttlService.NowMillis()
	} else {
		ms = time.Now().UnixMilli()
	}
	if ms < 0 {
		return 0
	}
	return uint64(ms)
}

func (db *DB) checkListExpired() {
	db.Index.List.rangeIdx(func(l *data.List) {
		for key := range l.TTL {
			l.IsExpire(key)
		}
	})
}

// IsClose return the value that represents the status of DB
func (db *DB) IsClose() bool {
	return db.statusMgr.isClosed()
}

// handleExpiredKeys processes a batch of expiration events in a single transaction.
// This batch processing approach significantly reduces transaction overhead compared
// to processing each expired key individually.
//
// It validates timestamps to prevent race conditions where a key is:
// 1. Set with TTL (timestamp T1)
// 2. Expires and triggers async deletion
// 3. Re-inserted with new TTL (timestamp T2)
// 4. Async deletion from step 2 executes and mistakenly deletes the new key
//
// By comparing timestamps, we ensure only the originally expired key is deleted.
func (db *DB) handleExpiredKeys(events []*ttl.ExpirationEvent) {
	if len(events) == 0 {
		return
	}

	_ = db.Update(func(tx *Tx) error {
		// Group events by bucket to avoid repeated bucket lookups
		bucketEvents := make(map[uint64][]*ttl.ExpirationEvent)
		for _, event := range events {
			bucketEvents[event.BucketId] = append(bucketEvents[event.BucketId], event)
		}

		for bucketId, evs := range bucketEvents {
			bucket, err := db.bucketMgr.GetBucketById(bucketId)
			if err != nil {
				continue
			}

			idx, ok := db.Index.BTree.exist(bucketId)
			if !ok {
				continue
			}

			for _, event := range evs {
				// Use FindForVerification to get the record without triggering callbacks (avoid recursion)
				record, found := idx.FindForVerification(event.Key)
				if !found {
					continue
				}

				// Only delete if timestamp matches (same record that expired)
				// Also verify it's actually expired (in case it was updated)
				if record.Timestamp == event.Timestamp && db.ttlService.IsExpired(record.TTL, record.Timestamp) {
					_ = tx.put(bucket.Name, event.Key, nil, Persistent, DataDeleteFlag, uint64(db.ttlService.NowMillis()), bucket.Ds)
					// Deregister from timing wheel to prevent duplicate expiration events
					db.ttlService.DeregisterKeyFromActiveExpiration(bucketId, event.Key)
				}
			}
		}

		return nil
	})
}

func (db *DB) rebuildBucketManager() error {
	bucketFilePath := db.opt.Dir + "/" + BucketStoreFileName
	f, err := newFileRecovery(bucketFilePath, db.opt.BufferSizeOfRecovery)
	if err != nil {
		return nil
	}
	bucketRequest := make([]*bucketSubmitRequest, 0)

	for {
		bucket, err := f.readBucket()
		if err != nil {
			// whatever which logic branch it will choose, we will release the fd.
			_ = f.release()
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				break
			} else {
				return err
			}
		}
		bucketRequest = append(bucketRequest, &bucketSubmitRequest{
			ds:     bucket.Ds,
			name:   core.BucketName(bucket.Name),
			bucket: bucket,
		})
	}

	if len(bucketRequest) > 0 {
		err = db.bucketMgr.SubmitPendingBucketChange(bucketRequest)
		if err != nil {
			return err
		}
	}
	return nil
}

/**
 * Watch watches the key and bucket and calls the callback function for each message received.
 * The callback will be called once for each individual message in the batch.
 *
 * @param ctx - the context for the watch, we provide the context as the way of cancel manually watcher
 * @param bucket - the bucket name to watch
 * @param key - the key in the bucket to watch
 * @param cb - the callback function to call for each message received
 * @param opts - the options for the watch
 *   - CallbackTimeout - the timeout for the callback, default is 1 second
 *
 * @return watcher - the watcher object
 * @return error - the error if the watch is stopped
 */
func (db *DB) Watch(ctx context.Context, bucket string, key []byte, cb func(message *Message) error, opts ...WatchOptions) (*Watcher, error) {
	watchOpts := NewWatchOptions()

	if len(opts) > 0 {
		watchOpts = &opts[0]
	}

	if db.watchMgr == nil {
		return nil, ErrWatchFeatureDisabled
	}

	subscriber, err := db.watchMgr.subscribe(bucket, string(key))
	if err != nil {
		return nil, err
	}

	watchingFunc := func() error {
		maxBatchSize := 128
		batch := make([]*Message, 0, maxBatchSize)

		// Use a ticker to process the batch every 100 milliseconds
		// Avoid CPU busy spinning
		ticker := time.NewTicker(100 * time.Millisecond)
		keyWatch := string(key)

		processBatch := func(batch []*Message) error {
			if len(batch) == 0 {
				return nil
			}

			for _, msg := range batch {
				errChan := make(chan error, 1)
				go func(msg *Message) {
					errChan <- cb(msg)
				}(msg)

				select {
				case <-time.After(watchOpts.CallbackTimeout):
					return ErrWatchingCallbackTimeout
				case err := <-errChan:
					if err != nil {
						return err
					}
				}
			}
			return nil
		}

		defer func() {
			ticker.Stop()

			if subscriber != nil && subscriber.active.Load() {
				if err := db.watchMgr.unsubscribe(bucket, keyWatch, subscriber.id); err != nil {
					// ignore the error
				}
			}
		}()

		for {
			select {
			case <-ctx.Done():
				// drain the batch
				if err := processBatch(batch); err != nil {
					return err
				}
				return nil
			case <-db.watchMgr.done():
				// drain the batch
				if err := processBatch(batch); err != nil {
					return err
				}
				return nil
			case message, ok := <-subscriber.receiveChan:
				if !ok {
					if err := processBatch(batch); err != nil {
						return err
					}

					return nil
				}

				batch = append(batch, message)

				if len(batch) >= maxBatchSize {
					if err := processBatch(batch); err != nil {
						return err
					}
					batch = batch[:0]
				}
			case <-ticker.C:
				for len(batch) > 0 {
					if err := processBatch(batch); err != nil {
						return err
					}
					batch = batch[:0]
				}
			}
		}
	}

	watcher := &Watcher{
		readyCh:      make(chan struct{}),
		watchingFunc: watchingFunc,
		isReady:      false,
	}

	return watcher, nil
}
