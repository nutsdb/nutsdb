package nutsdb

import (
	"errors"
	"fmt"
	"io/fs"
	"log"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/xujiajun/utils/time2"
)

var bucket string

const (
	N = 100
)

func TestBatchWrite(t *testing.T) {
	TestFlushPanic := func(t *testing.T, db *DB) {
		wb, err := db.NewWriteBatch()
		require.NoError(t, err)
		require.NoError(t, wb.Flush())
		require.Error(t, ErrCommitAfterFinish, wb.Flush())
		wb, err = db.NewWriteBatch()
		require.NoError(t, err)
		require.NoError(t, wb.Cancel())
		require.Error(t, ErrCommitAfterFinish, wb.Flush())
	}

	testEmptyWrite := func(t *testing.T, db *DB) {
		wb, err := db.NewWriteBatch()
		require.NoError(t, err)
		require.NoError(t, wb.Flush())
		wb, err = db.NewWriteBatch()
		require.NoError(t, err)
		require.NoError(t, wb.Flush())
		wb, err = db.NewWriteBatch()
		require.NoError(t, err)
		require.NoError(t, wb.Flush())
	}

	testWrite := func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureBTree, bucket, nil)
		key := func(i int) []byte {
			return []byte(fmt.Sprintf("%10d", i))
		}
		val := func(i int) []byte {
			return []byte(fmt.Sprintf("%128d", i))
		}
		wb, err := db.NewWriteBatch()
		require.NoError(t, err)
		time2.Start()
		for i := 0; i < N; i++ {
			require.NoError(t, wb.Put(bucket, key(i), val(i), 0))
		}
		require.NoError(t, wb.Flush())
		// fmt.Printf("Time taken via batch write %v keys: %v\n", N, time2.End())

		time2.Start()
		if err := db.View(
			func(tx *Tx) error {
				for i := 0; i < N; i++ {
					key := key(i)
					value, err := tx.Get(bucket, key)
					if err != nil {
						return err
					}
					require.Equal(t, val(i), value)
				}
				return nil
			}); err != nil {
			log.Println(err)
		}

		// fmt.Printf("Time taken via db.View %v keys: %v\n", N, time2.End())
		// err = wb.Reset()
		wb, err = db.NewWriteBatch()
		require.NoError(t, err)
		time2.Start()
		for i := 0; i < N; i++ {
			require.NoError(t, wb.Delete(bucket, key(i)))
		}
		require.NoError(t, wb.Flush())
		// fmt.Printf("Time taken via batch delete %v keys: %v\n", N, time2.End())

		if err := db.View(
			func(tx *Tx) error {
				for i := 0; i < N; i++ {
					key := key(i)
					_, err := tx.Get(bucket, key)
					require.Error(t, ErrNotFoundKey, err)
				}
				return nil
			}); err != nil {
			log.Println(err)
		}
	}

	dbs := make([]*DB, 6)
	tmpdir := t.TempDir()
	dbs[0], _ = Open(
		DefaultOptions,
		WithDir(filepath.Join(tmpdir, "nutsdb_batch_write1")),
		WithEntryIdxMode(HintKeyValAndRAMIdxMode),
	)
	dbs[1], _ = Open(
		DefaultOptions,
		WithDir(filepath.Join(tmpdir, "nutsdb_batch_write2")),
		WithEntryIdxMode(HintKeyAndRAMIdxMode),
	)
	dbs[2], _ = Open(
		DefaultOptions,
		WithDir(filepath.Join(tmpdir, "nutsdb_batch_write4")),
		WithEntryIdxMode(HintKeyValAndRAMIdxMode),
		WithMaxBatchCount(35),
	)
	dbs[3], _ = Open(
		DefaultOptions,
		WithDir(filepath.Join(tmpdir, "nutsdb_batch_write5")),
		WithEntryIdxMode(HintKeyAndRAMIdxMode),
		WithMaxBatchCount(35),
	)
	dbs[4], _ = Open(
		DefaultOptions,
		WithDir(filepath.Join(tmpdir, "nutsdb_batch_write7")),
		WithEntryIdxMode(HintKeyValAndRAMIdxMode),
		WithMaxBatchSize(20), // change to 1000, unit test is not ok, 1000000 is ok
	)
	dbs[5], _ = Open(
		DefaultOptions,
		WithDir(filepath.Join(tmpdir, "nutsdb_batch_write8")),
		WithEntryIdxMode(HintKeyAndRAMIdxMode),
		WithMaxBatchSize(20),
	)

	for _, db := range dbs {
		require.NotEqual(t, db, nil)
		testWrite(t, db)
		testEmptyWrite(t, db)
		TestFlushPanic(t, db)
	}
	for _, db := range dbs {
		require.NoError(t, db.Close())
	}
}

func TestWriteBatch_SetMaxPendingTxns(t *testing.T) {
	max := 10
	db, err := Open(
		DefaultOptions,
		WithDir(t.TempDir()),
	)
	require.NoError(t, err)
	wb, err := db.NewWriteBatch()
	require.NoError(t, err)
	wb.SetMaxPendingTxns(max)
	if wb.throttle == nil {
		t.Error("Expected throttle to be initialized, but it was nil")
	}
	if cap(wb.throttle.ch) != max {
		t.Errorf("Expected channel length to be %d, but got %d", max, len(wb.throttle.ch))
	}
	if cap(wb.throttle.errCh) != max {
		t.Errorf("Expected error channel length to be %d, but got %d", max, len(wb.throttle.errCh))
	}

	// TODO:
	// not sure if this usage is available.
	db.statusMgr.cancel()
	db.statusMgr.wg.Wait()
	// Simulate shutdown so the new transaction cannot be opened.
	db.statusMgr.closing.Store(true)
	_ = db.release()
}

func TestWriteBatchCommit_UnregistersOnBeginTxFailure(t *testing.T) {
	db, err := Open(
		DefaultOptions,
		WithDir(t.TempDir()),
	)
	require.NoError(t, err)
	defer func() { _ = db.release() }()

	wb, err := db.NewWriteBatch()
	require.NoError(t, err)

	// Stop the background writer so the async commit request is not processed.
	db.statusMgr.cancel()
	db.statusMgr.wg.Wait()

	// Simulate shutdown so the new transaction cannot be opened.
	db.statusMgr.closing.Store(true)

	err = wb.commit()
	require.ErrorIs(t, err, ErrDBClosed)

	// Drain the queued request so the CommitWith callback can return.
	select {
	case req := <-db.writeCh:
		req.Wg.Done()
	default:
		t.Fatal("expected commit request in writeCh")
	}

	require.NoError(t, wb.throttle.Finish())

	require.Equal(t, int64(0), db.transactionMgr.GetActiveTxCount(), "committing tx should be unregistered on BeginTx failure")
}

func TestWriteBatchCancel_UnregistersTransaction(t *testing.T) {
	db, err := Open(
		DefaultOptions,
		WithDir(t.TempDir()),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	wb, err := db.NewWriteBatch()
	require.NoError(t, err)
	require.Equal(t, int64(1), db.transactionMgr.GetActiveTxCount(), "write batch should register a tx")

	require.NoError(t, wb.Cancel())
	require.Equal(t, int64(0), db.transactionMgr.GetActiveTxCount(), "Cancel should unregister the tx")

	// Subsequent Cancel should be a no-op.
	require.NoError(t, wb.Cancel())
}

func TestWriteBatchFlush_UnregistersFinalTransaction(t *testing.T) {
	db, err := Open(
		DefaultOptions,
		WithDir(t.TempDir()),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	const bucket = "flush_bucket"
	require.NoError(t, db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, bucket)
	}))

	wb, err := db.NewWriteBatch()
	require.NoError(t, err)
	require.Equal(t, int64(1), db.transactionMgr.GetActiveTxCount())

	require.NoError(t, wb.Put(bucket, []byte("key"), []byte("value"), 0))
	require.NoError(t, wb.Flush())

	require.Equal(t, int64(0), db.transactionMgr.GetActiveTxCount(), "Flush should unregister all transactions")

	require.NoError(t, db.View(func(tx *Tx) error {
		val, err := tx.Get(bucket, []byte("key"))
		require.NoError(t, err)
		require.Equal(t, []byte("value"), val)
		return nil
	}))
}

func TestWriteBatchReset_ReplacesTransaction(t *testing.T) {
	db, err := Open(
		DefaultOptions,
		WithDir(t.TempDir()),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	wb, err := db.NewWriteBatch()
	require.NoError(t, err)
	require.Equal(t, int64(1), db.transactionMgr.GetActiveTxCount())

	firstTxID := wb.txID
	require.NoError(t, wb.Reset())

	require.Equal(t, int64(1), db.transactionMgr.GetActiveTxCount(), "Reset should keep exactly one active transaction")
	require.NotEqual(t, firstTxID, wb.txID, "Reset should allocate a fresh transaction ID")
	activeIDs := db.transactionMgr.GetActiveTxs()
	require.NotContains(t, activeIDs, firstTxID, "old transaction must be unregistered on Reset")
	require.Contains(t, activeIDs, wb.txID, "new transaction must be registered")

	_ = wb.Flush()
}

func TestWriteBatch_ConcurrentWithUpdate(t *testing.T) {
	db, err := Open(
		DefaultOptions,
		WithDir(t.TempDir()),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close()) }()

	txCreateBucket(t, db, DataStructureBTree, "test-bucket", nil)

	const iterations = 1000
	const goroutines = 2
	var ready sync.WaitGroup
	var start sync.WaitGroup
	done := make(chan error, goroutines)

	ready.Add(goroutines)
	start.Add(1)

	// WriteBatch goroutine
	go func() {
		ready.Done()
		start.Wait()
		for i := 0; i < iterations; i++ {
			wb, err := db.NewWriteBatch()
			if err != nil {
				done <- err
				return
			}
			key := []byte(fmt.Sprintf("wb-key-%d", i))
			if err := wb.Put("test-bucket", key, []byte("value"), 0); err != nil {
				_ = wb.Cancel()
				done <- err
				return
			}
			if err := wb.Flush(); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()

	// db.Update goroutine
	go func() {
		ready.Done()
		start.Wait()
		for i := 0; i < iterations; i++ {
			err := db.Update(func(tx *Tx) error {
				key := []byte(fmt.Sprintf("update-key-%d", i))
				return tx.Put("test-bucket", key, []byte("value"), 0)
			})
			if err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()

	ready.Wait()
	start.Done()

	for i := 0; i < goroutines; i++ {
		require.NoError(t, <-done)
	}
}

func openWriteBatchTestDB(t *testing.T, opts ...Option) *DB {
	t.Helper()
	db, err := Open(DefaultOptions, append([]Option{WithDir(t.TempDir()), WithSegmentSize(64 * KB)}, opts...)...)
	require.NoError(t, err)
	txCreateBucket(t, db, DataStructureBTree, "bucket", nil)
	return db
}

func requireBatchValue(t *testing.T, db *DB, key, want string) {
	t.Helper()
	require.NoError(t, db.View(func(tx *Tx) error {
		got, err := tx.Get("bucket", []byte(key))
		require.NoError(t, err)
		require.Equal(t, want, string(got))
		return nil
	}))
}

// A failed commit must reach the caller and leave the database usable. It used
// to panic in a background goroutine, which ended the whole process.
func TestWriteBatch_CommitErrorIsReturned(t *testing.T) {
	tests := []struct {
		name string
		opts []Option
		key  string
		size int
		want error
	}{
		{"entry larger than a segment", nil, "large", 128 * KB, ErrDataSizeExceed},
		{"write limit exceeded", []Option{WithMaxWriteRecordCount(1)}, "second", 1, ErrTxnExceedWriteLimit},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			db := openWriteBatchTestDB(t, tt.opts...)
			defer func() { require.NoError(t, db.Close()) }()
			txPut(t, db, "bucket", []byte("first"), []byte("1"), Persistent, nil, nil)

			wb, err := db.NewWriteBatch()
			require.NoError(t, err)
			require.NoError(t, wb.Put("bucket", []byte(tt.key), make([]byte, tt.size), Persistent))
			require.ErrorIs(t, wb.Flush(), tt.want)
			require.ErrorIs(t, wb.Error(), tt.want)

			// Another batch can still commit.
			wb, err = db.NewWriteBatch()
			require.NoError(t, err)
			require.NoError(t, wb.Put("bucket", []byte("first"), []byte("2"), Persistent))
			require.NoError(t, wb.Flush())
			requireBatchValue(t, db, "first", "2")
		})
	}
}

// Requests are committed in groups, but each one only gets its own result.
func TestDB_WriteRequestsKeepsErrorsApart(t *testing.T) {
	db := openWriteBatchTestDB(t)
	defer func() { require.NoError(t, db.Close()) }()

	newRequest := func(key string, size int) *request {
		tx, err := db.transactionMgr.BeginTx(true, false)
		require.NoError(t, err)
		require.NoError(t, tx.Put("bucket", []byte(key), make([]byte, size), Persistent))
		req := &request{tx: tx}
		req.Wg.Add(1)
		return req
	}
	reqs := []*request{newRequest("a", 1), newRequest("large", 128*KB), newRequest("b", 1)}

	require.ErrorIs(t, db.writeRequests(reqs), ErrDataSizeExceed)
	for _, req := range reqs {
		req.Wg.Wait()
	}
	require.NoError(t, reqs[0].Err)
	require.ErrorIs(t, reqs[1].Err, ErrDataSizeExceed)
	require.NoError(t, reqs[2].Err)
	requireBatchValue(t, db, "a", "\x00")
	requireBatchValue(t, db, "b", "\x00")
}

func TestDB_CommitTransactionReturnsPanicAsError(t *testing.T) {
	db := openWriteBatchTestDB(t)
	defer func() { require.NoError(t, db.Close()) }()

	tx, err := db.transactionMgr.BeginTx(true, false)
	require.NoError(t, err)
	require.NoError(t, tx.Put("bucket", []byte("key"), []byte("value"), Persistent))

	activeFile := db.ActiveFile
	db.ActiveFile = nil // makes Commit panic
	err = db.commitTransaction(tx)
	db.ActiveFile = activeFile
	require.ErrorContains(t, err, "panic when committing tx")
}

// Commits of one batch can fail with errors of different types.
func TestWriteBatch_ErrorsOfDifferentTypes(t *testing.T) {
	db := openWriteBatchTestDB(t)
	defer func() { require.NoError(t, db.Close()) }()

	wb, err := db.NewWriteBatch()
	require.NoError(t, err)
	first := &fs.PathError{Op: "write", Path: "1.dat", Err: errors.New("no space left on device")}
	require.NotPanics(t, func() {
		wb.setError(first)
		wb.setError(ErrDataSizeExceed)
	})
	require.ErrorIs(t, wb.Error(), first, "the first error is kept")
	require.NoError(t, wb.Cancel())
}

func TestWriteBatch_FlushAndResetAfterError(t *testing.T) {
	db := openWriteBatchTestDB(t, WithMaxBatchCount(1))

	wb, err := db.NewWriteBatch()
	require.NoError(t, err)
	// The batch is full after one entry, so Put commits in the background.
	if err := wb.Put("bucket", []byte("large"), make([]byte, 128*KB), Persistent); err != nil {
		require.ErrorIs(t, err, ErrDataSizeExceed)
	}
	require.Eventually(t, func() bool { return wb.Error() != nil }, 5*time.Second, time.Millisecond)
	require.ErrorIs(t, wb.Flush(), ErrDataSizeExceed)
	require.Zero(t, db.transactionMgr.GetActiveTxCount(), "a failed Flush must not leave a transaction open")

	require.NoError(t, wb.Reset())
	require.NoError(t, wb.Error(), "Reset must clear the error of the previous batch")
	require.NoError(t, wb.Put("bucket", []byte("key"), []byte("value"), Persistent))
	require.NoError(t, wb.Flush())
	requireBatchValue(t, db, "key", "value")

	start := time.Now()
	require.NoError(t, db.Close())
	require.Less(t, time.Since(start), 5*time.Second)
}

// Commits still in flight when Reset is called belong to the previous batch.
func TestWriteBatch_ResetWithCommitsInFlight(t *testing.T) {
	db := openWriteBatchTestDB(t, WithMaxBatchCount(1), WithSyncEnable(false))
	defer func() { require.NoError(t, db.Close()) }()

	wb, err := db.NewWriteBatch()
	require.NoError(t, err)
	for i := 0; i < 200; i++ {
		// The last commit fails, and is likely to be still running.
		for j := 0; j < 5; j++ {
			require.NoError(t, wb.Put("bucket", []byte{byte(j)}, []byte("value"), Persistent))
		}
		_ = wb.Put("bucket", []byte("large"), make([]byte, 128*KB), Persistent)
		require.NoError(t, wb.Reset())
		require.NoError(t, wb.Error())
	}
	require.NoError(t, wb.Flush())
}
