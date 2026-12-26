package nutsdb

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBucketManager_NewBucketAndDeleteBucket(t *testing.T) {
	bucket1 := "bucket_1"
	bucket2 := "bucket_2"
	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txNewBucket(t, db, bucket1, DataStructureBTree, nil, nil)
		exist := db.bucketMgr.ExistBucket(DataStructureBTree, bucket1)
		assert.Equal(t, true, exist)
		txNewBucket(t, db, bucket2, DataStructureBTree, nil, nil)
		exist = db.bucketMgr.ExistBucket(DataStructureBTree, bucket2)
		assert.Equal(t, true, exist)
	})

	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txNewBucket(t, db, bucket1, DataStructureBTree, nil, nil)
		exist := db.bucketMgr.ExistBucket(DataStructureBTree, bucket1)
		assert.Equal(t, true, exist)
		txDeleteBucketFunc(t, db, bucket1, DataStructureBTree, nil, nil)
		exist = db.bucketMgr.ExistBucket(DataStructureBTree, bucket1)
		assert.Equal(t, false, exist)
	})
}

func TestBucketManager_ExistBucket(t *testing.T) {
	bucket1 := "bucket_1"
	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		exist := db.bucketMgr.ExistBucket(DataStructureBTree, bucket1)
		assert.Equal(t, false, exist)

		txNewBucket(t, db, bucket1, DataStructureBTree, nil, nil)
		exist = db.bucketMgr.ExistBucket(DataStructureBTree, bucket1)
		assert.Equal(t, true, exist)
	})
}

func TestBucketManager_Recovery(t *testing.T) {
	r := require.New(t)
	dir := filepath.Join(t.TempDir(), "nutsdb_test_data")
	const bucket1 = "bucket_1"
	const bucket2 = "bucket_2"
	db, err := Open(DefaultOptions, WithDir(dir))
	assert.NotNil(t, db)
	assert.Nil(t, err)
	txNewBucket(t, db, bucket1, DataStructureBTree, nil, nil)
	txNewBucket(t, db, bucket2, DataStructureBTree, nil, nil)
	txDeleteBucketFunc(t, db, bucket1, DataStructureBTree, nil, nil)
	r.NoError(db.Close())

	db, err = Open(DefaultOptions, WithDir(dir))
	assert.Nil(t, err)
	assert.NotNil(t, db)

	err = db.View(func(tx *Tx) error {
		exist := tx.ExistBucket(DataStructureBTree, bucket2)
		assert.Equal(t, true, exist)
		exist = tx.ExistBucket(DataStructureBTree, bucket1)
		assert.Equal(t, false, exist)
		return nil
	})
	assert.Nil(t, err)
	r.NoError(db.Close())
}

func TestBucketManager_DataStructureIsolation(t *testing.T) {
	const bucket1 = "bucket_1"
	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureBTree, bucket1, nil)

		assert.Equal(t, false, db.bucketMgr.ExistBucket(DataStructureList, bucket1))
		assert.Equal(t, false, db.bucketMgr.ExistBucket(DataStructureSortedSet, bucket1))
		assert.Equal(t, false, db.bucketMgr.ExistBucket(DataStructureSet, bucket1))
	})
}

func TestBucketManager_DeleteBucketIsolation(t *testing.T) {
	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		const bucket1 = "bucket_1"
		txCreateBucket(t, db, DataStructureBTree, bucket1, nil)
		txPut(t, db, bucket1, []byte("key_1"), []byte("value_1"), Persistent, nil, nil)
		txDeleteBucket(t, db, DataStructureBTree, bucket1, nil)
		txGet(t, db, bucket1, []byte("key_1"), nil, ErrBucketNotExist)
	})
}

func txNewBucket(t *testing.T, db *DB, bucket string, ds uint16, expectErr error, finalExpectErr error) {
	err := db.Update(func(tx *Tx) error {
		err2 := tx.NewBucket(ds, bucket)
		AssertErr(t, err2, expectErr)
		return nil
	})
	AssertErr(t, err, finalExpectErr)

}

func txDeleteBucketFunc(t *testing.T, db *DB, bucket string, ds uint16, expectErr error, finalExpectErr error) {
	err := db.Update(func(tx *Tx) error {
		err2 := tx.DeleteBucket(ds, bucket)
		AssertErr(t, err2, expectErr)
		return nil
	})
	AssertErr(t, err, finalExpectErr)
}

func TestBucketManager_SyncOnSubmit(t *testing.T) {
	r := require.New(t)
	dir := filepath.Join(t.TempDir(), "nutsdb_sync_bucket_meta")
	db, err := Open(DefaultOptions, WithDir(dir), WithSyncEnable(true))
	r.NoError(err)
	defer func() {
		if !db.IsClose() {
			r.NoError(db.Close())
		}
	}()

	var syncCalls int
	var injectedErr error
	db.bucketMgr.syncFile = func(f *os.File) error {
		syncCalls++
		if injectedErr != nil {
			return injectedErr
		}
		return f.Sync()
	}

	const bucket = "sync_bucket"
	r.NoError(db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, bucket)
	}))
	r.Equal(1, syncCalls, "creating a bucket with SyncEnable=true must fsync bucket.Meta")

	// Regular key writes with no bucket changes must not trigger extra bucket.Meta fsyncs.
	r.NoError(db.Update(func(tx *Tx) error {
		return tx.Put(bucket, []byte("k1"), []byte("v1"), Persistent)
	}))
	r.Equal(1, syncCalls, "key-only commits must not fsync bucket.Meta")

	// Deleting a bucket must also fsync bucket.Meta.
	r.NoError(db.Update(func(tx *Tx) error {
		return tx.DeleteBucket(DataStructureBTree, bucket)
	}))
	r.Equal(2, syncCalls, "deleting a bucket with SyncEnable=true must fsync bucket.Meta")

	// Sync error must fail Commit without mutating in-memory bucket metadata.
	injectedErr = errors.New("injected fsync failure")
	err = db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, "failed_bucket")
	})
	r.ErrorIs(err, injectedErr)
	r.False(db.bucketMgr.ExistBucket(DataStructureBTree, "failed_bucket"))
	injectedErr = nil

	// Recreate a bucket, put a key, and also exercise a failed DeleteBucket sync.
	r.NoError(db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, bucket)
	}))
	r.NoError(db.Update(func(tx *Tx) error {
		return tx.Put(bucket, []byte("k2"), []byte("v2"), Persistent)
	}))

	injectedErr = errors.New("injected delete fsync failure")
	err = db.Update(func(tx *Tx) error {
		return tx.DeleteBucket(DataStructureBTree, bucket)
	})
	r.ErrorIs(err, injectedErr)
	r.True(db.bucketMgr.ExistBucket(DataStructureBTree, bucket))
	injectedErr = nil

	r.NoError(db.Close())

	reopened, err := Open(DefaultOptions, WithDir(dir), WithSyncEnable(true))
	r.NoError(err)
	defer func() { _ = reopened.Close() }()
	r.False(reopened.bucketMgr.ExistBucket(DataStructureBTree, "failed_bucket"))
	r.True(reopened.bucketMgr.ExistBucket(DataStructureBTree, bucket))
	r.NoError(reopened.View(func(tx *Tx) error {
		val, err := tx.Get(bucket, []byte("k2"))
		r.NoError(err)
		r.Equal([]byte("v2"), val)
		return nil
	}))
}

func TestBucketManager_NoSyncWhenDisabled(t *testing.T) {
	r := require.New(t)
	dir := filepath.Join(t.TempDir(), "nutsdb_nosync_bucket_meta")
	db, err := Open(DefaultOptions, WithDir(dir), WithSyncEnable(false))
	r.NoError(err)
	defer func() { _ = db.Close() }()

	var syncCalls int
	db.bucketMgr.syncFile = func(f *os.File) error {
		syncCalls++
		return f.Sync()
	}

	r.NoError(db.Update(func(tx *Tx) error {
		return tx.NewBucket(DataStructureBTree, "nosync_bucket")
	}))
	r.Equal(0, syncCalls, "creating a bucket with SyncEnable=false must not fsync bucket.Meta")
}

func TestBucketManager_RecoveryZeroTail(t *testing.T) {
	r := require.New(t)
	opts := DefaultOptions
	opts.Dir = t.TempDir()
	opts.SegmentSize = MB
	db, err := Open(opts)
	r.NoError(err)
	txNewBucket(t, db, "old", DataStructureBTree, nil, nil)
	txPut(t, db, "old", []byte("k"), []byte("v1"), Persistent, nil, nil)

	r.NoError(db.Close())

	// Model a file extension that reached disk without the bucket record.
	path := filepath.Join(opts.Dir, BucketStoreFileName)
	fd, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0)
	r.NoError(err)
	_, err = fd.Write(make([]byte, 64))
	r.NoError(err)
	r.NoError(fd.Close())

	r.NotPanics(func() { db, err = Open(opts) })
	r.NoError(err)
	txGet(t, db, "old", []byte("k"), []byte("v1"), nil)
	txNewBucket(t, db, "new", DataStructureBTree, nil, nil)
	txPut(t, db, "new", []byte("k"), []byte("v2"), Persistent, nil, nil)
	r.NoError(db.Close())

	db, err = Open(opts)
	r.NoError(err)
	txGet(t, db, "old", []byte("k"), []byte("v1"), nil)
	txGet(t, db, "new", []byte("k"), []byte("v2"), nil)
	r.NoError(db.Close())
}

func TestBucketManager_ReopenSyncFailure(t *testing.T) {
	r := require.New(t)
	opt := DefaultOptions
	opt.Dir = t.TempDir()
	opt.SegmentSize = MB
	opt.SyncEnable = true
	path := filepath.Join(opt.Dir, BucketStoreFileName)
	db, err := Open(opt)
	r.NoError(err)
	buckets := []string{"first", "second"}
	for _, name := range buckets {
		txNewBucket(t, db, name, DataStructureBTree, nil, nil)
		txPut(t, db, name, []byte("key"), []byte(name), Persistent, nil, nil)
	}
	r.NoError(db.Close())
	before, err := os.ReadFile(path)
	r.NoError(err)
	r.NotEmpty(before)

	// Exercise Open's recovery step with a failing catalog sync.
	injectedErr := errors.New("injected fsync failure")
	failSync := func(*os.File) error { return injectedErr }
	bm, err := NewBucketManager(opt.Dir)
	r.NoError(err)
	bm.syncFile = failSync
	recovery := &DB{opt: opt, bucketMgr: bm}
	assert.ErrorIs(t, recovery.rebuildBucketManager(), injectedErr)
	r.NoError(bm.Close())
	after, err := os.ReadFile(path)
	r.NoError(err)
	assert.Equal(t, before, after, "recovery changed bucket.Meta")

	db, err = Open(opt)
	r.NoError(err)
	db.bucketMgr.syncFile = failSync
	err = db.Update(func(tx *Tx) error {
		return tx.DeleteBucket(DataStructureBTree, "first")
	})
	assert.ErrorIs(t, err, injectedErr)
	r.NoError(db.Close())
	after, err = os.ReadFile(path)
	r.NoError(err)
	assert.Equal(t, before, after, "failed delete changed bucket.Meta")

	db, err = Open(opt)
	r.NoError(err)
	defer func() { _ = db.Close() }()
	r.NoError(db.View(func(tx *Tx) error {
		for _, name := range buckets {
			value, err := tx.Get(name, []byte("key"))
			assert.NoError(t, err)
			assert.Equal(t, []byte(name), value)
		}
		return nil
	}))
}
