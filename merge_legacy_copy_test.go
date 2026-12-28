package nutsdb

import (
	"fmt"
	"testing"
	"time"

	"github.com/nutsdb/nutsdb/internal/core"
	"github.com/nutsdb/nutsdb/internal/ttl"
	"github.com/stretchr/testify/require"
)

// A removal that commits while the legacy merge is running must still remove
// the same elements when the database is opened again.
func TestDB_MergeLegacy_ConcurrentRemovals(t *testing.T) {
	const (
		bucket  = "bucket"
		members = 6
	)
	key := []byte("key")

	removals := []struct {
		name string
		ds   uint16
		do   func(tx *Tx) error
	}{
		{"LPop", DataStructureList, func(tx *Tx) error { _, err := tx.LPop(bucket, key); return err }},
		{"RPop", DataStructureList, func(tx *Tx) error { _, err := tx.RPop(bucket, key); return err }},
		{"LTrim", DataStructureList, func(tx *Tx) error { return tx.LTrim(bucket, key, 1, 3) }},
		{"LRem", DataStructureList, func(tx *Tx) error { return tx.LRem(bucket, key, 1, []byte("v2")) }},
		{"LRemByIndex", DataStructureList, func(tx *Tx) error { return tx.LRemByIndex(bucket, key, 1, 3) }},
		{"RPush and LPop", DataStructureList, func(tx *Tx) error {
			if err := tx.RPush(bucket, key, []byte("new")); err != nil {
				return err
			}
			_, err := tx.LPop(bucket, key)
			return err
		}},
		{"ZRem", DataStructureSortedSet, func(tx *Tx) error { return tx.ZRem(bucket, key, []byte("v2")) }},
		{"ZPopMin", DataStructureSortedSet, func(tx *Tx) error { _, err := tx.ZPopMin(bucket, key); return err }},
		{"ZPopMax", DataStructureSortedSet, func(tx *Tx) error { _, err := tx.ZPopMax(bucket, key); return err }},
		{"ZRemRangeByRank", DataStructureSortedSet, func(tx *Tx) error { return tx.ZRemRangeByRank(bucket, key, 2, 4) }},
	}

	content := func(t *testing.T, db *DB, ds uint16) []string {
		var res []string
		require.NoError(t, db.View(func(tx *Tx) error {
			if ds == DataStructureList {
				values, err := tx.LRange(bucket, key, 0, -1)
				for _, v := range values {
					res = append(res, string(v))
				}
				return err
			}
			nodes, err := tx.ZRangeByRank(bucket, key, 1, -1)
			for _, n := range nodes {
				res = append(res, fmt.Sprintf("%s:%v", n.Value, n.Score))
			}
			return err
		}))
		return res
	}

	defer func() { mergeLegacyTestHookOnEntry = nil }()

	for _, removal := range removals {
		for at := 0; at < members; at++ {
			t.Run(fmt.Sprintf("%s before entry %d", removal.name, at), func(t *testing.T) {
				opts := DefaultOptions
				opts.Dir = t.TempDir()
				opts.SegmentSize = 120 // a few entries per file
				opts.SyncEnable = false
				opts.EnableMergeV2 = false

				db, err := Open(opts)
				require.NoError(t, err)
				require.NoError(t, db.Update(func(tx *Tx) error { return tx.NewBucket(removal.ds, bucket) }))
				for i := 0; i < members; i++ {
					value := []byte(fmt.Sprintf("v%d", i))
					require.NoError(t, db.Update(func(tx *Tx) error {
						switch {
						case removal.ds == DataStructureSortedSet:
							return tx.ZAdd(bucket, key, float64(i*5%members), value)
						case i%2 == 0:
							return tx.RPush(bucket, key, value)
						default:
							return tx.LPush(bucket, key, value)
						}
					}))
				}
				before := content(t, db, removal.ds)

				// The hook runs in the merge goroutine, so keep the error for later.
				var seen int
				var removalErr error
				mergeLegacyTestHookOnEntry = func(*core.Entry) {
					if seen == at {
						removalErr = db.Update(removal.do)
					}
					seen++
				}
				require.NoError(t, db.Merge())
				mergeLegacyTestHookOnEntry = nil
				require.NoError(t, removalErr)

				want := content(t, db, removal.ds)
				require.NotEqual(t, before, want)
				require.NoError(t, db.Close())

				db, err = Open(opts)
				require.NoError(t, err)
				require.Equal(t, want, content(t, db, removal.ds))
				require.NoError(t, db.Close())
			})
		}
	}
}

// The list expires after the pop was made and before it is committed.
func TestDB_MergeLegacy_ListExpiresBeforePopCommits(t *testing.T) {
	const bucket = "bucket"
	key := []byte("key")

	// The clock starts in the past, so that the list has expired on the real
	// clock as well when the database is opened again.
	clock := ttl.NewMockClock(time.Now().Add(-time.Hour).UnixMilli()).(*ttl.MockClock)

	opts := DefaultOptions
	opts.Dir = t.TempDir()
	opts.SegmentSize = 120 // a few entries per file
	opts.SyncEnable = false
	opts.EnableMergeV2 = false

	db, err := Open(opts)
	require.NoError(t, err)
	db.ttlService.SetClock(clock)

	require.NoError(t, db.Update(func(tx *Tx) error { return tx.NewBucket(DataStructureList, bucket) }))
	for i := 0; i < 6; i++ {
		require.NoError(t, db.Update(func(tx *Tx) error {
			return tx.RPush(bucket, key, []byte(fmt.Sprintf("v%d", i)))
		}))
	}
	require.NoError(t, db.Update(func(tx *Tx) error { return tx.ExpireList(bucket, key, 60) }))

	// The hook runs in the merge goroutine, so keep the error for later.
	var popped bool
	var popErr error
	mergeLegacyTestHookOnEntry = func(*core.Entry) {
		if popped {
			return
		}
		popped = true
		popErr = db.Update(func(tx *Tx) error {
			_, err := tx.LPop(bucket, key)
			clock.AdvanceTime(2 * time.Minute)
			return err
		})
	}
	defer func() { mergeLegacyTestHookOnEntry = nil }()
	require.NoError(t, db.Merge())
	require.True(t, popped)
	require.NoError(t, popErr)
	require.NoError(t, db.Close())

	db, err = Open(opts)
	require.NoError(t, err)
	require.NoError(t, db.View(func(tx *Tx) error {
		_, err := tx.LRange(bucket, key, 0, -1)
		require.ErrorIs(t, err, ErrListNotFound)
		return nil
	}))
	require.NoError(t, db.Close())
}
