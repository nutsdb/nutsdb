package nutsdb

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// A merge rewrites live sorted set members with an unchanged score. The index
// must follow them to the new file: otherwise reads fail in
// HintKeyAndRAMIdxMode, and the next merge drops the members as stale.
func TestMerge_SortedSetSurvivesRepeatedMerges(t *testing.T) {
	const bucket, kvBucket = "zset", "kv"
	key := []byte("key")

	for _, mode := range []EntryIdxMode{HintKeyValAndRAMIdxMode, HintKeyAndRAMIdxMode} {
		for _, mergeV2 := range []bool{false, true} {
			t.Run(fmt.Sprintf("mode=%d/mergeV2=%v", mode, mergeV2), func(t *testing.T) {
				opts := DefaultOptions
				opts.Dir = t.TempDir()
				opts.SegmentSize = 2 * KB
				opts.EntryIdxMode = mode
				opts.EnableMergeV2 = mergeV2

				db, err := Open(opts)
				require.NoError(t, err)
				defer func() { _ = db.Close() }()

				require.NoError(t, db.Update(func(tx *Tx) error {
					if err := tx.NewKVBucket(kvBucket); err != nil {
						return err
					}
					return tx.NewSortSetBucket(bucket)
				}))
				require.NoError(t, db.Update(func(tx *Tx) error {
					for i, member := range []string{"a", "b", "c"} {
						if err := tx.ZAdd(bucket, key, float64(i), []byte(member)); err != nil {
							return err
						}
					}
					return nil
				}))

				checkMembers := func(when string) {
					t.Helper()
					require.NoError(t, db.View(func(tx *Tx) error {
						members, err := tx.ZRangeByRank(bucket, key, 1, -1)
						require.NoError(t, err, when)
						require.Len(t, members, 3, when)
						for i, member := range []string{"a", "b", "c"} {
							require.Equal(t, member, string(members[i].Value), when)
							require.Equal(t, float64(i), members[i].Score, when)
						}
						return nil
					}))
				}

				for round := 1; round <= 2; round++ {
					// Every value takes most of a segment, so a merge is needed.
					for i := 0; i < 3; i++ {
						require.NoError(t, db.Update(func(tx *Tx) error {
							return tx.Put(kvBucket, []byte{byte(i)}, make([]byte, 1500), Persistent)
						}))
					}
					require.NoError(t, db.Merge())
					checkMembers(fmt.Sprintf("after merge %d", round))
				}

				require.NoError(t, db.Close())
				db, err = Open(opts)
				require.NoError(t, err)
				checkMembers("after reopen")
			})
		}
	}
}
