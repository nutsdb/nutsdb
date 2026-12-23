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
	"errors"
	"fmt"
	"testing"

	"github.com/nutsdb/nutsdb/internal/testutils"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTx_SAdd(t *testing.T) {
	bucket := "bucket"

	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureSet, bucket, nil)
		txSAdd(t, db, bucket, []byte(""), []byte("val1"), ErrKeyEmpty, nil)

		key := testutils.GetTestBytes(0)
		num := 10
		for i := 0; i < num; i++ {
			txSAdd(t, db, bucket, key, testutils.GetTestBytes(i), nil, nil)
		}

		for i := 0; i < num; i++ {
			txSIsMember(t, db, bucket, key, testutils.GetTestBytes(i), true)
		}

		txSIsMember(t, db, bucket, key, testutils.GetTestBytes(num), false)
	})
}

func TestTx_SRem(t *testing.T) {
	bucket := "bucket"

	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureSet, bucket, nil)
		key := []byte("key1")
		val1 := []byte("one")
		val2 := []byte("two")
		val3 := []byte("three")

		txSAdd(t, db, bucket, key, val1, nil, nil)
		txSAdd(t, db, bucket, key, val2, nil, nil)
		txSAdd(t, db, bucket, key, val3, nil, nil)

		txSRem(t, db, bucket, key, val3, nil)

		txSIsMember(t, db, bucket, key, val1, true)
		txSIsMember(t, db, bucket, key, val2, true)
		txSIsMember(t, db, bucket, key, val3, false)
	})
}

func TestTx_SRem2(t *testing.T) {

	bucket := "bucket"
	key := testutils.GetTestBytes(0)
	val1 := testutils.GetTestBytes(0)
	val2 := testutils.GetTestBytes(1)

	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureSet, bucket, nil)
		txSAdd(t, db, bucket, key, val1, nil, nil)
		txSAdd(t, db, bucket, key, val2, nil, nil)

		txSRem(t, db, bucket, key, val1, nil)
		txSRem(t, db, bucket, key, val1, ErrSetMemberNotExist)

		txSRem(t, db, bucket, key, val2, nil)

		txSAreMembers(t, db, bucket, key, false, val1, val2)
	})
}

func TestTx_SMembers(t *testing.T) {
	bucket := "bucket"
	fakeBucket := "fake_bucket"
	key := testutils.GetTestBytes(0)
	val1 := testutils.GetTestBytes(0)
	val2 := testutils.GetTestBytes(1)

	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureSet, bucket, nil)
		txSAdd(t, db, bucket, key, val1, nil, nil)
		txSAdd(t, db, bucket, key, val2, nil, nil)

		txSMembers(t, db, bucket, key, 2, nil)

		txSIsMember(t, db, bucket, key, val1, true)
		txSIsMember(t, db, bucket, key, val1, true)

		txSMembers(t, db, fakeBucket, key, 0, ErrBucketNotExist)
	})
}

func TestTx_SCard(t *testing.T) {
	bucket := "bucket"
	fakeBucket := "fake_bucket"
	key := testutils.GetTestBytes(0)
	val1 := testutils.GetTestBytes(1)
	val2 := testutils.GetTestBytes(2)
	val3 := testutils.GetTestBytes(3)

	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureSet, bucket, nil)
		txSAdd(t, db, bucket, key, val1, nil, nil)
		txSAdd(t, db, bucket, key, val2, nil, nil)
		txSAdd(t, db, bucket, key, val3, nil, nil)

		txSCard(t, db, bucket, key, 3, nil)

		txSCard(t, db, fakeBucket, key, 0, ErrBucketNotExist)
	})
}

func TestTx_SDiffByOneBucket(t *testing.T) {
	bucket := "bucket"
	fakeBucket := "fake_bucket"
	key1 := testutils.GetTestBytes(0)
	key2 := testutils.GetTestBytes(1)
	key3 := testutils.GetTestBytes(2)
	val1 := testutils.GetTestBytes(1)
	val2 := testutils.GetTestBytes(2)
	val3 := testutils.GetTestBytes(3)
	val4 := testutils.GetTestBytes(4)
	val5 := testutils.GetTestBytes(5)

	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureSet, bucket, nil)
		txSAdd(t, db, bucket, key1, val1, nil, nil)
		txSAdd(t, db, bucket, key1, val2, nil, nil)
		txSAdd(t, db, bucket, key1, val3, nil, nil)

		txSAdd(t, db, bucket, key2, val3, nil, nil)
		txSAdd(t, db, bucket, key2, val4, nil, nil)
		txSAdd(t, db, bucket, key2, val5, nil, nil)

		diff := [][]byte{val1, val2}
		txSDiffByOneBucket(t, db, bucket, key1, key2, diff, nil)
		txSDiffByOneBucket(t, db, fakeBucket, key2, key1, nil, ErrBucketNotExist)

		txSAdd(t, db, bucket, key3, val1, nil, nil)
		txSAdd(t, db, bucket, key3, val2, nil, nil)

		for _, val := range diff {
			txSIsMember(t, db, bucket, key3, val, true)
		}
	})
}

func TestTx_SDiffByTwoBuckets(t *testing.T) {
	bucket1 := "bucket1"
	bucket2 := "bucket2"
	bucket3 := "bucket3"
	fakeBucket := "fake_bucket_%d"
	key1 := testutils.GetTestBytes(0)
	key2 := testutils.GetTestBytes(1)
	key3 := testutils.GetTestBytes(2)
	val1 := testutils.GetTestBytes(1)
	val2 := testutils.GetTestBytes(2)
	val3 := testutils.GetTestBytes(3)
	val4 := testutils.GetTestBytes(4)
	val5 := testutils.GetTestBytes(5)

	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureSet, bucket1, nil)
		txCreateBucket(t, db, DataStructureSet, bucket2, nil)
		txCreateBucket(t, db, DataStructureSet, bucket3, nil)

		txSAdd(t, db, bucket1, key1, val1, nil, nil)
		txSAdd(t, db, bucket1, key1, val2, nil, nil)
		txSAdd(t, db, bucket1, key1, val3, nil, nil)

		txSAdd(t, db, bucket2, key2, val3, nil, nil)
		txSAdd(t, db, bucket2, key2, val4, nil, nil)
		txSAdd(t, db, bucket2, key2, val5, nil, nil)

		diff := [][]byte{val1, val2}
		txSDiffByTwoBucket(t, db, bucket1, key1, bucket2, key2, diff, nil)

		txSDiffByTwoBucket(t, db, fmt.Sprintf(fakeBucket, 1), key1, bucket2, key2, nil, ErrBucketNotExist)
		txSDiffByTwoBucket(t, db, bucket1, key1, fmt.Sprintf(fakeBucket, 2), key2, nil, ErrBucketNotExist)

		txSAdd(t, db, bucket3, key3, val1, nil, nil)
		txSAdd(t, db, bucket3, key3, val2, nil, nil)

		for _, val := range diff {
			txSIsMember(t, db, bucket3, key3, val, true)
		}
	})
}

func TestTx_SPop(t *testing.T) {
	bucket := "bucket"
	fakeBucket := "fake_bucket"
	key := testutils.GetTestBytes(0)
	val1 := testutils.GetTestBytes(1)
	val2 := testutils.GetTestBytes(2)
	val3 := testutils.GetTestBytes(3)

	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureSet, bucket, nil)
		txSAdd(t, db, bucket, key, val1, nil, nil)
		txSAdd(t, db, bucket, key, val2, nil, nil)
		txSAdd(t, db, bucket, key, val3, nil, nil)

		txSCard(t, db, bucket, key, 3, nil)
		txSPop(t, db, bucket, key, nil)
		txSCard(t, db, bucket, key, 2, nil)

		txSPop(t, db, fakeBucket, key, ErrBucketNotExist)
	})

}

func TestTx_SMoveByOneBucket(t *testing.T) {
	bucket := "bucket"
	fakeBucket := "fake_bucket"
	key1 := testutils.GetTestBytes(0)
	key2 := testutils.GetTestBytes(1)
	val1 := testutils.GetTestBytes(1)
	val2 := testutils.GetTestBytes(2)
	val3 := testutils.GetTestBytes(3)

	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureSet, bucket, nil)
		txSAdd(t, db, bucket, key1, val1, nil, nil)
		txSAdd(t, db, bucket, key1, val2, nil, nil)

		txSAdd(t, db, bucket, key2, val3, nil, nil)

		txSMoveByOneBucket(t, db, bucket, key1, key2, val2, true, nil)
		txSIsMember(t, db, bucket, key1, val2, false)
		txSIsMember(t, db, bucket, key2, val2, true)

		txSMoveByOneBucket(t, db, fakeBucket, key1, key2, val2, false, ErrBucketNotExist)
	})
}

func TestTx_SMoveByTwoBuckets(t *testing.T) {
	bucket1 := "bucket1"
	bucket2 := "bucket2"
	fakeBucket := "fake_bucket_%d"
	key1 := testutils.GetTestBytes(0)
	key2 := testutils.GetTestBytes(1)
	fakeKey1 := testutils.GetTestBytes(2)
	fakeKey2 := testutils.GetTestBytes(3)
	val1 := testutils.GetTestBytes(1)
	val2 := testutils.GetTestBytes(2)
	val3 := testutils.GetTestBytes(3)

	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureSet, bucket1, nil)
		txCreateBucket(t, db, DataStructureSet, bucket2, nil)
		txSAdd(t, db, bucket1, key1, val1, nil, nil)
		txSAdd(t, db, bucket1, key1, val2, nil, nil)

		txSAdd(t, db, bucket2, key2, val3, nil, nil)

		txSMoveByTwoBuckets(t, db, bucket1, key1, bucket2, key2, val2, true, nil)
		txSIsMember(t, db, bucket1, key1, val2, false)
		txSIsMember(t, db, bucket2, key2, val2, true)

		txSMoveByTwoBuckets(t, db, bucket1, fakeKey1, bucket2, key2, val2, false, ErrNotFoundKey)
		txSMoveByTwoBuckets(t, db, bucket1, key1, bucket2, fakeKey2, val2, false, ErrNotFoundKey)
		txSMoveByTwoBuckets(t, db, fmt.Sprintf(fakeBucket, 1), key1, bucket2, key2, val2, false, ErrBucketNotExist)
		txSMoveByTwoBuckets(t, db, bucket1, key1, fmt.Sprintf(fakeBucket, 2), key2, val2, false, ErrBucketNotExist)
		txSMoveByTwoBuckets(t, db, fmt.Sprintf(fakeBucket, 1), key1, fmt.Sprintf(fakeBucket, 2), key2, val2, false, ErrBucketNotExist)
	})
}

func TestTx_SMove_CommitRollbackAndReopen(t *testing.T) {
	src, dst := []byte("src"), []byte("dst")
	item, other := []byte("item"), []byte("other")

	moves := map[string]struct {
		dstBucket string
		move      func(tx *Tx, dstKey, item []byte) (bool, error)
	}{
		"one bucket": {"bucket1", func(tx *Tx, dstKey, item []byte) (bool, error) {
			return tx.SMoveByOneBucket("bucket1", src, dstKey, item)
		}},
		"two buckets": {"bucket2", func(tx *Tx, dstKey, item []byte) (bool, error) {
			return tx.SMoveByTwoBuckets("bucket1", src, "bucket2", dstKey, item)
		}},
	}

	for name, tt := range moves {
		t.Run(name, func(t *testing.T) {
			opts := DefaultOptions
			opts.Dir = t.TempDir()
			db, err := Open(opts)
			require.NoError(t, err)

			check := func(moved bool) {
				t.Helper()
				require.NoError(t, db.View(func(tx *Tx) error {
					srcItems, err := tx.SMembers("bucket1", src)
					require.NoError(t, err)
					dstItems, err := tx.SMembers(tt.dstBucket, dst)
					require.NoError(t, err)
					if moved {
						assert.ElementsMatch(t, [][]byte{other}, srcItems)
						assert.ElementsMatch(t, [][]byte{item, other}, dstItems)
					} else {
						assert.ElementsMatch(t, [][]byte{item, other}, srcItems)
						assert.ElementsMatch(t, [][]byte{other}, dstItems)
					}
					return nil
				}))
			}

			txCreateBucket(t, db, DataStructureSet, "bucket1", nil)
			txCreateBucket(t, db, DataStructureSet, "bucket2", nil)
			require.NoError(t, db.Update(func(tx *Tx) error {
				if err := tx.SAdd("bucket1", src, item, other); err != nil {
					return err
				}
				return tx.SAdd(tt.dstBucket, dst, other)
			}))

			// A rolled back move leaves both sets alone.
			tx, err := db.Begin(true)
			require.NoError(t, err)
			ok, err := tt.move(tx, dst, item)
			require.NoError(t, err)
			require.True(t, ok)
			require.NoError(t, tx.Rollback())
			check(false)

			// A read-only transaction cannot move anything.
			require.NoError(t, db.View(func(tx *Tx) error {
				_, err := tt.move(tx, dst, item)
				assert.ErrorIs(t, err, ErrTxNotWritable)
				return nil
			}))
			check(false)

			require.NoError(t, db.Update(func(tx *Tx) error {
				_, err := tt.move(tx, dst, []byte("missing"))
				assert.ErrorIs(t, err, ErrSetMemberNotExist)
				_, err = tt.move(tx, dst, item)
				return err
			}))
			check(true)

			require.NoError(t, db.Close())
			db, err = Open(opts)
			require.NoError(t, err)
			check(true)
			require.NoError(t, db.Close())
		})
	}

	// Moving a member onto its own set keeps it.
	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureSet, "bucket", nil)
		txSAdd(t, db, "bucket", src, item, nil, nil)
		txSMoveByOneBucket(t, db, "bucket", src, src, item, true, nil)
		txSMoveByTwoBuckets(t, db, "bucket", src, "bucket", src, item, true, nil)
		txSIsMember(t, db, "bucket", src, item, true)
	})
}

func TestTx_SUnionByOneBucket(t *testing.T) {
	bucket := "bucket"
	fakeBucket := "fake_bucket"
	key1 := testutils.GetTestBytes(0)
	key2 := testutils.GetTestBytes(1)
	key3 := testutils.GetTestBytes(2)

	val1 := testutils.GetTestBytes(1)
	val2 := testutils.GetTestBytes(2)
	val3 := testutils.GetTestBytes(3)
	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureSet, bucket, nil)
		txSAdd(t, db, bucket, key1, val1, nil, nil)
		txSAdd(t, db, bucket, key1, val2, nil, nil)
		txSAdd(t, db, bucket, key2, val3, nil, nil)
		txSAdd(t, db, bucket, key3, val1, nil, nil)
		txSAdd(t, db, bucket, key3, val2, nil, nil)
		txSAdd(t, db, bucket, key3, val3, nil, nil)

		all := [][]byte{val1, val2, val3}
		txSUnionByOneBucket(t, db, bucket, key1, key2, all, nil)
		for _, item := range all {
			txSIsMember(t, db, bucket, key3, item, true)
		}

		txSUnionByOneBucket(t, db, fakeBucket, key1, key2, nil, ErrBucketNotExist)
	})
}

func TestTx_SUnionByTwoBuckets(t *testing.T) {
	bucket1 := "bucket1"
	bucket2 := "bucket2"
	fakeBucket := "fake_bucket_%d"
	key1 := testutils.GetTestBytes(0)
	key2 := testutils.GetTestBytes(1)
	fakeKey1 := testutils.GetTestBytes(2)
	fakeKey2 := testutils.GetTestBytes(3)
	val1 := testutils.GetTestBytes(1)
	val2 := testutils.GetTestBytes(2)
	val3 := testutils.GetTestBytes(3)

	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureSet, bucket1, nil)
		txCreateBucket(t, db, DataStructureSet, bucket2, nil)
		txSAdd(t, db, bucket1, key1, val1, nil, nil)
		txSAdd(t, db, bucket1, key1, val2, nil, nil)
		txSAdd(t, db, bucket2, key2, val3, nil, nil)

		all := [][]byte{val1, val2, val3}
		txSUnionByTwoBuckets(t, db, bucket1, key1, bucket2, key2, all, nil)

		txSUnionByTwoBuckets(t, db, fmt.Sprintf(fakeBucket, 1), key1, bucket2, key2, nil, ErrBucketNotExist)
		txSUnionByTwoBuckets(t, db, bucket1, key1, fmt.Sprintf(fakeBucket, 2), key2, nil, ErrBucketNotExist)
		txSUnionByTwoBuckets(t, db, bucket1, fakeKey1, bucket2, key2, nil, ErrNotFoundKey)
		txSUnionByTwoBuckets(t, db, bucket1, key1, bucket2, fakeKey2, nil, ErrNotFoundKey)
	})
}

func TestTx_SHasKey(t *testing.T) {
	bucket := "bucket"
	fakeBucket := "fake_bucket"
	key := testutils.GetTestBytes(0)

	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureSet, bucket, nil)
		txSAdd(t, db, bucket, key, testutils.GetTestBytes(1), nil, nil)

		txSHasKey(t, db, bucket, key, true)
		txSHasKey(t, db, fakeBucket, key, false)
	})
}

func TestTx_SIsMember(t *testing.T) {
	bucket := "bucket"
	fakeBucket := "fake_bucket"
	key := testutils.GetTestBytes(0)
	fakeKey := testutils.GetTestBytes(1)
	val := testutils.GetTestBytes(0)
	fakeVal := testutils.GetTestBytes(1)

	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureSet, bucket, nil)
		txSAdd(t, db, bucket, key, val, nil, nil)

		txSIsMember(t, db, bucket, key, val, true)
		txSIsMember(t, db, bucket, key, fakeVal, false)
		txSIsMember(t, db, bucket, fakeKey, val, false)
		txSIsMember(t, db, fakeBucket, fakeKey, val, false)
	})
}

func TestTx_SAreMembers(t *testing.T) {
	bucket := "bucket"
	fakeBucket := "fake_bucket"
	key := testutils.GetTestBytes(0)
	fakeKey := testutils.GetTestBytes(1)
	val1 := testutils.GetTestBytes(0)
	val2 := testutils.GetTestBytes(1)
	fakeVal := testutils.GetTestBytes(2)

	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureSet, bucket, nil)
		txSAdd(t, db, bucket, key, val1, nil, nil)
		txSAdd(t, db, bucket, key, val2, nil, nil)

		txSAreMembers(t, db, bucket, key, true)
		txSAreMembers(t, db, bucket, key, true, val1)
		txSAreMembers(t, db, bucket, key, true, val2)
		txSAreMembers(t, db, bucket, key, true, val1, val2)
		txSAreMembers(t, db, bucket, key, false, fakeVal)
		txSAreMembers(t, db, bucket, fakeKey, false, val1)
		txSAreMembers(t, db, fakeBucket, key, false, val1)
	})
}

func TestTx_SKeys(t *testing.T) {
	bucket := "bucket"
	key := "key_%d"
	val := testutils.GetTestBytes(0)

	runNutsDBTest(t, nil, func(t *testing.T, db *DB) {
		txCreateBucket(t, db, DataStructureSet, bucket, nil)
		num := 3
		for i := 0; i < num; i++ {
			txSAdd(t, db, bucket, []byte(fmt.Sprintf(key, i)), val, nil, nil)
		}

		var keys []string
		txSKeys(t, db, bucket, "*", func(key string) bool {
			keys = append(keys, key)
			return true
		}, num, nil)

		keys = []string{}
		txSKeys(t, db, bucket, "*", func(key string) bool {
			keys = append(keys, key)
			return len(keys) != num-1
		}, num-1, nil)

		keys = []string{}
		txSKeys(t, db, bucket, "fake_key*", func(key string) bool {
			keys = append(keys, key)
			return true
		}, 0, nil)
	})
}

func TestErrBucketAndKey(t *testing.T) {

	got := ErrBucketAndKey("foo", []byte("bar"))

	assert.True(t,
		errors.Is(got, ErrBucketNotFound))
}

func TestErrNotFoundKeyInBucket(t *testing.T) {

	got := ErrNotFoundKeyInBucket("foo", []byte("bar"))

	assert.True(t,
		errors.Is(got, ErrNotFoundKey))
}
