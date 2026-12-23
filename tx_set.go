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
	"time"

	"github.com/nutsdb/nutsdb/internal/data"
	"github.com/nutsdb/nutsdb/internal/utils"
	"github.com/pkg/errors"
)

var (
	// ErrSetNotExist is returned when the key does not exist.
	ErrSetNotExist = data.ErrSetNotExist

	// ErrSetMemberNotExist is returned when the member of set does not exist
	ErrSetMemberNotExist = data.ErrSetMemberNotExist

	// ErrMemberEmpty is returned when the item received is nil
	ErrMemberEmpty = data.ErrMemberEmpty
)

func (tx *Tx) sPut(bucket string, key []byte, dataFlag uint16, values ...[]byte) error {

	if dataFlag == DataSetFlag {

		filter := make(map[uint32]struct{})

		b1, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket)
		if err != nil {
			return err
		}
		bucketId := b1.Id

		if set, ok := tx.db.Index.Set.exist(bucketId); ok {

			if _, ok := set.M[string(key)]; ok {
				for hash := range set.M[string(key)] {
					filter[hash] = struct{}{}
				}
			}

		}

		for _, value := range values {
			hash, err := utils.GetFnv32(value)
			if err != nil {
				return err
			}
			if _, ok := filter[hash]; !ok {
				filter[hash] = struct{}{}
				err := tx.put(bucket, key, value, Persistent, dataFlag, uint64(time.Now().Unix()), DataStructureSet)
				if err != nil {
					return err
				}
			}
		}

	} else {
		for _, value := range values {

			err := tx.put(bucket, key, value, Persistent, dataFlag, uint64(time.Now().Unix()), DataStructureSet)
			if err != nil {
				return err
			}

		}
	}

	return nil
}

// SAdd adds the specified members to the set stored int the bucket at given bucket,key and items.
func (tx *Tx) SAdd(bucket string, key []byte, items ...[]byte) error {
	if err := tx.checkTxIsClosed(); err != nil {
		return err
	}
	return tx.sPut(bucket, key, DataSetFlag, items...)
}

// SRem removes the specified members from the set stored int the bucket at given bucket,key and items.
func (tx *Tx) SRem(bucket string, key []byte, items ...[]byte) error {
	if err := tx.checkTxIsClosed(); err != nil {
		return err
	}

	b, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket)
	if err != nil {
		return err
	}
	bucketId := b.Id
	if set, ok := tx.db.Index.Set.exist(bucketId); ok {
		ok, err := set.SAreMembers(string(key), items...)
		if err != nil {
			return err
		}
		if !ok {
			return ErrSetMemberNotExist
		}
		return tx.sPut(bucket, key, DataDeleteFlag, items...)
	}
	return ErrBucketNotFound
}

// SAreMembers returns if the specified members are the member of the set int the bucket at given bucket,key and items.
func (tx *Tx) SAreMembers(bucket string, key []byte, items ...[]byte) (bool, error) {
	if err := tx.checkTxIsClosed(); err != nil {
		return false, err
	}
	b, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket)
	if err != nil {
		return false, err
	}
	bucketId := b.Id
	if set, ok := tx.db.Index.Set.exist(bucketId); ok {
		return set.SAreMembers(string(key), items...)
	}

	return false, ErrBucketNotFound
}

// SIsMember returns if member is a member of the set stored int the bucket at given bucket,key and item.
func (tx *Tx) SIsMember(bucket string, key, item []byte) (bool, error) {
	if err := tx.checkTxIsClosed(); err != nil {
		return false, err
	}
	b, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket)
	if err != nil {
		return false, err
	}
	bucketId := b.Id
	if set, ok := tx.db.Index.Set.exist(bucketId); ok {
		isMember, err := set.SIsMember(string(key), item)
		if err != nil {
			return false, err
		}
		return isMember, nil
	}

	return false, ErrBucketNotFound
}

// SMembers returns all the members of the set value stored int the bucket at given bucket and key.
func (tx *Tx) SMembers(bucket string, key []byte) ([][]byte, error) {
	if err := tx.checkTxIsClosed(); err != nil {
		return nil, err
	}
	b, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket)
	if err != nil {
		return nil, err
	}
	bucketId := b.Id
	if set, ok := tx.db.Index.Set.exist(bucketId); ok {
		items, err := set.SMembers(string(key))
		if err != nil {
			return nil, err
		}
		values := make([][]byte, len(items))
		for i, item := range items {
			value, err := tx.db.getValueByRecord(item)
			if err != nil {
				return nil, err
			}
			values[i] = value
		}

		return values, nil
	}

	return nil, ErrBucketNotFound

}

// SHasKey returns if the set in the bucket at given bucket and key.
func (tx *Tx) SHasKey(bucket string, key []byte) (bool, error) {
	if err := tx.checkTxIsClosed(); err != nil {
		return false, err
	}
	b, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket)
	if err != nil {
		return false, err
	}
	bucketId := b.Id
	if set, ok := tx.db.Index.Set.exist(bucketId); ok {
		return set.SHasKey(string(key)), nil
	}

	return false, ErrBucketNotFound
}

// SPop removes and returns one or more random elements from the set value store in the bucket at given bucket and key.
func (tx *Tx) SPop(bucket string, key []byte) ([]byte, error) {
	if err := tx.checkTxIsClosed(); err != nil {
		return nil, err
	}

	b, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket)
	if err != nil {
		return nil, err
	}
	bucketId := b.Id

	if set, ok := tx.db.Index.Set.exist(bucketId); ok {
		for _, items := range set.M[string(key)] {
			value, err := tx.db.getValueByRecord(items)
			if err != nil {
				return nil, err
			}
			err = tx.sPut(bucket, key, DataDeleteFlag, value)
			if err != nil {
				return nil, err
			}
			return value, err
		}
	}

	return nil, ErrBucketNotFound
}

// SCard returns the set cardinality (number of elements) of the set stored in the bucket at given bucket and key.
func (tx *Tx) SCard(bucket string, key []byte) (int, error) {
	if err := tx.checkTxIsClosed(); err != nil {
		return 0, err
	}
	b, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket)
	if err != nil {
		return 0, err
	}
	bucketId := b.Id
	if set, ok := tx.db.Index.Set.exist(bucketId); ok {
		return set.SCard(string(key)), nil
	}

	return 0, ErrBucketNotFound
}

// SDiffByOneBucket returns the members of the set resulting from the difference
// between the first set and all the successive sets in one bucket.
func (tx *Tx) SDiffByOneBucket(bucket string, key1, key2 []byte) ([][]byte, error) {
	if err := tx.checkTxIsClosed(); err != nil {
		return nil, err
	}
	b, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket)
	if err != nil {
		return nil, err
	}
	bucketId := b.Id
	if set, ok := tx.db.Index.Set.exist(bucketId); ok {
		items, err := set.SDiff(string(key1), string(key2))
		if err != nil {
			return nil, err
		}
		values := make([][]byte, len(items))
		for i, item := range items {
			value, err := tx.db.getValueByRecord(item)
			if err != nil {
				return nil, err
			}
			values[i] = value
		}
		return values, nil
	}

	return nil, ErrBucketNotFound
}

// SDiffByTwoBuckets returns the members of the set resulting from the difference
// between the first set and all the successive sets in two buckets.
func (tx *Tx) SDiffByTwoBuckets(bucket1 string, key1 []byte, bucket2 string, key2 []byte) ([][]byte, error) {
	if err := tx.checkTxIsClosed(); err != nil {
		return nil, err
	}

	var (
		set1, set2 *data.Set
		ok         bool
	)

	b1, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket1)
	if err != nil {
		return nil, err
	}
	bucketId1 := b1.Id

	b2, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket2)
	if err != nil {
		return nil, err
	}
	bucketId2 := b2.Id

	if set1, ok = tx.db.Index.Set.exist(bucketId1); !ok {
		return nil, ErrBucketAndKey(bucket1, key1)
	}

	if set2, ok = tx.db.Index.Set.exist(bucketId2); !ok {
		return nil, ErrBucketAndKey(bucket2, key2)
	}

	values := make([][]byte, 0)

	for hash, item := range set1.M[string(key1)] {
		if _, ok := set2.M[string(key2)][hash]; !ok {
			value, err := tx.db.getValueByRecord(item)
			if err != nil {
				return nil, err
			}
			values = append(values, value)
		}
	}

	return values, nil
}

// SMoveByOneBucket moves member from the set at source to the set at destination in one bucket.
func (tx *Tx) SMoveByOneBucket(bucket string, key1, key2, item []byte) (bool, error) {
	if err := tx.checkTxIsClosed(); err != nil {
		return false, err
	}

	b, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket)
	if err != nil {
		return false, err
	}
	bucketId := b.Id
	if set, ok := tx.db.Index.Set.exist(bucketId); ok {
		if !set.SHasKey(string(key1)) || !set.SHasKey(string(key2)) {
			return false, ErrSetNotExist
		}
		return tx.sMove(bucket, key1, bucket, key2, item)
	}

	return false, ErrBucket
}

// sMove records the move of item as a removal from the source set and an
// addition to the destination set, so that it is written on commit and
// discarded on rollback like every other change.
func (tx *Tx) sMove(srcBucket string, srcKey []byte, dstBucket string, dstKey, item []byte) (bool, error) {
	if !tx.writable {
		return false, ErrTxNotWritable
	}

	isMember, err := tx.SIsMember(srcBucket, srcKey, item)
	if err != nil {
		return false, err
	}
	if !isMember {
		return false, ErrSetMemberNotExist
	}

	if srcBucket == dstBucket && bytes.Equal(srcKey, dstKey) {
		return true, nil
	}

	if err := tx.sPut(dstBucket, dstKey, DataSetFlag, item); err != nil {
		return false, err
	}
	if err := tx.sPut(srcBucket, srcKey, DataDeleteFlag, item); err != nil {
		return false, err
	}

	return true, nil
}

// SMoveByTwoBuckets moves member from the set at source to the set at destination in two buckets.
func (tx *Tx) SMoveByTwoBuckets(bucket1 string, key1 []byte, bucket2 string, key2, item []byte) (bool, error) {
	if err := tx.checkTxIsClosed(); err != nil {
		return false, err
	}

	var (
		set1, set2 *data.Set
		ok         bool
	)

	b1, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket1)
	if err != nil {
		return false, err
	}
	bucketId1 := b1.Id

	b2, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket2)
	if err != nil {
		return false, err
	}
	bucketId2 := b2.Id

	if set1, ok = tx.db.Index.Set.exist(bucketId1); !ok {
		return false, ErrBucketAndKey(bucket1, key1)
	}

	if set2, ok = tx.db.Index.Set.exist(bucketId2); !ok {
		return false, ErrBucketAndKey(bucket2, key1)
	}

	if !set1.SHasKey(string(key1)) {
		return false, ErrNotFoundKeyInBucket(bucket1, key1)
	}

	if !set2.SHasKey(string(key2)) {
		return false, ErrNotFoundKeyInBucket(bucket2, key2)
	}

	return tx.sMove(bucket1, key1, bucket2, key2, item)
}

// SUnionByOneBucket the members of the set resulting from the union of all the given sets in one bucket.
func (tx *Tx) SUnionByOneBucket(bucket string, key1, key2 []byte) ([][]byte, error) {
	if err := tx.checkTxIsClosed(); err != nil {
		return nil, err
	}
	b1, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket)
	if err != nil {
		return nil, err
	}
	bucketId := b1.Id

	if set, ok := tx.db.Index.Set.exist(bucketId); ok {
		items, err := set.SUnion(string(key1), string(key2))
		if err != nil {
			return nil, err
		}

		values := make([][]byte, len(items))

		for i, item := range items {
			value, err := tx.db.getValueByRecord(item)
			if err != nil {
				return nil, err
			}
			values[i] = value
		}
		return values, nil
	}

	return nil, ErrBucket
}

// SUnionByTwoBuckets the members of the set resulting from the union of all the given sets in two buckets.
func (tx *Tx) SUnionByTwoBuckets(bucket1 string, key1 []byte, bucket2 string, key2 []byte) ([][]byte, error) {
	if err := tx.checkTxIsClosed(); err != nil {
		return nil, err
	}

	var (
		set1, set2 *data.Set
		ok         bool
	)
	b1, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket1)
	if err != nil {
		return nil, err
	}
	bucketId1 := b1.Id

	b2, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket2)
	if err != nil {
		return nil, err
	}
	bucketId2 := b2.Id

	if set1, ok = tx.db.Index.Set.exist(bucketId1); !ok {
		return nil, ErrBucketAndKey(bucket1, key1)
	}

	if set2, ok = tx.db.Index.Set.exist(bucketId2); !ok {
		return nil, ErrBucketAndKey(bucket2, key2)
	}

	if !set1.SHasKey(string(key1)) {
		return nil, ErrNotFoundKeyInBucket(bucket1, key1)
	}

	if !set2.SHasKey(string(key2)) {
		return nil, ErrNotFoundKeyInBucket(bucket2, key2)
	}

	values := make([][]byte, 0)

	for _, r := range set1.M[string(key1)] {
		value, err := tx.db.getValueByRecord(r)
		if err != nil {
			return nil, err
		}
		values = append(values, value)
	}

	for hash, r := range set2.M[string(key2)] {
		if _, ok := set1.M[string(key1)][hash]; !ok {
			value, err := tx.db.getValueByRecord(r)
			if err != nil {
				return nil, err
			}
			values = append(values, value)
		}
	}

	return values, nil
}

// SKeys find all keys matching a given pattern
func (tx *Tx) SKeys(bucket, pattern string, f func(key string) bool) error {
	if err := tx.checkTxIsClosed(); err != nil {
		return err
	}
	b, err := tx.db.bucketMgr.GetBucket(DataStructureSet, bucket)
	if err != nil {
		return err
	}
	bucketId := b.Id
	if set, ok := tx.db.Index.Set.exist(bucketId); !ok {
		return ErrBucket
	} else {
		for key := range set.M {
			if end, err := utils.MatchForRange(pattern, key, f); end || err != nil {
				return err
			}
		}
	}
	return nil
}

// ErrBucketAndKey returns when bucket or key not found.
func ErrBucketAndKey(bucket string, key []byte) error {
	return errors.Wrapf(ErrBucketNotFound, "bucket:%s, key:%s", bucket, key)
}

// ErrNotFoundKeyInBucket returns when key not in the bucket.
func ErrNotFoundKeyInBucket(bucket string, key []byte) error {
	return errors.Wrapf(ErrNotFoundKey, "%s is not found in %s", key, bucket)
}
