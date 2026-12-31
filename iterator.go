// Copyright 2023 The nutsdb Author. All rights reserved.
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
	"github.com/nutsdb/nutsdb/internal/core"
	"github.com/tidwall/btree"
)

type Iterator struct {
	tx      *Tx
	options IteratorOptions
	iter    btree.IterG[*core.Item[core.Record]]
	// Cached current item to avoid repeated iter.Item() calls
	currentItem *core.Item[core.Record]
	// Track validity state to avoid unnecessary checks
	valid bool
	// Bucket of the iterated tree, needed to report expired keys
	bucketId core.BucketId
}

type IteratorOptions struct {
	Reverse bool
}

// Returns a new iterator.
// The Release method must be called when finished with the iterator.
func NewIterator(tx *Tx, bucket string, options IteratorOptions) *Iterator {
	b, err := tx.db.bucketMgr.GetBucket(DataStructureBTree, bucket)
	if err != nil {
		return nil
	}
	iterator := &Iterator{
		tx:       tx,
		bucketId: b.Id,
		options:  options,
		iter:     tx.db.Index.BTree.GetWithDefault(b.Id).Iter(),
	}

	// Initialize position and cache the first item
	iterator.Rewind()

	return iterator
}

func (it *Iterator) Rewind() bool {
	if it.options.Reverse {
		return it.settle(it.iter.Last())
	}
	return it.settle(it.iter.First())
}

func (it *Iterator) Seek(key []byte) bool {
	return it.settle(it.iter.Seek(&core.Item[core.Record]{Key: key}))
}

func (it *Iterator) Next() bool {
	if !it.valid {
		return false
	}

	if it.options.Reverse {
		return it.settle(it.iter.Prev())
	}
	return it.settle(it.iter.Next())
}

// settle caches the item the underlying iterator is positioned at. Expired
// items are stepped over in the iteration direction, the same way Get and
// the range scans filter them out.
func (it *Iterator) settle(positioned bool) bool {
	checker := it.tx.db.ttlService.GetChecker()

	for positioned {
		item := it.iter.Item()
		if checker.FilterExpiredRecord(it.bucketId, item.Key, item.Record, DataStructureBTree) {
			it.currentItem = item
			it.valid = true
			return true
		}

		if it.options.Reverse {
			positioned = it.iter.Prev()
		} else {
			positioned = it.iter.Next()
		}
	}

	it.currentItem = nil
	it.valid = false
	return false
}

func (it *Iterator) Valid() bool {
	return it.valid
}

func (it *Iterator) Key() []byte {
	if !it.valid {
		return nil
	}
	return it.currentItem.Key
}

func (it *Iterator) Value() ([]byte, error) {
	if !it.valid {
		return nil, ErrKeyNotFound
	}
	return it.tx.db.getValueByRecord(it.currentItem.Record)
}

// Item returns the current item (key + record) if valid
// This is useful for advanced use cases that need direct access to the record
func (it *Iterator) Item() *core.Item[core.Record] {
	if !it.valid {
		return nil
	}
	return it.currentItem
}

func (it *Iterator) Release() {
	it.iter.Release()
	it.currentItem = nil
	it.valid = false
}
