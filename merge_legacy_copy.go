package nutsdb

import (
	"github.com/nutsdb/nutsdb/internal/core"
	"github.com/nutsdb/nutsdb/internal/data"
	"github.com/nutsdb/nutsdb/internal/utils"
	"github.com/xujiajun/utils/strconv2"
)

// legacyMergeState describes a running mergeLegacy.
//
// mergeLegacy copies the live entries one by one to the active file, and other
// transactions append to the same file in between. Once the old files are
// removed, a removal such as LPop or ZPopMin is replayed on top of only those
// entries that had been copied before it, so it would take away a different
// element, or find nothing to remove and make Open fail. That is why the rest
// of the key is copied right before the first such removal, in the same
// transaction (see copyForLegacyMerge).
type legacyMergeState struct {
	startFileID int64 // files with a lower ID are being merged
	copied      map[legacyMergeKey]struct{}
}

// legacyMergeKey identifies one list or sorted set.
type legacyMergeKey struct {
	ds       core.Ds
	bucketID core.BucketId
	key      string
}

func newLegacyMergeState(startFileID int64) *legacyMergeState {
	return &legacyMergeState{
		startFileID: startFileID,
		copied:      make(map[legacyMergeKey]struct{}),
	}
}

// removalTarget returns the list or sorted set an entry removes elements from.
// The effect of these entries depends on the content of the key at replay.
func removalTarget(entry *core.Entry) (legacyMergeKey, bool) {
	target := legacyMergeKey{ds: entry.Meta.Ds, bucketID: entry.Meta.BucketId, key: string(entry.Key)}

	switch entry.Meta.Ds {
	case DataStructureList:
		switch entry.Meta.Flag {
		case DataLPopFlag, DataRPopFlag, DataLRemFlag, DataLRemByIndex:
			return target, true
		case DataLTrimFlag:
			target.key, _ = listEntryUserKey(entry)
			return target, true
		}
	case DataStructureSortedSet:
		switch entry.Meta.Flag {
		case DataZRemFlag, DataZRemRangeByRankFlag, DataZPopMaxFlag, DataZPopMinFlag:
			return target, true
		}
	}
	return target, false
}

// copyForLegacyMerge returns copies of the live entries that are still only in
// the files being merged, for every list and sorted set the given entries
// remove something from. The caller must hold db.mu, write the copies in front
// of the entries, and mark the returned keys as copied once that has worked.
// It returns nothing when no legacy merge is running.
func (tx *Tx) copyForLegacyMerge(entries []*core.Entry) ([]*core.Entry, map[legacyMergeKey]struct{}, error) {
	state := tx.db.legacyMerge
	if state == nil {
		return nil, nil, nil
	}

	var copies []*core.Entry
	keys := make(map[legacyMergeKey]struct{})
	for _, entry := range entries {
		target, ok := removalTarget(entry)
		if !ok {
			continue
		}
		if _, ok := state.copied[target]; ok {
			continue
		}
		if _, ok := keys[target]; ok {
			continue
		}

		add := func(flag uint16, key, value []byte, ttl uint32, timestamp uint64) {
			meta := core.NewMetaData().WithTimeStamp(timestamp).WithKeySize(uint32(len(key))).
				WithValueSize(uint32(len(value))).WithFlag(flag).WithTTL(ttl).WithStatus(UnCommitted).
				WithDs(target.ds).WithTxID(tx.id).WithBucketId(target.bucketID)
			e := core.NewEntry().WithKey(key).WithMeta(meta).WithValue(value)
			copies = append(copies, e)
			tx.size += e.Size()
		}

		if target.ds == DataStructureList {
			// The TTL of a list is an entry of its own. The merge skips it if
			// the list expires first, so it has to go with the elements.
			if list, ok := tx.db.Index.List.exist(target.bucketID); ok && list.TTL[target.key] > 0 {
				ttl := []byte(strconv2.Int64ToStr(int64(list.TTL[target.key])))
				add(DataExpireListFlag, []byte(target.key), ttl, Persistent, list.TimeStamp[target.key])
			}
		}
		for _, record := range tx.db.liveRecords(target) {
			if record.FileID >= state.startFileID {
				continue
			}
			value, err := tx.db.getValueByRecord(record)
			if err != nil {
				return nil, nil, err
			}
			add(copyFlag(target.ds, record), record.Key, value, record.TTL, record.Timestamp)
		}
		keys[target] = struct{}{}
	}
	return copies, keys, nil
}

// liveRecords returns the records the index holds for a list or sorted set. A
// list may have expired since the removal was made. Its records are still
// needed then, because the removal is written and replayed all the same.
func (db *DB) liveRecords(target legacyMergeKey) []*core.Record {
	if target.ds == DataStructureList {
		list, ok := db.Index.List.exist(target.bucketID)
		if !ok {
			return nil
		}
		items, ok := list.Items[target.key]
		if !ok {
			return nil
		}
		return items.All()
	}

	sortedSet, ok := db.Index.SortedSet.exist(target.bucketID)
	if !ok {
		return nil
	}
	sl, ok := sortedSet.M[target.key]
	if !ok {
		return nil
	}
	records := make([]*core.Record, 0, len(sl.dict))
	for _, node := range sl.dict {
		records = append(records, node.record)
	}
	return records
}

// copyFlag returns the flag to write a live record with. Lists only keep the
// sequence number of an element: LPush numbers go down from InitialListSeq,
// RPush numbers go up from there.
func copyFlag(ds core.Ds, record *core.Record) core.DataFlag {
	if ds == DataStructureSortedSet {
		return DataZAddFlag
	}
	if _, seq := utils.DecodeListKey(record.Key); seq <= data.InitialListSeq {
		return DataLPushFlag
	}
	return DataRPushFlag
}
