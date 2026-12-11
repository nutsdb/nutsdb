package nutsdb

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/nutsdb/nutsdb/internal/core"
)

func newPendingTestEntry(key, value string) *core.Entry {
	return core.NewEntry().
		WithKey([]byte(key)).
		WithValue([]byte(value)).
		WithMeta(core.NewMetaData().WithTTL(Persistent))
}

func TestPendingEntryListSubmitBTree(t *testing.T) {
	pending := newPendingEntriesList()

	pending.submitEntry(DataStructureBTree, "bucket", newPendingTestEntry("key", "v1"))
	pending.submitEntry(DataStructureBTree, "bucket", newPendingTestEntry("key", "v2"))
	pending.submitEntry(DataStructureBTree, "other", newPendingTestEntry("key", "v3"))

	// A key submitted again in the same bucket replaces the earlier entry.
	require.Equal(t, 2, pending.size)
	require.Len(t, pending.toList(), 2)

	e, err := pending.Get(DataStructureBTree, "bucket", []byte("key"))
	require.NoError(t, err)
	require.Equal(t, []byte("v2"), e.Value)

	e, err = pending.Get(DataStructureBTree, "other", []byte("key"))
	require.NoError(t, err)
	require.Equal(t, []byte("v3"), e.Value)

	_, err = pending.Get(DataStructureBTree, "bucket", []byte("missing"))
	require.ErrorIs(t, err, ErrKeyNotFound)

	_, err = pending.Get(DataStructureBTree, "missing", []byte("key"))
	require.ErrorIs(t, err, ErrBucketNotFound)
}

func TestPendingEntryListSubmitOtherDataStructures(t *testing.T) {
	for _, ds := range []core.Ds{DataStructureList, DataStructureSet, DataStructureSortedSet} {
		pending := newPendingEntriesList()

		pending.submitEntry(ds, "bucket", newPendingTestEntry("key", "v1"))
		pending.submitEntry(ds, "bucket", newPendingTestEntry("key", "v2"))
		pending.submitEntry(ds, "other", newPendingTestEntry("key", "v3"))

		// Every submit is kept, even for the same key.
		require.Equal(t, 3, pending.size)
		require.Len(t, pending.toList(), 3)
		require.Len(t, pending.entries[ds]["bucket"], 2)

		e, err := pending.Get(ds, "bucket", []byte("key"))
		require.NoError(t, err)
		require.Equal(t, []byte("v1"), e.Value)

		_, err = pending.Get(ds, "bucket", []byte("missing"))
		require.ErrorIs(t, err, ErrKeyNotFound)

		_, err = pending.Get(ds, "missing", []byte("key"))
		require.ErrorIs(t, err, ErrKeyNotFound)
	}

	pending := newPendingEntriesList()
	_, err := pending.Get(DataStructureList, "bucket", []byte("key"))
	require.ErrorIs(t, err, ErrBucketNotFound)
}

func TestPendingEntryListGetTTL(t *testing.T) {
	pending := newPendingEntriesList()

	pending.submitEntry(DataStructureBTree, "bucket", newPendingTestEntry("persistent", "v"))

	withTTL := newPendingTestEntry("ttl", "v")
	withTTL.Meta.WithTimeStamp(uint64(time.Now().UnixMilli())).WithTTL(100)
	pending.submitEntry(DataStructureBTree, "bucket", withTTL)

	ttl, err := pending.GetTTL(DataStructureBTree, "bucket", []byte("persistent"))
	require.NoError(t, err)
	require.Equal(t, int64(-1), ttl)

	ttl, err = pending.GetTTL(DataStructureBTree, "bucket", []byte("ttl"))
	require.NoError(t, err)
	require.Greater(t, ttl, int64(0))
	require.LessOrEqual(t, ttl, int64(100))

	_, err = pending.GetTTL(DataStructureBTree, "bucket", []byte("missing"))
	require.ErrorIs(t, err, ErrKeyNotFound)
}

func TestPendingEntryListGetDataByRange(t *testing.T) {
	pending := newPendingEntriesList()
	for _, key := range []string{"d", "a", "c", "b", "e"} {
		pending.submitEntry(DataStructureBTree, "bucket", newPendingTestEntry(key, "value-"+key))
	}

	keys, values := pending.getDataByRange([]byte("b"), []byte("d"), "bucket")
	require.Equal(t, [][]byte{[]byte("b"), []byte("c"), []byte("d")}, keys)
	require.Equal(t, [][]byte{[]byte("value-b"), []byte("value-c"), []byte("value-d")}, values)

	keys, values = pending.getDataByRange([]byte("a"), []byte("e"), "missing")
	require.Nil(t, keys)
	require.Nil(t, values)
}

func TestPendingEntryListMaxOrMinKey(t *testing.T) {
	pending := newPendingEntriesList()

	_, found := pending.MaxOrMinKey("bucket", true)
	require.False(t, found)

	for _, key := range []string{"m", "c", "x"} {
		pending.submitEntry(DataStructureBTree, "bucket", newPendingTestEntry(key, "v"))
	}

	key, found := pending.MaxOrMinKey("bucket", true)
	require.True(t, found)
	require.Equal(t, []byte("x"), key)

	key, found = pending.MaxOrMinKey("bucket", false)
	require.True(t, found)
	require.Equal(t, []byte("c"), key)
}
