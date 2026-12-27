package nutsdb

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	"github.com/nutsdb/nutsdb/internal/core"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func Test_readEntry(t *testing.T) {
	path := filepath.Join(t.TempDir(), "test_read_entry")

	fd, err := os.OpenFile(path, os.O_TRUNC|os.O_CREATE|os.O_RDWR, os.ModePerm)
	require.NoError(t, err)
	meta := core.NewMetaData().WithKeySize(uint32(len("key"))).
		WithValueSize(uint32(len("val"))).WithTimeStamp(1547707905).
		WithTTL(Persistent).WithFlag(DataSetFlag).WithBucketId(1)

	expect := core.NewEntry().WithKey([]byte("key")).WithMeta(meta).WithValue([]byte("val"))

	small := expect.Encode()
	value := bytes.Repeat([]byte("v"), 10*KB)
	large := core.NewEntry().WithKey(expect.Key).WithValue(value).
		WithMeta(core.NewMetaData().WithKeySize(meta.KeySize).WithValueSize(uint32(len(value))).WithBucketId(1)).Encode()
	_, err = fd.Write(bytes.Join([][]byte{small, large, small}, nil))
	require.NoError(t, err)

	f, err := newFileRecovery(path, 4096)
	require.NoError(t, err)

	entry, err := f.readEntry(0)
	require.NoError(t, err)
	require.NotNil(t, entry)

	// Jump to the last entry, then resume the scan across a buffer refill.
	require.Positive(t, f.reader.Buffered())
	last := int64(len(small) + len(large))
	for _, tc := range []struct {
		off  int64
		want []byte
	}{
		{last, small}, {expect.Size(), large}, {last, small}, {expect.Size(), large},
	} {
		got, err := f.readEntry(tc.off)
		require.NoError(t, err)
		require.NotNil(t, got)
		assert.Equal(t, tc.want, got.Encode())
	}
	assert.Equal(t, small, entry.Encode())

	require.NoError(t, f.release())
	require.NoError(t, fd.Close())
}

func Test_fileRecovery_readBucket(t *testing.T) {
	filePath := filepath.Join(t.TempDir(), "bucket_test_data")
	bucket := &core.Bucket{
		Meta: &core.BucketMeta{
			Op: core.BucketInsertOperation,
		},
		Id:   1,
		Ds:   DataStructureBTree,
		Name: "bucket_1",
	}
	bytes := bucket.Encode()

	fd, err := os.OpenFile(filePath, os.O_RDWR|os.O_CREATE, os.ModePerm)
	defer func() {
		err = fd.Close()
		assert.Nil(t, err)
		err = os.Remove(filePath)
		assert.Nil(t, nil)
	}()
	assert.Nil(t, err)
	_, err = fd.Write(bytes)
	assert.Nil(t, err)

	fr, err := newFileRecovery(filePath, 4*MB)
	assert.Nil(t, err)
	readBucket, err := fr.readBucket()
	assert.Nil(t, err)
	assert.Equal(t, readBucket.Meta.Op, core.BucketInsertOperation)
	assert.Equal(t, int64(8+2+8), int64(readBucket.Meta.Size))
	assert.Equal(t, core.BucketId(1), readBucket.Id)
	assert.Equal(t, readBucket.Name, "bucket_1")
	_ = fr.release()
}

func Test_fileRecovery_readBucketCorruption(t *testing.T) {
	badCRC := (&core.Bucket{Meta: &core.BucketMeta{Op: core.BucketInsertOperation}, Id: 1}).Encode()
	badCRC[0] ^= 1
	for _, tc := range []struct {
		data []byte
		want error
	}{
		{append(make([]byte, 8192), 1), core.ErrBucketCrcInvalid},
		{badCRC, core.ErrBucketCrcInvalid},
		{[]byte{1, 0, 0, 0, 0, 0, 0, 0, 0, 0}, core.ErrPayLoadSizeMismatch},
		{[]byte{1, 0, 0, 0, 1, 0, 5, 0, 0, 0, 1, 2, 3, 4, 5}, core.ErrPayLoadSizeMismatch},
	} {
		path := filepath.Join(t.TempDir(), BucketStoreFileName)
		require.NoError(t, os.WriteFile(path, tc.data, 0o600))
		fr, err := newFileRecovery(path, 4096)
		require.NoError(t, err)
		assert.NotPanics(t, func() { _, err = fr.readBucket() })
		assert.ErrorIs(t, err, tc.want)
		require.NoError(t, fr.release())
	}
}
