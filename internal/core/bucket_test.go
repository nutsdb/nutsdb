package core

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestBucket_DecodeAndDecode(t *testing.T) {
	bucket := &Bucket{
		Meta: &BucketMeta{
			Op: BucketInsertOperation,
		},
		Id:   1,
		Ds:   DataStructureBTree,
		Name: "bucket_1",
	}
	bytes := bucket.Encode()

	bucketMeta := &BucketMeta{}
	bucketMeta.Decode(bytes[:BucketMetaSize])
	assert.Equal(t, bucketMeta.Op, BucketInsertOperation)
	assert.Equal(t, int64(8+2+8), int64(bucketMeta.Size))
	decodeBucket := &Bucket{Meta: bucketMeta}

	err := decodeBucket.Decode(bytes[BucketMetaSize:])
	assert.Nil(t, err)
	assert.Equal(t, BucketId(1), decodeBucket.Id)
	assert.Equal(t, decodeBucket.Name, "bucket_1")

	crc := decodeBucket.GetCRC(bytes[:BucketMetaSize], bytes[BucketMetaSize:])
	assert.Equal(t, decodeBucket.Meta.Crc, crc)
}

func TestBucket_DecodeShortPayload(t *testing.T) {
	var b Bucket
	for n := 0; n < IdSize+DsSize; n++ {
		assert.NotPanics(t, func() { assert.ErrorIs(t, b.Decode(make([]byte, n)), ErrPayLoadSizeMismatch) }, "payload length %d", n)
	}
	assert.NoError(t, b.Decode(make([]byte, IdSize+DsSize)))
}
