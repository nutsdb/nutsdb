package utils_test

import (
	"hash/fnv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/nutsdb/nutsdb/internal/utils"
	"github.com/stretchr/testify/assert"
)

func TestMarshalInts(t *testing.T) {
	assertions := assert.New(t)
	data, err := utils.MarshalInts([]int{})
	assertions.NoError(err, "TestMarshalInts")

	ints, err := utils.UnmarshalInts(data)
	assertions.NoError(err, "TestMarshalInts")
	assertions.Equal(0, len(ints), "TestMarshalInts")

	data, err = utils.MarshalInts([]int{1, 3})
	assertions.NoError(err, "TestMarshalInts")

	ints, err = utils.UnmarshalInts(data)
	assertions.NoError(err, "TestMarshalInts")
	assertions.Equal(2, len(ints), "TestMarshalInts")
	assertions.Equal(1, ints[0], "TestMarshalInts")
	assertions.Equal(3, ints[1], "TestMarshalInts")
}

func TestMatchForRange(t *testing.T) {
	assertions := assert.New(t)

	end, err := utils.MatchForRange("*", "hello", func(key string) bool {
		return true
	})
	assertions.NoError(err, "TestMatchForRange")
	assertions.False(end, "TestMatchForRange")

	_, err = utils.MatchForRange("[", "hello", func(key string) bool {
		return true
	})
	assertions.Error(err, "TestMatchForRange")

	end, err = utils.MatchForRange("*", "hello", func(key string) bool {
		return false
	})
	assertions.NoError(err, "TestMatchForRange")
	assertions.True(end, "TestMatchForRange")
}

func TestEncodeListKeyAndDecodeListKey(t *testing.T) {
	key := []byte("test_key")
	seq := uint64(114514)
	dataKey := utils.EncodeListKey(key, seq)
	newKey, newSeq := utils.DecodeListKey(dataKey)
	assert.Equal(t, key, newKey)
	assert.Equal(t, seq, newSeq)
}

func TestFnvHash32(t *testing.T) {
	t.Run("test hash32", func(t *testing.T) {
		bytes := []byte("test-fnv-hash32")
		hash_result, err := utils.GetFnv32(bytes)
		assert.NoError(t, err)
		assert.Equal(t, uint32(1486366400), hash_result)
	})
}

func TestFnvHash32_Concurrent(t *testing.T) {
	values := [][]byte{[]byte("a"), []byte("member"), []byte("another member")}
	expected := make([]uint32, len(values))
	for i, value := range values {
		h := fnv.New32a()
		_, _ = h.Write(value)
		expected[i] = h.Sum32()
	}

	var wrong atomic.Int64
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for n := 0; n < 50000; n++ {
				hash, err := utils.GetFnv32(values[i])
				if err != nil || hash != expected[i] {
					wrong.Add(1)
				}
			}
		}(g % len(values))
	}
	wg.Wait()

	if n := wrong.Load(); n != 0 {
		t.Errorf("GetFnv32 returned %d wrong hashes under concurrent use", n)
	}
}
