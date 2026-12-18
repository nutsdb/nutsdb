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

package fileio

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"sync"

	"github.com/edsrzf/mmap-go"
	"github.com/nutsdb/nutsdb/internal/utils"
)

var (
	MmapBlockSize = int64(os.Getpagesize()) * 4

	mmapRWManagerInstancesLock       = sync.Mutex{}
	mmapRWManagerInstances           = make(map[string]*MMapRWManager)
	mmapLRUCacheCapacity       int64 = 1024
)

var (
	// ErrUnmappedMemory is returned when a function is called on unmapped memory
	ErrUnmappedMemory = errors.New("unmapped memory")

	// ErrIndexOutOfBound is returned when given offset out of mapped region
	ErrIndexOutOfBound = errors.New("offset out of mapped region")
)

func GetMMapRWManager(fd *os.File, path string, fdm *FdManager, segmentSize int64) *MMapRWManager {
	cleanPath := filepath.Clean(path)

	mmapRWManagerInstancesLock.Lock()
	cached, ok := mmapRWManagerInstances[cleanPath]
	if ok && cached.Fd == fd && cached.Fdm == fdm {
		mmapRWManagerInstancesLock.Unlock()
		return cached
	}

	mm := &MMapRWManager{
		Fd:          fd,
		Path:        cleanPath,
		Fdm:         fdm,
		SegmentSize: segmentSize,
		ReadCache:   utils.NewLruCache(mmapLRUCacheCapacity),
		WriteCache:  utils.NewLruCache(mmapLRUCacheCapacity),
	}
	mmapRWManagerInstances[cleanPath] = mm
	mmapRWManagerInstancesLock.Unlock()

	return mm
}

// takeMMapRWManager removes the MMapRWManager cached for cleanPath when it
// belongs to fdm, and returns it so the caller can unmap it without holding
// any lock. It returns nil when there is nothing to evict.
//
// Callers must not hold fdm.lock when they unmap the returned manager: the
// lock order is fdm.lock -> mmapRWManagerInstancesLock, never the reverse.
func takeMMapRWManager(fdm *FdManager, cleanPath string) *MMapRWManager {
	mmapRWManagerInstancesLock.Lock()
	defer mmapRWManagerInstancesLock.Unlock()

	mm, ok := mmapRWManagerInstances[cleanPath]
	if !ok || mm.Fdm != fdm {
		return nil
	}
	delete(mmapRWManagerInstances, cleanPath)
	return mm
}

// unmapMMapRWManagers unmaps the caches of managers evicted from the instances
// map. It must run without mmapRWManagerInstancesLock and fdm.lock held.
func unmapMMapRWManagers(mms []*MMapRWManager) {
	for _, mm := range mms {
		mm.unmapCaches()
	}
}

// MMapRWManager represents the RWManager which using mmap.
// different with FileIORWManager, we can only allow one MMapRWManager
// for one datafile, so we need to do some concurrency safety control.
type MMapRWManager struct {
	Fd          *os.File
	Path        string
	Fdm         *FdManager
	SegmentSize int64

	ReadCache  *utils.LRUCache
	WriteCache *utils.LRUCache
}

// WriteAt copies data to mapped region from the b slice starting at
// given off and returns number of bytes copied to the mapped region.
func (mm *MMapRWManager) WriteAt(b []byte, off int64) (n int, err error) {
	if off >= int64(mm.SegmentSize) || off < 0 {
		return 0, ErrIndexOutOfBound
	}
	lb := len(b)
	curOffset := mm.alignedOffset(off)
	diff := off - curOffset
	for ; n < lb && curOffset < mm.SegmentSize; curOffset += MmapBlockSize {
		data, err := mm.accessMMap(mm.WriteCache, curOffset, mmap.RDWR)
		if err != nil {
			return n, err
		}
		data.mut.Lock()
		if data.closed {
			data.mut.Unlock()
			return n, ErrUnmappedMemory
		}
		n += copy(data.data[diff:MmapBlockSize], b[n:])
		data.mut.Unlock()
		diff = 0
	}
	return n, err
}

// ReadAt copies data to b slice from mapped region starting at
// given off and returns number of bytes copied to the b slice.
func (mm *MMapRWManager) ReadAt(b []byte, off int64) (n int, err error) {
	if off >= int64(mm.SegmentSize) || off < 0 {
		return 0, ErrIndexOutOfBound
	}
	lb := len(b)
	curOffset := mm.alignedOffset(off)
	diff := off - curOffset
	for ; n < lb && curOffset < mm.SegmentSize; curOffset += MmapBlockSize {
		data, err := mm.accessMMap(mm.ReadCache, curOffset, mmap.RDONLY)
		if err != nil {
			return n, err
		}
		data.mut.RLock()
		if data.closed {
			data.mut.RUnlock()
			return n, ErrUnmappedMemory
		}
		n += copy(b[n:], data.data[diff:MmapBlockSize])
		data.mut.RUnlock()
		diff = 0
	}
	return n, err
}

// Sync flushes every dirty mapped region of the write cache and then syncs the
// underlying file, so a Sync that returns nil means the bytes reached stable
// storage.
func (mm *MMapRWManager) Sync() (err error) {
	if mm.WriteCache != nil {
		for _, item := range mm.WriteCache.Values() {
			md, ok := item.(*mmapData)
			if !ok {
				continue
			}
			md.mut.Lock()
			var flushErr error
			if !md.closed {
				flushErr = md.data.Flush()
			}
			md.mut.Unlock()
			if flushErr != nil {
				return flushErr
			}
		}
	}

	if mm.Fd == nil {
		return nil
	}
	return mm.Fd.Sync()
}

// Release deletes the memory mapped region, flushes any remaining changes
func (mm *MMapRWManager) Release() (err error) {
	mm.Fdm.ReduceUsing(mm.Path)

	// Remove from global instances map to prevent reuse with stale FdManager
	cleanPath := filepath.Clean(mm.Path)
	mmapRWManagerInstancesLock.Lock()
	if cached, ok := mmapRWManagerInstances[cleanPath]; ok && cached == mm {
		delete(mmapRWManagerInstances, cleanPath)
	}
	mmapRWManagerInstancesLock.Unlock()

	return nil
}

func (mm *MMapRWManager) Size() int64 {
	return mm.SegmentSize
}

// Close unmaps every region this manager still holds, drops it from the global
// instances map and then closes the cached file descriptor. The manager must
// not be reachable anymore once its descriptor is gone, otherwise a later
// lookup would hand out a manager that maps a closed file.
func (mm *MMapRWManager) Close() (err error) {
	cleanPath := filepath.Clean(mm.Path)
	mmapRWManagerInstancesLock.Lock()
	if cached, ok := mmapRWManagerInstances[cleanPath]; ok && cached == mm {
		delete(mmapRWManagerInstances, cleanPath)
	}
	mmapRWManagerInstancesLock.Unlock()

	mm.unmapCaches()

	return mm.Fdm.CloseByPath(mm.Path)
}

// unmapCaches drains the read and write caches and unmaps every region they
// held. It must be called without mmapRWManagerInstancesLock or fdm.lock held:
// unmapping flushes dirty pages and can be slow.
func (mm *MMapRWManager) unmapCaches() {
	for _, cache := range []*utils.LRUCache{mm.ReadCache, mm.WriteCache} {
		if cache == nil {
			continue
		}
		for _, item := range cache.Drain() {
			md, ok := item.(*mmapData)
			if !ok {
				continue
			}
			// Clear the finalizer first so Close and the finalizer cannot both
			// Unmap. Holding md.mut keeps an in-flight ReadAt/WriteAt from
			// touching the region while it goes away. A failed Unmap restores
			// the finalizer so a later GC can retry.
			runtime.SetFinalizer(md, nil)
			md.mut.Lock()
			unmapErr := md.Close()
			if unmapErr == nil {
				md.closed = true
			}
			md.mut.Unlock()
			if unmapErr != nil {
				runtime.SetFinalizer(md, (*mmapData).Close)
			}
		}
	}
}

func (mm *MMapRWManager) alignedOffset(offset int64) int64 {
	return offset - (offset & (MmapBlockSize - 1))
}

// accessMMap access the MMap data. If for this block the mmap data is not mmapped, will add
// it into cache.
func (mm *MMapRWManager) accessMMap(cache *utils.LRUCache, offset int64, prot int) (data *mmapData, err error) {
	item := cache.Get(offset)
	if item == nil {
		newItem, err := newMMapData(mm.Fd, offset, prot)
		if err != nil {
			return nil, err
		}
		item = cacheNewMMap(cache, offset, newItem)
	}
	data = item.(*mmapData)
	return
}

// cacheNewMMap inserts newItem when offset is absent. If another caller already
// inserted a mapping, newItem is unmapped and the cached mapping is returned.
func cacheNewMMap(cache *utils.LRUCache, offset int64, newItem *mmapData) *mmapData {
	actual, loaded := cache.GetOrAdd(offset, newItem)
	if loaded {
		discardMMapData(newItem)
	}
	return actual.(*mmapData)
}

// discardMMapData unmaps a mapping that lost the race to enter the cache.
// The finalizer is cleared first so Close and the finalizer cannot both Unmap.
// If Unmap fails, the finalizer is restored so a later GC can retry.
func discardMMapData(md *mmapData) {
	runtime.SetFinalizer(md, nil)
	if err := md.Close(); err != nil {
		runtime.SetFinalizer(md, (*mmapData).Close)
	}
}

// mmapData is a struct to control the lifetime and access level of mmap.MMap
type mmapData struct {
	data   mmap.MMap
	offset int64
	mut    sync.RWMutex
	closed bool
}

func newMMapData(fd *os.File, offset int64, prot int) (md *mmapData, err error) {
	md = &mmapData{
		offset: offset,
	}
	md.data, err = mmap.MapRegion(fd, int(MmapBlockSize), prot, 0, offset)
	if err != nil {
		return nil, err
	}
	runtime.SetFinalizer(md, (*mmapData).Close)
	return md, nil
}

func (md *mmapData) Close() (err error) {
	return md.data.Unmap()
}
