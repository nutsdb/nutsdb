package fileio

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

const (
	DefaultMaxFileNums = 256
)

const (
	TooManyFileOpenErrSuffix = "too many open files"
)

// FdManager hold a fd cache in memory, it lru based cache.
type FdManager struct {
	lock               sync.Mutex
	fdList             *doubleLinkedList
	size               int
	cleanThresholdNums int
	maxFdNums          int

	Cache map[string]*FdInfo
}

// NewFdm will return a fdManager object
func NewFdm(maxFdNums int, cleanThreshold float64) (fdm *FdManager) {
	fdm = &FdManager{
		Cache:     map[string]*FdInfo{},
		fdList:    initDoubleLinkedList(),
		size:      0,
		maxFdNums: DefaultMaxFileNums,
	}
	fdm.cleanThresholdNums = int(math.Floor(0.5 * float64(fdm.maxFdNums)))
	if maxFdNums > 0 {
		fdm.maxFdNums = maxFdNums
	}

	if cleanThreshold > 0.0 && cleanThreshold < 1.0 {
		fdm.cleanThresholdNums = int(math.Floor(cleanThreshold * float64(fdm.maxFdNums)))
	}
	return fdm
}

// FdInfo holds base fd info
type FdInfo struct {
	fd    *os.File
	path  string
	using uint
	next  *FdInfo
	prev  *FdInfo
}

func (fdInfo *FdInfo) Using() uint {
	return fdInfo.using
}

// GetFd go through this method to get fd.
func (fdm *FdManager) GetFd(path string) (fd *os.File, err error) {
	fdm.lock.Lock()
	fd, evicted, err := fdm.getFdLocked(path)
	fdm.lock.Unlock()

	// Unmapping flushes dirty pages and can be slow, so it must not happen
	// while fdm.lock is held.
	unmapMMapRWManagers(evicted)

	return fd, err
}

// getFdLocked is GetFd with fdm.lock already held. It returns the MMapRWManager
// instances whose descriptor it closed, so the caller can unmap them once the
// lock is released.
func (fdm *FdManager) getFdLocked(path string) (fd *os.File, evicted []*MMapRWManager, err error) {
	cleanPath := filepath.Clean(path)
	if fdInfo := fdm.Cache[cleanPath]; fdInfo == nil {
		fd, err = openFile(cleanPath, os.O_CREATE|os.O_RDWR, 0o644)
		if err == nil {
			// if the numbers of fd in cache larger than the cleanThreshold in config, we will clean useless fd in cache
			if fdm.size >= fdm.cleanThresholdNums {
				evicted, err = fdm.cleanUselessFd()
			}
			// if the numbers of fd in cache larger than the max numbers of fd in config, we will not add this fd to cache
			if fdm.size >= fdm.maxFdNums {
				return fd, evicted, nil
			}
			// add this fd to cache
			fdm.AddToCache(fd, cleanPath)
			return fd, evicted, nil
		} else {
			// determine if there are too many open files, we will first clean useless fd in cache and try open this file again
			if strings.HasSuffix(err.Error(), TooManyFileOpenErrSuffix) {
				var cleanErr error
				evicted, cleanErr = fdm.cleanUselessFd()
				// if something wrong in cleanUselessFd, we will return "open too many files" err, because we want user not the main err is that
				if cleanErr != nil {
					return nil, evicted, err
				}
				// try open this file again，if it still returns err, we will show this error to user
				fd, err = openFile(cleanPath, os.O_CREATE|os.O_RDWR, 0o644)
				if err != nil {
					return nil, evicted, err
				}
				// add to cache if open this file successfully
				fdm.AddToCache(fd, cleanPath)
			}
			return fd, evicted, err
		}
	} else {
		fdInfo.using++
		fdm.fdList.moveNodeToFront(fdInfo)
		return fdInfo.fd, nil, nil
	}
}

// addToCache add fd to cache
func (fdm *FdManager) AddToCache(fd *os.File, cleanPath string) {
	fdInfo := &FdInfo{
		fd:    fd,
		using: 1,
		path:  cleanPath,
	}
	fdm.fdList.addNode(fdInfo)
	fdm.size++
	fdm.Cache[cleanPath] = fdInfo
}

// reduceUsing when RWManager object close, it will go through this method let fdm know it return the fd to cache
func (fdm *FdManager) ReduceUsing(path string) {
	fdm.lock.Lock()
	defer fdm.lock.Unlock()
	cleanPath := filepath.Clean(path)
	node, isExist := fdm.Cache[cleanPath]
	if !isExist {
		panic(fmt.Errorf("unexpected the node is not in cache %s", cleanPath))
	}
	node.using--
}

// close means the cache.
func (fdm *FdManager) Close() error {
	fdm.lock.Lock()
	var evicted []*MMapRWManager
	var err error
	node := fdm.fdList.tail.prev
	for node != fdm.fdList.head {
		if closeErr := node.fd.Close(); closeErr != nil {
			err = closeErr
			break
		}
		delete(fdm.Cache, node.path)
		fdm.size--
		if mm := takeMMapRWManager(fdm, node.path); mm != nil {
			evicted = append(evicted, mm)
		}
		node = node.prev
	}
	if err == nil {
		fdm.fdList.head.next = fdm.fdList.tail
		fdm.fdList.tail.prev = fdm.fdList.head
	}
	fdm.lock.Unlock()

	unmapMMapRWManagers(evicted)

	return err
}

type doubleLinkedList struct {
	head *FdInfo
	tail *FdInfo
	size int
}

func initDoubleLinkedList() *doubleLinkedList {
	list := &doubleLinkedList{
		head: &FdInfo{},
		tail: &FdInfo{},
		size: 0,
	}
	list.head.next = list.tail
	list.tail.prev = list.head
	return list
}

func (list *doubleLinkedList) addNode(node *FdInfo) {
	list.head.next.prev = node
	node.next = list.head.next
	list.head.next = node
	node.prev = list.head
	list.size++
}

func (list *doubleLinkedList) removeNode(node *FdInfo) {
	node.prev.next = node.next
	node.next.prev = node.prev
	node.prev = nil
	node.next = nil
}

func (list *doubleLinkedList) moveNodeToFront(node *FdInfo) {
	list.removeNode(node)
	list.addNode(node)
}

// cleanUselessFd closes the cached descriptors nobody uses. It runs with
// fdm.lock held, so it only collects the MMapRWManager instances it invalidates
// and leaves unmapping to the caller.
func (fdm *FdManager) cleanUselessFd() (evicted []*MMapRWManager, err error) {
	cleanNums := fdm.cleanThresholdNums
	node := fdm.fdList.tail.prev
	for node != nil && node != fdm.fdList.head && cleanNums > 0 {
		nextItem := node.prev
		if node.using == 0 {
			fdm.fdList.removeNode(node)
			err := node.fd.Close()
			if err != nil {
				return evicted, err
			}
			fdm.size--
			delete(fdm.Cache, node.path)
			if mm := takeMMapRWManager(fdm, node.path); mm != nil {
				evicted = append(evicted, mm)
			}
			cleanNums--
		}
		node = nextItem
	}
	return evicted, nil
}

func (fdm *FdManager) CloseByPath(path string) error {
	cleanPath := filepath.Clean(path)

	fdm.lock.Lock()
	fdInfo, ok := fdm.Cache[cleanPath]
	if !ok {
		fdm.lock.Unlock()
		return nil
	}
	delete(fdm.Cache, cleanPath)
	fdm.size--

	fdm.fdList.removeNode(fdInfo)
	err := fdInfo.fd.Close()
	mm := takeMMapRWManager(fdm, cleanPath)
	fdm.lock.Unlock()

	if mm != nil {
		mm.unmapCaches()
	}

	return err
}
