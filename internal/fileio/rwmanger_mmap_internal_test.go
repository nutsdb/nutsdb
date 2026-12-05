package fileio

import (
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/edsrzf/mmap-go"
	"github.com/stretchr/testify/suite"
)

type mmapInternalTestSuite struct {
	suite.Suite
}

func (s *mmapInternalTestSuite) newManager() (*MMapRWManager, *os.File) {
	t := s.T()
	filePath := filepath.Join(t.TempDir(), "mmap")
	fdm := NewFdm(1024, 0.5)
	fd, err := fdm.GetFd(filePath)
	s.Require().NoError(err)
	t.Cleanup(func() { _ = os.Remove(fd.Name()) })
	s.Require().NoError(Truncate(filePath, 8*MB, fd, false))
	return GetMMapRWManager(fd, filePath, fdm, 8*MB), fd
}

func (s *mmapInternalTestSuite) TestCacheNewMMap_KeepsFirstMapping() {
	mm, fd := s.newManager()

	first, err := mm.accessMMap(mm.ReadCache, 0, mmap.RDONLY)
	s.Require().NoError(err)
	second, err := newMMapData(fd, 0, mmap.RDONLY)
	s.Require().NoError(err)

	got := cacheNewMMap(mm.ReadCache, 0, second)
	s.Require().Equal(first, got, "lost race should return the mapping already in the cache")
	s.Require().Equal(1, mm.ReadCache.Len())
	s.Require().NotEmpty(first.data, "cached mapping was unmapped")
	s.Require().Error(second.Close(), "duplicate mapping should already have been unmapped")
}

func (s *mmapInternalTestSuite) TestDiscardMMapData_RestoresFinalizerWhenUnmapFails() {
	_, fd := s.newManager()
	md, err := newMMapData(fd, 0, mmap.RDONLY)
	s.Require().NoError(err)

	discardMMapData(md)
	s.Require().Error(md.Close(), "first discard should unmap the region")

	discardMMapData(md)
	runtime.SetFinalizer(md, nil)
}

func (s *mmapInternalTestSuite) TestAccessMMap_MapError() {
	mm, fd := s.newManager()
	s.Require().NoError(fd.Close())
	_, err := mm.accessMMap(mm.ReadCache, 0, mmap.RDONLY)
	s.Require().Error(err, "mapping a closed file should fail")
}

func (s *mmapInternalTestSuite) TestEvictionFromGlobalInstances() {
	t := s.T()
	dir := t.TempDir()

	// Helper to set up a manager with cached read/write mappings.
	setup := func(name string) (string, *FdManager, *os.File, *MMapRWManager) {
		p := filepath.Join(dir, name)
		fdm := NewFdm(1024, 0.5)
		fd, err := fdm.GetFd(p)
		s.Require().NoError(err)
		s.Require().NoError(Truncate(p, 8*MB, fd, false))
		mm := GetMMapRWManager(fd, p, fdm, 8*MB)
		_, err = mm.WriteAt([]byte("x"), 0)
		s.Require().NoError(err)
		buf := make([]byte, 1)
		_, err = mm.ReadAt(buf, 0)
		s.Require().NoError(err)
		return p, fdm, fd, mm
	}

	// 1. MMapRWManager.Close() removes instance from mmapRWManagerInstances.
	p1, _, _, mm1 := setup("close_evict")
	s.Require().Contains(mmapRWManagerInstances, p1)
	s.Require().NoError(mm1.Close())
	s.Require().NotContains(mmapRWManagerInstances, p1)

	// 2. FdManager.CloseByPath() removes instance from mmapRWManagerInstances.
	p2, fdm2, _, mm2 := setup("closebypath_evict")
	s.Require().Contains(mmapRWManagerInstances, p2)
	s.Require().NoError(fdm2.CloseByPath(p2))
	s.Require().NotContains(mmapRWManagerInstances, p2)
	s.Require().Equal(0, mm2.ReadCache.Len())
	s.Require().Equal(0, mm2.WriteCache.Len())

	// 3. FdManager.Close() removes instance from mmapRWManagerInstances.
	p3, fdm3, _, mm3 := setup("fdmclose_evict")
	s.Require().Contains(mmapRWManagerInstances, p3)
	s.Require().NoError(fdm3.Close())
	s.Require().NotContains(mmapRWManagerInstances, p3)
	s.Require().Equal(0, mm3.ReadCache.Len())
	s.Require().Equal(0, mm3.WriteCache.Len())

	// 4. GetMMapRWManager replaces stale instance when Fd differs.
	p4, fdm4, fd4a, mm4a := setup("stale_fd_replace")
	defer func() { _ = fdm4.Close() }()
	// Simulate an externally replaced file descriptor on the same path.
	fd4b, err := os.OpenFile(p4, os.O_RDWR, 0o644)
	s.Require().NoError(err)
	defer func() { _ = fd4b.Close() }()
	s.Require().NotEqual(fd4a, fd4b)

	mm4b := GetMMapRWManager(fd4b, p4, fdm4, 8*MB)
	defer mm4a.unmapCaches()
	s.Require().NotSame(mm4a, mm4b)
	s.Require().Same(mm4b, mmapRWManagerInstances[p4])

	// Displaced live holder mm4a must still be able to read cleanly without panic or unmap race.
	buf4 := make([]byte, 1)
	_, err = mm4a.ReadAt(buf4, 0)
	s.Require().NoError(err)
	s.Require().Equal([]byte("x"), buf4)
}

func (s *mmapInternalTestSuite) TestReadWriteClosedMMapDataReturnsErrUnmappedMemory() {
	mm, fd := s.newManager()
	defer func() { _ = mm.Fdm.Close() }()

	_, err := mm.WriteAt([]byte("hello"), 0)
	s.Require().NoError(err)
	readBuf := make([]byte, 5)
	_, err = mm.ReadAt(readBuf, 0)
	s.Require().NoError(err)

	readMD, err := mm.accessMMap(mm.ReadCache, 0, mmap.RDONLY)
	s.Require().NoError(err)
	writeMD, err := mm.accessMMap(mm.WriteCache, 0, mmap.RDWR)
	s.Require().NoError(err)

	mm.unmapCaches()
	s.Require().True(readMD.closed)
	s.Require().True(writeMD.closed)

	// Re-insert already-unmapped entries to simulate an in-flight caller that
	// obtained the entry right before unmapCaches drained and unmapped it.
	mm.ReadCache.Add(int64(0), readMD)
	mm.WriteCache.Add(int64(0), writeMD)
	defer func() {
		mm.ReadCache.Clear()
		mm.WriteCache.Clear()
		_ = fd
	}()

	_, err = mm.ReadAt(readBuf, 0)
	s.Require().ErrorIs(err, ErrUnmappedMemory)

	_, err = mm.WriteAt([]byte("world"), 0)
	s.Require().ErrorIs(err, ErrUnmappedMemory)
}

func TestMMapInternal(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip()
	}
	suite.Run(t, new(mmapInternalTestSuite))
}
