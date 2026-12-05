package utils_test

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"errors"
	"io"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/nutsdb/nutsdb/internal/utils"
	"github.com/stretchr/testify/require"
)

func TestTarGZCompress(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip()
	}
	backupFile := filepath.Join(t.TempDir(), "backupFile.tar.gz")
	realPath := filepath.Join(t.TempDir(), "x", "realpath.txt")
	_ = os.MkdirAll(path.Dir(realPath), os.ModePerm)
	f, err := os.Create(realPath)
	require.NoError(t, err)
	_ = f.Close()
	f, err = os.Create(backupFile)
	require.NoError(t, err)
	require.NoError(t, utils.TarCompress(f, realPath))
	defer func() { _ = f.Close() }()
}

func TestTarCompressionFilters(t *testing.T) {
	tests := []struct {
		name       string
		compressed bool
		filter     func(io.Writer, string, func(string) bool) error
		legacy     func(io.Writer, string) error
	}{
		{"tar", false, utils.TarCompressFilter, utils.TarCompress},
		{"tar.gz", true, utils.TarGZCompressFilter, utils.TarGZCompress},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			src := t.TempDir()
			for _, name := range []string{"keep.txt", "skip.txt"} {
				require.NoError(t, os.WriteFile(filepath.Join(src, name), []byte(name), 0o600))
			}

			var filtered bytes.Buffer
			err := tt.filter(&filtered, src, func(path string) bool {
				return filepath.Base(path) == "skip.txt"
			})
			require.NoError(t, err)
			require.ElementsMatch(t, []string{"keep.txt"}, archiveFileNames(t, filtered.Bytes(), tt.compressed))

			// The original API delegates with a nil filter, so both files remain in the archive.
			var unfiltered bytes.Buffer
			require.NoError(t, tt.legacy(&unfiltered, src))
			require.ElementsMatch(t, []string{"keep.txt", "skip.txt"}, archiveFileNames(t, unfiltered.Bytes(), tt.compressed))
		})
	}
}

func TestTarCompressFilterWriteError(t *testing.T) {
	src := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(src, "file.txt"), []byte("content"), 0o600))

	wantErr := errors.New("write failed")
	err := utils.TarCompressFilter(errorWriter{err: wantErr}, src, nil)
	require.ErrorIs(t, err, wantErr)
}

func TestTarCompressFilterOpenError(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("creating symlinks may require elevated privileges on Windows")
	}

	src := t.TempDir()
	require.NoError(t, os.Symlink(filepath.Join(src, "missing-target"), filepath.Join(src, "broken-link")))

	var archive bytes.Buffer
	require.Error(t, utils.TarCompressFilter(&archive, src, nil))
}

type errorWriter struct {
	err error
}

func (w errorWriter) Write([]byte) (int, error) {
	return 0, w.err
}

func archiveFileNames(t *testing.T, data []byte, compressed bool) []string {
	t.Helper()
	var source io.Reader = bytes.NewReader(data)
	if compressed {
		gz, err := gzip.NewReader(source)
		require.NoError(t, err)
		defer func() { require.NoError(t, gz.Close()) }()
		source = gz
	}
	tr := tar.NewReader(source)
	var names []string
	for {
		header, err := tr.Next()
		if err == io.EOF {
			return names
		}
		require.NoError(t, err)
		if header.Typeflag != tar.TypeDir {
			names = append(names, strings.TrimSuffix(filepath.Base(header.Name), "/"))
		}
	}
}
