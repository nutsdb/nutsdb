package nutsdb

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

const MergeFileIDBase int64 = math.MinInt64

func GetMergeFileID(seq int) int64 {
	return MergeFileIDBase + int64(seq)
}

func IsMergeFile(fileID int64) bool {
	return fileID < 0
}

func GetMergeSeq(fileID int64) int {
	return int(fileID - MergeFileIDBase)
}

func mergeFilePrefix() string {
	return "merge_"
}

func mergeDataFileName(seq int) string {
	return fmt.Sprintf("%s%d%s", mergeFilePrefix(), seq, DataSuffix)
}

func mergeHintFileName(seq int) string {
	return fmt.Sprintf("%s%d%s", mergeFilePrefix(), seq, HintSuffix)
}

func getMergeDataPath(dir string, seq int) string {
	return filepath.Join(dir, mergeDataFileName(seq))
}

func getMergeHintPath(dir string, seq int) string {
	return filepath.Join(dir, mergeHintFileName(seq))
}

// parseMergeSeq extracts the sequence number of a merge file name such as
// "merge_3", "merge_3.dat" or "merge_3.hint". Only a known file suffix may
// follow the sequence, and only plain non-negative decimal sequences are
// accepted: a negative sequence would make GetMergeFileID underflow int64 and
// wrap around to a positive (user) file ID, and a stray name such as
// "merge_0.bak.dat" must not be mistaken for a merge file of sequence 0.
func parseMergeSeq(name string) (int, bool) {
	if !strings.HasPrefix(name, mergeFilePrefix()) {
		return 0, false
	}
	suffix := strings.TrimPrefix(name, mergeFilePrefix())
	if trimmed := strings.TrimSuffix(suffix, DataSuffix); trimmed != suffix {
		suffix = trimmed
	} else {
		suffix = strings.TrimSuffix(suffix, HintSuffix)
	}
	if suffix == "" {
		return 0, false
	}
	for i := 0; i < len(suffix); i++ {
		if suffix[i] < '0' || suffix[i] > '9' {
			return 0, false
		}
	}
	seq, err := strconv.Atoi(suffix)
	if err != nil || seq < 0 {
		return 0, false
	}
	return seq, true
}

func enumerateDataFileIDs(dir string) (userIDs []int64, mergeIDs []int64, err error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, nil, err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if !strings.HasSuffix(name, DataSuffix) {
			continue
		}
		// The full name is passed so that parseMergeSeq strips the suffix once:
		// a name such as "merge_0.dat.dat" must not be reduced to sequence 0.
		if seq, ok := parseMergeSeq(name); ok {
			mergeIDs = append(mergeIDs, GetMergeFileID(seq))
			continue
		}
		base := strings.TrimSuffix(name, DataSuffix)
		id, err := strconv.ParseInt(base, 10, 64)
		// Negative file IDs belong to merge files, so a user data file can
		// never legitimately carry one.
		if err != nil || id < 0 {
			continue
		}
		userIDs = append(userIDs, id)
	}
	sort.Slice(userIDs, func(i, j int) bool { return userIDs[i] < userIDs[j] })
	sort.Slice(mergeIDs, func(i, j int) bool { return mergeIDs[i] < mergeIDs[j] })
	return userIDs, mergeIDs, nil
}

// purgeMergeFiles removes every merge data file, merge hint file and leftover
// manifest temp file in dir whose FileID is not in keep. Orphan hint files
// whose data file is already gone are removed too.
func purgeMergeFiles(dir string, keep map[int64]struct{}) error {
	return purgeMergeFilesWithHook(dir, keep, nil)
}

// purgeMergeFilesWithHook behaves like purgeMergeFiles but calls beforeRemove
// with the path of every file right before deleting it, so callers holding
// cached file descriptors can close them first.
func purgeMergeFilesWithHook(dir string, keep map[int64]struct{}, beforeRemove func(path string)) error {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		name := entry.Name()
		if name == mergeManifestFileName+mergeManifestTempFileSuffix {
			if err := removeMergeFile(filepath.Join(dir, name), beforeRemove); err != nil {
				return err
			}
			continue
		}

		if !strings.HasSuffix(name, DataSuffix) && !strings.HasSuffix(name, HintSuffix) {
			continue
		}

		// The full name is passed so that parseMergeSeq strips the suffix once:
		// a name such as "merge_0.bak.dat" must not be reduced to sequence 0.
		seq, ok := parseMergeSeq(name)
		if !ok {
			continue
		}
		if keep != nil {
			if _, ok := keep[GetMergeFileID(seq)]; ok {
				continue
			}
		}
		if err := removeMergeFile(filepath.Join(dir, name), beforeRemove); err != nil {
			return err
		}
	}
	return nil
}

func removeMergeFile(path string, beforeRemove func(path string)) error {
	if beforeRemove != nil {
		beforeRemove(path)
	}
	if err := mergeRemoveFile(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}
