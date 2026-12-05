// Copyright 2023 The nutsdb Author. All rights reserved.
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

package nutsdb

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/nutsdb/nutsdb/internal/testutils"
	"github.com/nutsdb/nutsdb/internal/ttl"
	"github.com/nutsdb/nutsdb/internal/utils"
	"github.com/stretchr/testify/require"
)

// TestHintFileIntegration_WriteMergeRestartVerify tests the complete workflow:
// Write data -> Merge -> Restart -> Verify data integrity
func TestHintFileIntegration_WriteMergeRestartVerify(t *testing.T) {
	runForMergeModes(t, func(t *testing.T, mode mergeTestMode) {
		bucket := "bucket"
		opts := DefaultOptions
		opts.SegmentSize = 64 * KB
		opts.Dir = filepath.Join(t.TempDir(), "test-hintfile-integration-"+mode.name)
		opts.EnableHintFile = true
		opts.EnableMergeV2 = mode.enableMergeV2

		for _, idxMode := range []EntryIdxMode{HintKeyValAndRAMIdxMode, HintKeyAndRAMIdxMode} {
			removeDir(opts.Dir)
			opts.EntryIdxMode = idxMode

			// Step 1: Create database and write data
			db, err := Open(opts)
			require.NoError(t, err)
			txCreateBucket(t, db, DataStructureBTree, bucket, nil)

			// Write a significant amount of data to trigger merge
			n := 2000
			for i := 0; i < n; i++ {
				txPut(t, db, bucket, testutils.GetTestBytes(i), testutils.GetTestBytes(i), Persistent, nil, nil)
			}

			// Delete some data to create dirty entries
			for i := 0; i < n/4; i++ {
				txDel(t, db, bucket, testutils.GetTestBytes(i), nil)
			}

			// Verify data before merge
			for i := n / 4; i < n; i++ {
				txGet(t, db, bucket, testutils.GetTestBytes(i), testutils.GetTestBytes(i), nil)
			}
			for i := 0; i < n/4; i++ {
				txGet(t, db, bucket, testutils.GetTestBytes(i), testutils.GetTestBytes(i), ErrKeyNotFound)
			}

			// Step 2: Perform merge to create hint files
			require.NoError(t, db.Merge())

			// Verify hint files are created for all merged files
			sets := collectMergeFileSets(t, opts.Dir)
			idsToCheck := dataFileIDsForMode(mode, sets)
			require.Greater(t, len(idsToCheck), 0)

			for _, fid := range idsToCheck {
				hintPath := getHintPath(fid, opts.Dir)
				_, err = os.Stat(hintPath)
				require.NoError(t, err, "Hint file should exist after merge for file %d", fid)
			}

			// Step 3: Close database
			require.NoError(t, db.Close())

			// Step 4: Restart database (should use hint files for fast recovery)
			db, err = Open(opts)
			require.NoError(t, err)

			// Step 5: Verify all data is correctly recovered
			for i := n / 4; i < n; i++ {
				txGet(t, db, bucket, testutils.GetTestBytes(i), testutils.GetTestBytes(i), nil)
			}
			for i := 0; i < n/4; i++ {
				txGet(t, db, bucket, testutils.GetTestBytes(i), testutils.GetTestBytes(i), ErrKeyNotFound)
			}

			// Verify record count
			dbCnt, err := db.getRecordCount()
			require.NoError(t, err)
			require.Equal(t, int64(3*n/4), dbCnt)

			require.NoError(t, db.Close())
		}
		removeDir(opts.Dir)
	})
}

// TestHintFileIntegration_EnableDisableToggle tests enabling and disabling hint files
func TestHintFileIntegration_EnableDisableToggle(t *testing.T) {
	runForMergeModes(t, func(t *testing.T, mode mergeTestMode) {
		bucket := "bucket"
		opts := DefaultOptions
		opts.SegmentSize = 64 * KB
		opts.Dir = filepath.Join(t.TempDir(), fmt.Sprintf("test-hintfile-toggle-%s", mode.name))
		opts.EnableMergeV2 = mode.enableMergeV2

		removeDir(opts.Dir)

		// Test with hint files enabled
		opts.EnableHintFile = true

		db, err := Open(opts)
		require.NoError(t, err)
		txCreateBucket(t, db, DataStructureBTree, bucket, nil)

		// Write enough data to generate at least 2 data files (for merge to work)
		n := 2000
		for i := 0; i < n; i++ {
			txPut(t, db, bucket, testutils.GetTestBytes(i), testutils.GetTestBytes(i), Persistent, nil, nil)
		}

		// Perform merge
		require.NoError(t, db.Merge())

		// Verify hint files are created for all merged files
		setsEnabled := collectMergeFileSets(t, opts.Dir)
		firstIDs := dataFileIDsForMode(mode, setsEnabled)
		require.Greater(t, len(firstIDs), 0)

		for _, fid := range firstIDs {
			hintPath := getHintPath(fid, opts.Dir)
			_, err = os.Stat(hintPath)
			require.NoError(t, err, "Hint file should exist when EnableHintFile is true for file %d", fid)
		}

		require.NoError(t, db.Close())

		// Test with hint files disabled
		opts.EnableHintFile = false

		db, err = Open(opts)
		require.NoError(t, err)

		// Write more data to generate additional files for the second merge
		for i := n; i < n+1500; i++ {
			txPut(t, db, bucket, testutils.GetTestBytes(i), testutils.GetTestBytes(i), Persistent, nil, nil)
		}

		// Perform merge (should not create hint files)
		require.NoError(t, db.Merge())

		setsDisabled := collectMergeFileSets(t, opts.Dir)
		secondIDs := unionDataFileIDs(setsDisabled)
		require.Greater(t, len(secondIDs), 0)

		// Check that hint files do not exist for any merged files
		for _, fid := range secondIDs {
			newHintPath := getHintPath(fid, opts.Dir)
			_, err = os.Stat(newHintPath)
			if err == nil {
				t.Errorf("New hint file %s should not exist when EnableHintFile is false for file %d", newHintPath, fid)
			}
		}

		// Verify old hint files should not exist too
		for _, fid := range firstIDs {
			oldHintPath := getHintPath(fid, opts.Dir)
			_, err = os.Stat(oldHintPath)
			require.Error(t, err, "Old hint file %s should not exist too", oldHintPath)
		}

		require.NoError(t, db.Close())
		removeDir(opts.Dir)
	})
}

// TestHintFileIntegration_MultipleMerges tests multiple merge operations
func TestHintFileIntegration_MultipleMerges(t *testing.T) {
	runForMergeModes(t, func(t *testing.T, mode mergeTestMode) {
		bucket := "bucket"
		opts := DefaultOptions
		opts.SegmentSize = 32 * KB // Smaller segment size to trigger more merges
		opts.Dir = filepath.Join(t.TempDir(), fmt.Sprintf("test-hintfile-multi-merge-%s", mode.name))
		opts.EnableHintFile = true
		opts.EnableMergeV2 = mode.enableMergeV2

		removeDir(opts.Dir)

		db, err := Open(opts)
		require.NoError(t, err)
		txCreateBucket(t, db, DataStructureBTree, bucket, nil)

		// Perform multiple rounds of write->delete->merge
		for round := 0; round < 3; round++ {
			// Write data
			start := round * 500
			end := (round + 1) * 500
			for i := start; i < end; i++ {
				txPut(t, db, bucket, testutils.GetTestBytes(i), testutils.GetTestBytes(i), Persistent, nil, nil)
			}

			// Delete some data
			for i := start; i < start+100; i++ {
				txDel(t, db, bucket, testutils.GetTestBytes(i), nil)
			}

			// Perform merge
			require.NoError(t, db.Merge())

			// Verify hint files are created for all merged files
			sets := collectMergeFileSets(t, opts.Dir)
			idsToCheck := dataFileIDsForMode(mode, sets)
			require.Greater(t, len(idsToCheck), 0)

			// Check that hint files exist for all merged files
			for _, fid := range idsToCheck {
				hintPath := getHintPath(fid, opts.Dir)
				_, err = os.Stat(hintPath)
				require.NoError(t, err, "Hint file should exist after merge for file %d", fid)
			}
		}

		// Verify all data is correct
		for round := 0; round < 3; round++ {
			start := round * 500
			end := (round + 1) * 500

			// Check deleted data
			for i := start; i < start+100; i++ {
				txGet(t, db, bucket, testutils.GetTestBytes(i), testutils.GetTestBytes(i), ErrKeyNotFound)
			}

			// Check remaining data
			for i := start + 100; i < end; i++ {
				txGet(t, db, bucket, testutils.GetTestBytes(i), testutils.GetTestBytes(i), nil)
			}
		}

		require.NoError(t, db.Close())

		// Restart and verify again
		db, err = Open(opts)
		require.NoError(t, err)

		for round := 0; round < 3; round++ {
			start := round * 500
			end := (round + 1) * 500

			// Check deleted data
			for i := start; i < start+100; i++ {
				txGet(t, db, bucket, testutils.GetTestBytes(i), testutils.GetTestBytes(i), ErrKeyNotFound)
			}

			// Check remaining data
			for i := start + 100; i < end; i++ {
				txGet(t, db, bucket, testutils.GetTestBytes(i), testutils.GetTestBytes(i), nil)
			}
		}

		require.NoError(t, db.Close())
		removeDir(opts.Dir)
	})
}

// TestHintFileIntegration_MixedDataStructures tests hint files with mixed data structures
func TestHintFileIntegration_MixedDataStructures(t *testing.T) {
	runForMergeModes(t, func(t *testing.T, mode mergeTestMode) {
		opts := DefaultOptions
		opts.SegmentSize = 64 * KB
		opts.Dir = filepath.Join(t.TempDir(), fmt.Sprintf("test-hintfile-mixed-ds-%s", mode.name))
		opts.EnableHintFile = true
		opts.EnableMergeV2 = mode.enableMergeV2

		removeDir(opts.Dir)

		db, err := Open(opts)
		require.NoError(t, err)

		// Create buckets for different data structures
		bucketBTree := "bucket_btree"
		bucketSet := "bucket_set"
		bucketList := "bucket_list"
		bucketZSet := "bucket_zset"

		txCreateBucket(t, db, DataStructureBTree, bucketBTree, nil)
		txCreateBucket(t, db, DataStructureSet, bucketSet, nil)
		txCreateBucket(t, db, DataStructureList, bucketList, nil)
		txCreateBucket(t, db, DataStructureSortedSet, bucketZSet, nil)

		// Add data to each structure - increase data size to ensure 2 files are created
		for i := 0; i < 2000; i++ {
			txPut(t, db, bucketBTree, testutils.GetTestBytes(i), testutils.GetTestBytes(i), Persistent, nil, nil)
		}

		setKey := testutils.GetTestBytes(0)
		for i := 0; i < 1000; i++ {
			txSAdd(t, db, bucketSet, setKey, testutils.GetTestBytes(i), nil, nil)
		}

		listKey := testutils.GetTestBytes(0)
		for i := 0; i < 500; i++ {
			txPush(t, db, bucketList, listKey, testutils.GetTestBytes(i), true, nil, nil)
		}

		zsetKey := testutils.GetTestBytes(0)
		for i := 0; i < 300; i++ {
			txZAdd(t, db, bucketZSet, zsetKey, testutils.GetTestBytes(i), float64(i), nil, nil)
		}

		// Delete some data from each structure
		for i := 0; i < 500; i++ {
			txDel(t, db, bucketBTree, testutils.GetTestBytes(i), nil)
		}
		for i := 0; i < 250; i++ {
			txSRem(t, db, bucketSet, setKey, testutils.GetTestBytes(i), nil)
		}
		for i := 0; i < 100; i++ {
			txPop(t, db, bucketList, listKey, testutils.GetTestBytes(i), nil, false)
		}
		for i := 0; i < 50; i++ {
			txZRem(t, db, bucketZSet, zsetKey, testutils.GetTestBytes(i), nil)
		}

		// Perform merge
		require.NoError(t, db.Merge())

		// Verify hint files are created for all merged files
		sets := collectMergeFileSets(t, opts.Dir)
		idsToCheck := dataFileIDsForMode(mode, sets)
		require.GreaterOrEqual(t, len(idsToCheck), 1, "Should have at least 1 data file")

		for _, fid := range idsToCheck {
			hintPath := getHintPath(fid, opts.Dir)
			_, err = os.Stat(hintPath)
			require.NoError(t, err, "Hint file should exist after merge for file %d", fid)
		}

		require.NoError(t, db.Close())

		// Restart and verify all data structures
		db, err = Open(opts)
		require.NoError(t, err)

		// Verify BTree data
		for i := 500; i < 2000; i++ {
			txGet(t, db, bucketBTree, testutils.GetTestBytes(i), testutils.GetTestBytes(i), nil)
		}
		for i := 0; i < 500; i++ {
			txGet(t, db, bucketBTree, testutils.GetTestBytes(i), testutils.GetTestBytes(i), ErrKeyNotFound)
		}

		// Verify Set data
		for i := 250; i < 1000; i++ {
			txSIsMember(t, db, bucketSet, setKey, testutils.GetTestBytes(i), true)
		}
		for i := 0; i < 250; i++ {
			txSIsMember(t, db, bucketSet, setKey, testutils.GetTestBytes(i), false)
		}

		// Verify List data
		txLRange(t, db, bucketList, listKey, 0, -1, 400, nil, nil)

		// Verify SortedSet data
		for i := 50; i < 300; i++ {
			txZScore(t, db, bucketZSet, zsetKey, testutils.GetTestBytes(i), float64(i), nil)
		}
		for i := 0; i < 50; i++ {
			txZScore(t, db, bucketZSet, zsetKey, testutils.GetTestBytes(i), 0, ErrSortedSetMemberNotExist)
		}

		require.NoError(t, db.Close())
		removeDir(opts.Dir)
	})
}

// TestHintFileIntegration_CrashRecovery tests database recovery after simulated crashes
func TestHintFileIntegration_CrashRecovery(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip()
	}
	runForMergeModes(t, func(t *testing.T, mode mergeTestMode) {
		bucket := "bucket"
		opts := DefaultOptions
		opts.SegmentSize = 64 * KB
		opts.Dir = filepath.Join(t.TempDir(), fmt.Sprintf("test-hintfile-crash-%s", mode.name))
		opts.EnableHintFile = true
		opts.EnableMergeV2 = mode.enableMergeV2

		removeDir(opts.Dir)

		// Create database and write data
		db, err := Open(opts)
		require.NoError(t, err)
		txCreateBucket(t, db, DataStructureBTree, bucket, nil)

		n := 2000
		for i := 0; i < n; i++ {
			txPut(t, db, bucket, testutils.GetTestBytes(i), testutils.GetTestBytes(i), Persistent, nil, nil)
		}

		// Perform merge to create hint files
		require.NoError(t, db.Merge())

		// Simulate crash by not properly closing the database
		// (just release resources without calling Close())
		if err := db.ActiveFile.rwManager.Release(); err != nil {
			t.Errorf("Failed to release rwManager: %v", err)
		}
		if err := db.fm.Close(); err != nil {
			t.Errorf("Failed to close file manager: %v", err)
		}
		if err := db.flock.Unlock(); err != nil {
			t.Errorf("Failed to unlock file lock: %v", err)
		}

		// Restart database (should handle incomplete shutdown gracefully)
		db, err = Open(opts)
		require.NoError(t, err)

		// Verify all data is correctly recovered
		for i := 0; i < n; i++ {
			txGet(t, db, bucket, testutils.GetTestBytes(i), testutils.GetTestBytes(i), nil)
		}

		// Verify record count
		dbCnt, err := db.getRecordCount()
		require.NoError(t, err)
		require.Equal(t, int64(n), dbCnt)

		require.NoError(t, db.Close())
		removeDir(opts.Dir)
	})
}

// TestHintFileIntegration_ConcurrentOperations tests hint files with concurrent operations
func TestHintFileIntegration_ConcurrentOperations(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping concurrent test in short mode")
	}

	runForMergeModes(t, func(t *testing.T, mode mergeTestMode) {
		opts := DefaultOptions
		opts.SegmentSize = 64 * KB
		opts.Dir = filepath.Join(t.TempDir(), fmt.Sprintf("test-hintfile-concurrent-%s", mode.name))
		opts.EnableHintFile = true
		opts.EnableMergeV2 = mode.enableMergeV2

		removeDir(opts.Dir)

		db, err := Open(opts)
		require.NoError(t, err)

		bucket := "bucket"
		txCreateBucket(t, db, DataStructureBTree, bucket, nil)

		// Perform concurrent writes
		done := make(chan bool, 20)
		for i := 0; i < 20; i++ {
			go func(id int) {
				for j := 0; j < 100; j++ {
					key := testutils.GetTestBytes(id*100 + j)
					value := testutils.GetTestBytes(id*100 + j)
					txPut(t, db, bucket, key, value, Persistent, nil, nil)
				}
				done <- true
			}(i)
		}

		// Wait for all writes to complete
		for i := 0; i < 20; i++ {
			<-done
		}

		// Perform merge
		require.NoError(t, db.Merge())

		// Verify hint files are created for all merged files
		sets := collectMergeFileSets(t, opts.Dir)
		idsToCheck := dataFileIDsForMode(mode, sets)
		require.Greater(t, len(idsToCheck), 0)

		for _, fid := range idsToCheck {
			hintPath := getHintPath(fid, opts.Dir)
			_, err = os.Stat(hintPath)
			require.NoError(t, err, "Hint file should exist after merge for file %d", fid)
		}

		require.NoError(t, db.Close())

		// Restart and verify all data
		db, err = Open(opts)
		require.NoError(t, err)

		// Verify all data is correctly recovered
		for i := 0; i < 10; i++ {
			for j := 0; j < 100; j++ {
				key := testutils.GetTestBytes(i*100 + j)
				value := testutils.GetTestBytes(i*100 + j)
				txGet(t, db, bucket, key, value, nil)
			}
		}

		require.NoError(t, db.Close())
		removeDir(opts.Dir)
	})
}

// TestHintFileIntegration_LargeDataset tests hint files with large datasets
func TestHintFileIntegration_LargeDataset(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping large dataset test in short mode")
	}

	runForMergeModes(t, func(t *testing.T, mode mergeTestMode) {
		opts := DefaultOptions
		opts.SegmentSize = 256 * KB
		opts.Dir = filepath.Join(t.TempDir(), fmt.Sprintf("test-hintfile-large-%s", mode.name))
		opts.EnableHintFile = true
		opts.EnableMergeV2 = mode.enableMergeV2

		removeDir(opts.Dir)

		db, err := Open(opts)
		require.NoError(t, err)

		bucket := "bucket"
		txCreateBucket(t, db, DataStructureBTree, bucket, nil)

		// Write a large amount of data
		n := 10000
		for i := 0; i < n; i++ {
			txPut(t, db, bucket, testutils.GetTestBytes(i), testutils.GetTestBytes(i), Persistent, nil, nil)
		}

		// Delete some data
		for i := 0; i < n/4; i++ {
			txDel(t, db, bucket, testutils.GetTestBytes(i), nil)
		}

		// Perform merge
		start := time.Now()
		require.NoError(t, db.Merge())
		mergeTime := time.Since(start)
		t.Logf("%s merge completed in %v", mode.name, mergeTime)

		// Verify hint files are created
		sets := collectMergeFileSets(t, opts.Dir)
		idsToCheck := dataFileIDsForMode(mode, sets)
		require.Greater(t, len(idsToCheck), 0)
		hintPath := getHintPath(idsToCheck[len(idsToCheck)-1], opts.Dir)
		_, err = os.Stat(hintPath)
		require.NoError(t, err, "Hint file should exist after merge")

		require.NoError(t, db.Close())

		// Restart and verify recovery
		start = time.Now()
		db, err = Open(opts)
		require.NoError(t, err)
		recoveryTime := time.Since(start)
		t.Logf("%s recovery completed in %v", mode.name, recoveryTime)

		// Verify sample data
		for i := n / 4; i < n/4+100; i++ {
			txGet(t, db, bucket, testutils.GetTestBytes(i), testutils.GetTestBytes(i), nil)
		}
		for i := 0; i < 100; i++ {
			txGet(t, db, bucket, testutils.GetTestBytes(i), testutils.GetTestBytes(i), ErrKeyNotFound)
		}

		// Verify record count
		dbCnt, err := db.getRecordCount()
		require.NoError(t, err)
		require.Equal(t, int64(3*n/4), dbCnt)

		require.NoError(t, db.Close())
		removeDir(opts.Dir)
	})
}

// TestHintFileIntegration_WritesAfterMergeSurviveRestart checks that writes
// made after a merge, into the file that was active when the merge ended, are
// not hidden by a hint file built for that file.
func TestHintFileIntegration_WritesAfterMergeSurviveRestart(t *testing.T) {
	runForMergeModes(t, func(t *testing.T, mode mergeTestMode) {
		bucket := "bucket"
		opts := DefaultOptions
		opts.SegmentSize = KB
		opts.Dir = filepath.Join(t.TempDir(), "test-hintfile-writes-after-merge-"+mode.name)
		opts.EnableHintFile = true
		opts.EnableMergeV2 = mode.enableMergeV2

		db, err := Open(opts)
		require.NoError(t, err)
		txCreateBucket(t, db, DataStructureBTree, bucket, nil)

		for i := 0; i < 60; i++ {
			txPut(t, db, bucket, testutils.GetTestBytes(i%5), testutils.GetTestBytes(i), Persistent, nil, nil)
		}
		require.NoError(t, db.Merge())

		txPut(t, db, bucket, testutils.GetTestBytes(0), []byte("after-merge"), Persistent, nil, nil)
		txPut(t, db, bucket, []byte("new-key"), []byte("new-value"), Persistent, nil, nil)
		txDel(t, db, bucket, testutils.GetTestBytes(1), nil)
		require.NoError(t, db.Close())

		db, err = Open(opts)
		require.NoError(t, err)
		txGet(t, db, bucket, testutils.GetTestBytes(0), []byte("after-merge"), nil)
		txGet(t, db, bucket, []byte("new-key"), []byte("new-value"), nil)
		txGet(t, db, bucket, testutils.GetTestBytes(1), nil, ErrKeyNotFound)
		txGet(t, db, bucket, testutils.GetTestBytes(2), testutils.GetTestBytes(57), nil)
		require.NoError(t, db.Close())
	})
}

// TestHintFileIntegration_MergeAfterRestartKeepsData checks that a merge keeps
// the entries whose index records were rebuilt from hint files on open. Hint
// files don't store the TxID of an entry, so such records can't be matched to
// their entries by TxID.
func TestHintFileIntegration_MergeAfterRestartKeepsData(t *testing.T) {
	runForMergeModes(t, func(t *testing.T, mode mergeTestMode) {
		for _, idxMode := range []EntryIdxMode{HintKeyValAndRAMIdxMode, HintKeyAndRAMIdxMode} {
			kvBucket, listBucket := "kv", "list"
			opts := DefaultOptions
			opts.SegmentSize = KB
			opts.Dir = filepath.Join(t.TempDir(), "test-hintfile-merge-after-restart-"+mode.name)
			opts.EnableHintFile = true
			opts.EnableMergeV2 = mode.enableMergeV2
			opts.EntryIdxMode = idxMode

			db, err := Open(opts)
			require.NoError(t, err)
			txCreateBucket(t, db, DataStructureBTree, kvBucket, nil)
			txCreateBucket(t, db, DataStructureList, listBucket, nil)

			txPut(t, db, kvBucket, []byte("cold"), []byte("value"), Persistent, nil, nil)
			txPush(t, db, listBucket, []byte("list"), []byte("a"), false, nil, nil)
			txPush(t, db, listBucket, []byte("list"), []byte("b"), false, nil, nil)
			churn := func() {
				for i := 0; i < 60; i++ {
					txPut(t, db, kvBucket, testutils.GetTestBytes(i%3), testutils.GetTestBytes(i), Persistent, nil, nil)
				}
			}
			check := func() {
				txGet(t, db, kvBucket, []byte("cold"), []byte("value"), nil)
				txLRange(t, db, listBucket, []byte("list"), 0, -1, 2, [][]byte{[]byte("a"), []byte("b")}, nil)
				txGet(t, db, kvBucket, testutils.GetTestBytes(0), testutils.GetTestBytes(57), nil)
			}

			churn()
			require.NoError(t, db.Merge())
			require.NoError(t, db.Close())

			// The cold entries are now indexed from the hint files.
			db, err = Open(opts)
			require.NoError(t, err)
			check()

			churn()
			require.NoError(t, db.Merge())
			check()
			require.NoError(t, db.Close())

			db, err = Open(opts)
			require.NoError(t, err)
			check()
			require.NoError(t, db.Close())
		}
	})
}

func TestLoadHintFileCorruptedFallbackAtomic(t *testing.T) {
	copyDBDir := func(t *testing.T, src, dst string) {
		t.Helper()
		entries, err := os.ReadDir(src)
		require.NoError(t, err)
		for _, entry := range entries {
			if entry.IsDir() || entry.Name() == FLockName {
				continue
			}
			data, err := os.ReadFile(filepath.Join(src, entry.Name()))
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(filepath.Join(dst, entry.Name()), data, 0o644))
		}
	}

	readHintEntries := func(t *testing.T, hintPath string) []*HintEntry {
		t.Helper()
		reader := &HintFileReader{}
		require.NoError(t, reader.Open(hintPath))
		defer func() { _ = reader.Close() }()

		var entries []*HintEntry
		for {
			e, err := reader.Read()
			if err == io.EOF {
				break
			}
			require.NoError(t, err)
			entries = append(entries, e)
		}
		return entries
	}

	writeHintEntries := func(t *testing.T, hintPath string, entries []*HintEntry) {
		t.Helper()
		writer := &HintFileWriter{}
		require.NoError(t, writer.Create(hintPath))
		for _, e := range entries {
			require.NoError(t, writer.Write(e))
		}
		require.NoError(t, writer.Sync())
		require.NoError(t, writer.Close())
	}

	cloneHintEntry := func(e *HintEntry) *HintEntry {
		cp := *e
		cp.Key = append([]byte(nil), e.Key...)
		return &cp
	}

	newDirectHintTestDB := func(t *testing.T, opts Options) *DB {
		t.Helper()
		testDB := &DB{
			opt:                     opts,
			fm:                      NewFileManager(opts.RWMode, opts.MaxFdNumsInCache, opts.CleanFdsCacheThreshold, opts.SegmentSize),
			hintKeyAndRAMIdxModeLru: utils.NewLruCache(opts.HintKeyAndRAMIdxCacheSize),
		}
		testDB.ttlService = ttl.NewService(ttl.NewRealClock(), opts.TTLConfig, nil)
		testDB.Index = testDB.newIndex()
		bm, err := NewBucketManager(opts.Dir)
		require.NoError(t, err)
		testDB.bucketMgr = bm
		require.NoError(t, testDB.rebuildBucketManager())
		return testDB
	}

	assertDirectLoadFailsAtomically := func(t *testing.T, opts Options, fid int64, expectedErr error) {
		t.Helper()
		testDB := newDirectHintTestDB(t, opts)
		defer func() {
			_ = testDB.bucketMgr.Close()
			_ = testDB.fm.Close()
		}()

		loaded, err := testDB.loadHintFile(fid)
		require.False(t, loaded)
		require.Error(t, err)
		if expectedErr != nil {
			require.ErrorIs(t, err, expectedErr)
		}
		require.Equal(t, 0, testDB.KeyCount, "failed loadHintFile must not mutate KeyCount")
		require.Empty(t, testDB.Index.BTree.Idx)
		require.Empty(t, testDB.Index.List.Idx)
		require.Empty(t, testDB.Index.Set.Idx)
		require.Empty(t, testDB.Index.SortedSet.Idx)
	}

	const (
		kvBucket   = "kv"
		listBucket = "list"
		setBucket  = "set"
		zsetBucket = "zset"
		btKeys     = 10
	)
	listKey := []byte("list-ttl-key")
	setKey := []byte("set-key")
	zsetKey := []byte("zset-key")
	valPad := bytes.Repeat([]byte("v"), 350)

	verifyRecoveredDB := func(t *testing.T, db *DB, wantKeyCount int, wantRecordCount int64) {
		t.Helper()
		require.Equal(t, wantKeyCount, db.KeyCount)
		require.Equal(t, wantRecordCount, db.RecordCount)
		gotRecCnt, err := db.getRecordCount()
		require.NoError(t, err)
		require.Equal(t, wantRecordCount, gotRecCnt)

		for i := 0; i < btKeys; i++ {
			wantVal := append([]byte(fmt.Sprintf("final-%02d-", i)), valPad...)
			txGet(t, db, kvBucket, []byte(fmt.Sprintf("k-%02d", i)), wantVal, nil)
		}

		require.NoError(t, db.View(func(tx *Tx) error {
			items, err := tx.LRange(listBucket, listKey, 0, -1)
			require.NoError(t, err)
			require.Equal(t, [][]byte{[]byte("a"), []byte("b"), []byte("c")}, items)

			listTTL, err := tx.GetListTTL(listBucket, listKey)
			require.NoError(t, err)
			require.Greater(t, listTTL, uint32(0))

			members, err := tx.SMembers(setBucket, setKey)
			require.NoError(t, err)
			require.Len(t, members, 2)

			zmembers, err := tx.ZRangeByScore(zsetBucket, zsetKey, 0, 10, nil)
			require.NoError(t, err)
			require.Len(t, zmembers, 2)
			return nil
		}))
	}

	for _, idxMode := range []EntryIdxMode{HintKeyValAndRAMIdxMode, HintKeyAndRAMIdxMode} {
		modeName := "HintKeyValAndRAMIdxMode"
		if idxMode == HintKeyAndRAMIdxMode {
			modeName = "HintKeyAndRAMIdxMode"
		}

		t.Run(modeName, func(t *testing.T) {
			seedDir := t.TempDir()
			opts := DefaultOptions
			opts.Dir = seedDir
			opts.SegmentSize = 8 * KB
			opts.EnableMergeV2 = true
			opts.EnableHintFile = true
			opts.EntryIdxMode = idxMode
			opts.HintKeyAndRAMIdxCacheSize = 0
			opts.SyncEnable = false

			db, err := Open(opts)
			require.NoError(t, err)

			txCreateBucket(t, db, DataStructureBTree, kvBucket, nil)
			txCreateBucket(t, db, DataStructureList, listBucket, nil)
			txCreateBucket(t, db, DataStructureSet, setBucket, nil)
			txCreateBucket(t, db, DataStructureSortedSet, zsetBucket, nil)

			// Overwrite the same keys multiple times to generate >= 2 files
			// while keeping the post-merge output inside merge_0.dat/merge_0.hint.
			for round := 0; round < 4; round++ {
				for i := 0; i < btKeys; i++ {
					prefix := fmt.Sprintf("r%d-%02d-", round, i)
					if round == 3 {
						prefix = fmt.Sprintf("final-%02d-", i)
					}
					txPut(t, db, kvBucket, []byte(fmt.Sprintf("k-%02d", i)), append([]byte(prefix), valPad...), Persistent, nil, nil)
				}
			}
			require.NoError(t, db.Update(func(tx *Tx) error {
				return tx.RPush(listBucket, listKey, []byte("a"), []byte("b"), []byte("c"))
			}))
			require.NoError(t, db.Update(func(tx *Tx) error {
				return tx.ExpireList(listBucket, listKey, 3600)
			}))
			require.NoError(t, db.Update(func(tx *Tx) error {
				return tx.SAdd(setBucket, setKey, []byte("s1"), []byte("s2"))
			}))
			require.NoError(t, db.Update(func(tx *Tx) error {
				if err := tx.ZAdd(zsetBucket, zsetKey, 1.5, []byte("z1")); err != nil {
					return err
				}
				return tx.ZAdd(zsetBucket, zsetKey, 2.5, []byte("z2"))
			}))

			require.NoError(t, db.Merge())
			require.NoError(t, db.Close())

			mergeFid := GetMergeFileID(0)
			seedHintPath := getHintPath(mergeFid, seedDir)
			_, err = os.Stat(seedHintPath)
			require.NoError(t, err)
			_, err = os.Stat(getHintPath(GetMergeFileID(1), seedDir))
			require.ErrorIs(t, err, os.ErrNotExist, "all merged entries should fit in merge_0")

			baseEntries := readHintEntries(t, seedHintPath)
			require.GreaterOrEqual(t, len(baseEntries), 18)

			// Baseline clean reopen via hint file.
			cleanDir := t.TempDir()
			copyDBDir(t, seedDir, cleanDir)
			cleanOpts := opts
			cleanOpts.Dir = cleanDir
			cleanDB, err := Open(cleanOpts)
			require.NoError(t, err)
			baseKeyCount := cleanDB.KeyCount
			baseRecordCount := cleanDB.RecordCount
			verifyRecoveredDB(t, cleanDB, baseKeyCount, baseRecordCount)
			require.NoError(t, cleanDB.Close())

			runCase := func(name string, corrupt func(t *testing.T, dir string, entries []*HintEntry), wantErr error) {
				t.Helper()
				t.Run(name, func(t *testing.T) {
					workDir := t.TempDir()
					copyDBDir(t, seedDir, workDir)

					cloned := make([]*HintEntry, len(baseEntries))
					for i, e := range baseEntries {
						cloned[i] = cloneHintEntry(e)
					}
					corrupt(t, workDir, cloned)

					caseOpts := opts
					caseOpts.Dir = workDir
					assertDirectLoadFailsAtomically(t, caseOpts, mergeFid, wantErr)

					reopened, err := Open(caseOpts)
					require.NoError(t, err)
					defer func() { _ = reopened.Close() }()
					verifyRecoveredDB(t, reopened, baseKeyCount, baseRecordCount)
				})
			}

			runCase("truncated_mid_hint", func(t *testing.T, dir string, entries []*HintEntry) {
				hintPath := getHintPath(mergeFid, dir)
				raw, err := os.ReadFile(hintPath)
				require.NoError(t, err)
				// Keep several valid leading entries, then cut mid-entry.
				cut := 0
				for i := 0; i < 5; i++ {
					cut += len(entries[i].Encode())
				}
				sixth := len(entries[5].Encode())
				cut += sixth / 2
				require.Less(t, cut, len(raw))
				require.NoError(t, os.WriteFile(hintPath, raw[:cut], 0o644))
			}, ErrHintFileCorrupted)

			runCase("bogus_ds_no_panic", func(t *testing.T, dir string, entries []*HintEntry) {
				entries[len(entries)/2].Ds = 99
				writeHintEntries(t, getHintPath(mergeFid, dir), entries)
			}, ErrHintFileCorrupted)

			runCase("bogus_flag", func(t *testing.T, dir string, entries []*HintEntry) {
				entries[len(entries)/2].Flag = 999
				writeHintEntries(t, getHintPath(mergeFid, dir), entries)
			}, ErrHintFileCorrupted)

			runCase("mismatched_file_id", func(t *testing.T, dir string, entries []*HintEntry) {
				entries[len(entries)/2].FileID = mergeFid - 1
				writeHintEntries(t, getHintPath(mergeFid, dir), entries)
			}, ErrHintFileCorrupted)

			tamperDataPos := func(match func(*HintEntry) bool, corruptPos func(uint64) uint64) func(*testing.T, string, []*HintEntry) {
				return func(t *testing.T, dir string, entries []*HintEntry) {
					found := false
					for _, e := range entries {
						if match(e) {
							e.DataPos = corruptPos(e.DataPos)
							found = true
							break
						}
					}
					require.True(t, found, "matching hint entry not found")
					writeHintEntries(t, getHintPath(mergeFid, dir), entries)
				}
			}

			runCase("out_of_bounds_data_pos", tamperDataPos(func(e *HintEntry) bool {
				return e.Ds == DataStructureBTree
			}, func(uint64) uint64 {
				return uint64(opts.SegmentSize) + 100
			}), ErrHintFileCorrupted)

			runCase("tampered_value_size_no_panic", func(t *testing.T, dir string, entries []*HintEntry) {
				found := false
				for _, e := range entries {
					if e.Ds == DataStructureSet {
						e.ValueSize = uint32(opts.SegmentSize) - uint32(e.DataPos) - e.KeySize
						found = true
						break
					}
				}
				require.True(t, found, "set hint entry not found")
				writeHintEntries(t, getHintPath(mergeFid, dir), entries)
			}, nil)

			if idxMode == HintKeyValAndRAMIdxMode {
				runCase("value_read_failure_btree", tamperDataPos(func(e *HintEntry) bool {
					return e.Ds == DataStructureBTree
				}, func(pos uint64) uint64 {
					return pos + 1
				}), nil)
			} else {
				runCase("value_read_failure_set", tamperDataPos(func(e *HintEntry) bool {
					return e.Ds == DataStructureSet
				}, func(pos uint64) uint64 {
					return pos + 1
				}), nil)
				runCase("value_read_failure_zset", tamperDataPos(func(e *HintEntry) bool {
					return e.Ds == DataStructureSortedSet
				}, func(pos uint64) uint64 {
					return pos + 1
				}), nil)
				runCase("value_read_failure_list_ttl", tamperDataPos(func(e *HintEntry) bool {
					return e.Ds == DataStructureList && e.Flag == DataExpireListFlag
				}, func(pos uint64) uint64 {
					return pos + 1
				}), nil)

				t.Run("phase2_apply_failure_resets_cleanly", func(t *testing.T) {
					workDir := t.TempDir()
					copyDBDir(t, seedDir, workDir)

					var listBucketID uint64
					for _, e := range baseEntries {
						if e.Ds == DataStructureList {
							listBucketID = e.BucketId
							break
						}
					}
					require.NotZero(t, listBucketID)

					cloned := make([]*HintEntry, len(baseEntries), len(baseEntries)+1)
					for i, e := range baseEntries {
						cloned[i] = cloneHintEntry(e)
					}
					cloned = append(cloned, &HintEntry{
						BucketId:  listBucketID,
						KeySize:   uint32(len("nonexistent-list")),
						ValueSize: 0,
						Timestamp: uint64(time.Now().Unix()),
						TTL:       Persistent,
						Flag:      DataLPopFlag,
						Status:    Committed,
						Ds:        DataStructureList,
						DataPos:   0,
						FileID:    mergeFid,
						Key:       []byte("nonexistent-list"),
					})
					writeHintEntries(t, getHintPath(mergeFid, workDir), cloned)

					caseOpts := opts
					caseOpts.Dir = workDir
					testDB := newDirectHintTestDB(t, caseOpts)
					loaded, err := testDB.loadHintFile(mergeFid)
					_ = testDB.bucketMgr.Close()
					_ = testDB.fm.Close()
					require.False(t, loaded)
					require.ErrorIs(t, err, errHintApplyFailed)
					require.Equal(t, 0, testDB.KeyCount)

					reopened, err := Open(caseOpts)
					require.NoError(t, err)
					defer func() { _ = reopened.Close() }()
					verifyRecoveredDB(t, reopened, baseKeyCount, baseRecordCount)
				})
			}
		})
	}
}
