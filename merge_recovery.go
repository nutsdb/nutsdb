package nutsdb

import (
	"errors"
	"fmt"
	"os"
)

func (db *DB) recoverMergeManifest() error {
	manifest, err := loadMergeManifest(db.opt.Dir)
	if err != nil {
		return err
	}
	if manifest == nil {
		// A crash while writing the very first manifest leaves its temp file
		// behind without a manifest to recover from.
		return removeMergeManifestTemp(db.opt.Dir)
	}

	switch manifest.Status {
	case manifestStatusWriting:
		keep := make(map[int64]struct{}, len(manifest.PendingOldFileIDs))
		for _, fid := range manifest.PendingOldFileIDs {
			if !IsMergeFile(fid) {
				continue
			}
			keep[fid] = struct{}{}
		}
		if err := purgeMergeFilesWithHook(db.opt.Dir, keep, db.closeCachedFd); err != nil {
			return fmt.Errorf("purge stale merge files: %w", err)
		}
		if err := mergeSyncDir(db.opt.Dir); err != nil {
			return fmt.Errorf("sync dir after purging merge files: %w", err)
		}
		if err := removeMergeManifest(db.opt.Dir); err != nil {
			return err
		}
	case manifestStatusCommitted:
		for _, fid := range manifest.PendingOldFileIDs {
			dataPath := getDataPath(fid, db.opt.Dir)
			db.closeCachedFd(dataPath)
			if err := mergeRemoveFile(dataPath); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("remove old data file %d: %w", fid, err)
			}
			if err := mergeRemoveFile(getHintPath(fid, db.opt.Dir)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("remove old hint file %d: %w", fid, err)
			}
		}
		if err := removeMergeManifestTemp(db.opt.Dir); err != nil {
			return err
		}
		// The removals must be durable before the manifest goes away, so that a
		// power loss cannot resurrect an old file next to a merge file that
		// already replaced it.
		if err := mergeSyncDir(db.opt.Dir); err != nil {
			return fmt.Errorf("sync dir after removing old files: %w", err)
		}
		if err := removeMergeManifest(db.opt.Dir); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unknown merge manifest status %q", manifest.Status)
	}

	return nil
}

// closeCachedFd closes the file descriptor cached for path, if any. Recovery
// may run while the database is live (a leftover manifest from an interrupted
// merge), so a cached descriptor must not survive the removal of its file.
// The file manager is not initialized yet in every call path, hence the nil
// checks.
func (db *DB) closeCachedFd(path string) {
	if db.fm == nil || db.fm.fdm == nil {
		return
	}
	_ = db.fm.fdm.CloseByPath(path)
}
