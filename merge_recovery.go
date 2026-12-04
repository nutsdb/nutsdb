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
		return nil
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
		if err := purgeMergeFiles(db.opt.Dir, keep); err != nil {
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
			if err := mergeRemoveFile(getDataPath(fid, db.opt.Dir)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("remove old data file %d: %w", fid, err)
			}
			if err := mergeRemoveFile(getHintPath(fid, db.opt.Dir)); err != nil && !errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("remove old hint file %d: %w", fid, err)
			}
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
