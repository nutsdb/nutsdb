package nutsdb

import "os"

// Durability hooks of the merge V2 crash-consistency barrier. Production code
// always runs the real OS operations; tests replace them to record the order
// of the barrier steps and to inject a failure at one specific step, restoring
// the originals with t.Cleanup.
var (
	// mergeSyncFile fsyncs the merge manifest tmp file before it is renamed
	// over the manifest.
	mergeSyncFile = (*os.File).Sync

	// mergeSyncDir fsyncs a directory so that the entries created, renamed or
	// unlinked inside it survive a power loss.
	mergeSyncDir = syncDir

	// mergeRenameFile publishes a synced tmp file under its final name.
	mergeRenameFile = os.Rename

	// mergeRemoveFile unlinks a merge output, an old file or the manifest.
	mergeRemoveFile = os.Remove

	// mergeSyncDataFile syncs a merge output data file before it is closed.
	mergeSyncDataFile = func(f *DataFile) error { return f.Sync() }

	// mergeNewHintWriter creates the hint file writer of a merge output.
	mergeNewHintWriter = func(path string) (hintWriter, error) {
		w := &HintFileWriter{}
		if err := w.Create(path); err != nil {
			return nil, err
		}
		return w, nil
	}
)
