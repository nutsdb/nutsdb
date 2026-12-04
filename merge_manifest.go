package nutsdb

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

type mergeManifestStatus string

const (
	mergeManifestFileName       = "merge_manifest.json"
	mergeManifestTempFileSuffix = ".tmp"

	manifestStatusWriting   mergeManifestStatus = "writing"
	manifestStatusCommitted mergeManifestStatus = "committed"
)

type mergeManifest struct {
	Status            mergeManifestStatus `json:"status"`
	MergeSeqMax       int                 `json:"mergeSeqMax"`
	PendingOldFileIDs []int64             `json:"pendingOldFileIDs"`
}

func loadMergeManifest(dir string) (*mergeManifest, error) {
	path := filepath.Join(dir, mergeManifestFileName)
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read merge manifest: %w", err)
	}
	var manifest mergeManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, fmt.Errorf("decode merge manifest: %w", err)
	}
	return &manifest, nil
}

// writeMergeManifest durably replaces merge_manifest.json: the payload goes to
// a tmp file that is fsynced before being renamed over the manifest, and the
// directory is fsynced afterwards so the rename itself is durable. Without the
// fsyncs a power loss can leave a zero-length or truncated manifest, which
// makes the database unopenable.
//
// The returned bool reports whether the rename already happened. Once it has,
// the new manifest is visible on disk and the caller must not roll the merge
// back: a failed directory sync only means the rename may not survive a power
// loss, it is not a rollback point.
func writeMergeManifest(dir string, manifest *mergeManifest) (renamed bool, err error) {
	data, err := json.Marshal(manifest)
	if err != nil {
		return false, fmt.Errorf("encode merge manifest: %w", err)
	}
	manifestPath := filepath.Join(dir, mergeManifestFileName)
	tmpPath := manifestPath + mergeManifestTempFileSuffix

	tmp, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return false, fmt.Errorf("open manifest tmp: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return false, fmt.Errorf("write manifest tmp: %w", err)
	}
	if err := mergeSyncFile(tmp); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return false, fmt.Errorf("sync manifest tmp: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return false, fmt.Errorf("close manifest tmp: %w", err)
	}
	if err := mergeRenameFile(tmpPath, manifestPath); err != nil {
		_ = os.Remove(tmpPath)
		return false, fmt.Errorf("rename manifest tmp: %w", err)
	}
	if err := mergeSyncDir(dir); err != nil {
		return true, fmt.Errorf("sync manifest dir: %w", err)
	}
	return true, nil
}

// removeMergeManifest deletes the manifest and syncs the directory, so that a
// manifest the recovery already acted on cannot reappear after a power loss.
func removeMergeManifest(dir string) error {
	path := filepath.Join(dir, mergeManifestFileName)
	if err := mergeRemoveFile(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove merge manifest: %w", err)
	}
	if err := mergeSyncDir(dir); err != nil {
		return fmt.Errorf("sync manifest dir after remove: %w", err)
	}
	return nil
}

// removeMergeManifestTemp drops a manifest temp file left behind by a crash
// between writing the temp file and renaming it over the manifest.
func removeMergeManifestTemp(dir string) error {
	path := filepath.Join(dir, mergeManifestFileName+mergeManifestTempFileSuffix)
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove merge manifest tmp: %w", err)
	}
	return nil
}
