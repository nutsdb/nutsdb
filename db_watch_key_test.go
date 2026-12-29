package nutsdb

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDB_WatchReusedKey(t *testing.T) {
	wm := NewWatchManager()
	defer wm.close()
	db := &DB{watchMgr: wm}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	key := []byte("one")
	w, err := db.Watch(ctx, "bucket", key, func(*Message) error { return nil })
	require.NoError(t, err)
	copy(key, "two")
	cancel()
	require.NoError(t, w.Run())

	wm.mu.Lock()
	defer wm.mu.Unlock()
	require.NotContains(t, wm.lookup["bucket"], "one")
}
