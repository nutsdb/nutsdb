package nutsdb

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

type mockHintWriter struct {
	entries []*HintEntry
	synced  int
	closed  bool
}

func (m *mockHintWriter) Create(string) error { return nil }

func (m *mockHintWriter) Write(entry *HintEntry) error {
	clone := *entry
	if len(entry.Key) > 0 {
		clone.Key = append([]byte(nil), entry.Key...)
	}
	m.entries = append(m.entries, &clone)
	return nil
}

func (m *mockHintWriter) Sync() error {
	m.synced++
	return nil
}

func (m *mockHintWriter) Close() error {
	m.closed = true
	return nil
}

func TestHintCollectorFlushEvery(t *testing.T) {
	writer := &mockHintWriter{}
	collector := &HintCollector{writer: writer, buf: make([]HintEntry, 0, 2), fileID: 42, flushEvery: 2}

	entry := &HintEntry{Key: []byte("foo")}
	if err := collector.Add(entry); err != nil {
		t.Fatalf("add returned error: %v", err)
	}
	if len(writer.entries) != 0 {
		t.Fatalf("expected no flush before threshold, got %d entries", len(writer.entries))
	}

	if err := collector.Add(&HintEntry{Key: []byte("bar")}); err != nil {
		t.Fatalf("add returned error: %v", err)
	}

	if len(writer.entries) != 2 {
		t.Fatalf("expected 2 flushed entries, got %d", len(writer.entries))
	}

	if !bytes.Equal(writer.entries[0].Key, []byte("foo")) || writer.entries[0].FileID != 42 {
		t.Fatalf("unexpected first entry: %+v", writer.entries[0])
	}
	if !bytes.Equal(writer.entries[1].Key, []byte("bar")) || writer.entries[1].FileID != 42 {
		t.Fatalf("unexpected second entry: %+v", writer.entries[1])
	}
	if writer.synced != 1 {
		t.Fatalf("expected 1 sync, got %d", writer.synced)
	}
}

func TestHintCollectorFlushAndClose(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "test.hint")
	writer := &HintFileWriter{}
	if err := writer.Create(path); err != nil {
		t.Fatalf("create writer: %v", err)
	}

	collector := NewHintCollector(7, writer, 2)

	if err := collector.Add(&HintEntry{Key: []byte("a")}); err != nil {
		t.Fatalf("add: %v", err)
	}
	if err := collector.Sync(); err != nil {
		t.Fatalf("sync: %v", err)
	}

	if err := collector.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read hint file: %v", err)
	}
	if len(data) == 0 {
		t.Fatalf("hint file empty")
	}
}

func TestHintCollectorCloseClosesWriterOnFlushFailure(t *testing.T) {
	writeErr := errors.New("hint write failed")
	syncErr := errors.New("hint sync failed")
	closeErr := errors.New("hint close failed")

	t.Run("write failure still closes writer", func(t *testing.T) {
		writer := &failingHintWriter{writeErr: writeErr}
		collector := NewHintCollector(1, writer, 10)
		if err := collector.Add(&HintEntry{Key: []byte("k")}); err != nil {
			t.Fatalf("add: %v", err)
		}

		err := collector.Close()
		if !errors.Is(err, writeErr) {
			t.Fatalf("Close error = %v, want %v", err, writeErr)
		}
		if writer.closeCalls != 1 {
			t.Fatalf("writer closeCalls = %d, want 1", writer.closeCalls)
		}
		if err := collector.Add(&HintEntry{Key: []byte("k2")}); !errors.Is(err, errHintCollectorClosed) {
			t.Fatalf("collector should be closed after Close error, got %v", err)
		}
		if err := collector.Close(); err != nil {
			t.Fatalf("second Close should be no-op, got %v", err)
		}
		if writer.closeCalls != 1 {
			t.Fatalf("writer closeCalls after second Close = %d, want 1", writer.closeCalls)
		}
	})

	t.Run("sync failure still closes writer", func(t *testing.T) {
		writer := &failingHintWriter{syncErr: syncErr}
		collector := NewHintCollector(1, writer, 10)
		if err := collector.Add(&HintEntry{Key: []byte("k")}); err != nil {
			t.Fatalf("add: %v", err)
		}

		err := collector.Close()
		if !errors.Is(err, syncErr) {
			t.Fatalf("Close error = %v, want %v", err, syncErr)
		}
		if writer.closeCalls != 1 {
			t.Fatalf("writer closeCalls = %d, want 1", writer.closeCalls)
		}
	})

	t.Run("flush and close errors are joined", func(t *testing.T) {
		writer := &failingHintWriter{writeErr: writeErr, closeErr: closeErr}
		collector := NewHintCollector(1, writer, 10)
		if err := collector.Add(&HintEntry{Key: []byte("k")}); err != nil {
			t.Fatalf("add: %v", err)
		}

		err := collector.Close()
		if !errors.Is(err, writeErr) || !errors.Is(err, closeErr) {
			t.Fatalf("Close error = %v, want both writeErr and closeErr", err)
		}
		if writer.closeCalls != 1 {
			t.Fatalf("writer closeCalls = %d, want 1", writer.closeCalls)
		}
	})
}

func TestHintCollectorAbortClosesWithoutFlushOrSync(t *testing.T) {
	writer := &failingHintWriter{
		writeErr: errors.New("unexpected write"),
		syncErr:  errors.New("unexpected sync"),
	}
	collector := NewHintCollector(1, writer, 10)
	if err := collector.Add(&HintEntry{Key: []byte("k1")}); err != nil {
		t.Fatalf("add: %v", err)
	}

	if err := collector.Abort(); err != nil {
		t.Fatalf("Abort: %v", err)
	}
	if writer.writeCalls != 0 {
		t.Fatalf("Abort should not write buffered entries, got writeCalls=%d", writer.writeCalls)
	}
	if writer.syncCalls != 0 {
		t.Fatalf("Abort should not sync writer, got syncCalls=%d", writer.syncCalls)
	}
	if writer.closeCalls != 1 {
		t.Fatalf("Abort should close writer once, got closeCalls=%d", writer.closeCalls)
	}
	if err := collector.Add(&HintEntry{Key: []byte("k2")}); !errors.Is(err, errHintCollectorClosed) {
		t.Fatalf("Add after Abort should fail with errHintCollectorClosed, got %v", err)
	}
	if err := collector.Abort(); err != nil {
		t.Fatalf("second Abort should be no-op, got %v", err)
	}
	if err := collector.Close(); err != nil {
		t.Fatalf("Close after Abort should be no-op, got %v", err)
	}
	if writer.closeCalls != 1 || writer.writeCalls != 0 || writer.syncCalls != 0 {
		t.Fatalf("unexpected calls after idempotent Abort/Close: write=%d sync=%d close=%d",
			writer.writeCalls, writer.syncCalls, writer.closeCalls)
	}
}
