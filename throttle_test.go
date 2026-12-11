package nutsdb

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestThrottleBlocksWhenAllSlotsAreTaken(t *testing.T) {
	const maxWorkers = 3
	th := NewThrottle(maxWorkers)

	for i := 0; i < maxWorkers; i++ {
		require.NoError(t, th.Do())
	}

	started := make(chan error, 1)
	go func() {
		started <- th.Do()
	}()

	select {
	case err := <-started:
		t.Fatalf("Do returned while all slots were taken (err: %v)", err)
	case <-time.After(50 * time.Millisecond):
	}

	th.Done(nil)

	select {
	case err := <-started:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("Do did not return after a slot was freed")
	}

	for i := 0; i < maxWorkers; i++ {
		th.Done(nil)
	}
	require.NoError(t, th.Finish())
}

func TestThrottleFinishReturnsWorkerError(t *testing.T) {
	errWorker := errors.New("worker failed")
	th := NewThrottle(2)

	require.NoError(t, th.Do())
	th.Done(nil)
	require.NoError(t, th.Do())
	th.Done(errWorker)

	require.ErrorIs(t, th.Finish(), errWorker)
	// Later calls return the same error without waiting again.
	require.ErrorIs(t, th.Finish(), errWorker)
}

func TestThrottleFinishWithoutErrors(t *testing.T) {
	th := NewThrottle(1)
	require.NoError(t, th.Do())
	th.Done(nil)

	require.NoError(t, th.Finish())
	require.NoError(t, th.Finish())
}

func TestThrottleDoReturnsErrorFromEarlierWorker(t *testing.T) {
	errWorker := errors.New("worker failed")
	th := NewThrottle(2)

	require.NoError(t, th.Do())
	require.NoError(t, th.Do())
	th.Done(errWorker)

	// One slot is free and an error is pending, so Do may take the slot first.
	// Once all slots are taken, it has to return the pending error.
	err := th.Do()
	if err == nil {
		err = th.Do()
	}
	require.ErrorIs(t, err, errWorker)
}

func TestThrottleDoneWithoutDoPanics(t *testing.T) {
	th := NewThrottle(1)
	require.PanicsWithValue(t, "Throttle Do Done mismatch", func() {
		th.Done(nil)
	})
}
