package booking_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"booking-system/internal/booking"
)

// TestRaceCondition fires N concurrent requests for the SAME seat.
// Exactly one should succeed; the rest must get ErrSeatAlreadyBooked.
func TestRaceCondition(t *testing.T) {
	store := booking.NewStore([]string{"A"}, 1)
	defer store.Shutdown()

	const goroutines = 100
	var (
		successCount atomic.Int64
		failCount    atomic.Int64
		wg           sync.WaitGroup
	)

	// Barrier: all goroutines start at exactly the same moment
	start := make(chan struct{})

	for i := 0; i < goroutines; i++ {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			<-start
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			res, err := store.Book(ctx, booking.BookingRequest{
				SeatID:       "A1",
				CustomerName: fmt.Sprintf("Customer-%d", n),
				IdempKey:     fmt.Sprintf("key-%d", n),
				Version:      0, // skip optimistic lock for this test
			})
			if err != nil {
				failCount.Add(1)
				return
			}
			if res.Success {
				successCount.Add(1)
			} else {
				failCount.Add(1)
			}
		}(i)
	}

	close(start) // unleash all goroutines simultaneously
	wg.Wait()

	t.Logf("Success: %d | Fail: %d | Total: %d", successCount.Load(), failCount.Load(), goroutines)

	if successCount.Load() != 1 {
		t.Errorf("expected exactly 1 successful booking, got %d", successCount.Load())
	}
	if failCount.Load() != goroutines-1 {
		t.Errorf("expected %d failures, got %d", goroutines-1, failCount.Load())
	}
}

// TestIdempotency ensures the same key returns cached result.
func TestIdempotency(t *testing.T) {
	store := booking.NewStore([]string{"B"}, 1)
	defer store.Shutdown()

	req := booking.BookingRequest{
		SeatID:       "B1",
		CustomerName: "Alice",
		IdempKey:     "unique-key-xyz",
	}

	ctx := context.Background()
	r1, err1 := store.Book(ctx, req)
	r2, err2 := store.Book(ctx, req) // same key

	if err1 != nil || err2 != nil {
		t.Fatalf("unexpected errors: %v %v", err1, err2)
	}
	if !r1.Success || !r2.Success {
		t.Fatal("both calls should report success via idempotency cache")
	}
	if r2.CachedAt == "" {
		t.Error("second call should be served from idempotency cache")
	}
}

// TestOptimisticLock ensures stale version is rejected.
func TestOptimisticLock(t *testing.T) {
	store := booking.NewStore([]string{"C"}, 1)
	defer store.Shutdown()

	ctx := context.Background()

	// First book with correct version
	res, err := store.Book(ctx, booking.BookingRequest{
		SeatID:       "C1",
		CustomerName: "Bob",
		IdempKey:     "k1",
		Version:      1,
	})
	if err != nil || !res.Success {
		t.Fatalf("first book failed: %v %v", err, res.Message)
	}

	// Cancel it
	_, _ = store.Cancel(ctx, booking.CancelRequest{SeatID: "C1", Version: 2})

	// Now try to book again with stale version (1 instead of 3)
	res2, err2 := store.Book(ctx, booking.BookingRequest{
		SeatID:       "C1",
		CustomerName: "Charlie",
		IdempKey:     "k2",
		Version:      1, // stale
	})
	if err2 != nil {
		t.Fatalf("unexpected transport error: %v", err2)
	}
	if res2.Success {
		t.Error("stale version should have been rejected by optimistic lock")
	}
}
