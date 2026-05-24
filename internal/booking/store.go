package booking

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// ─── Errors ────────────────────────────────────────────────────────────────

var (
	ErrSeatNotFound      = errors.New("seat not found")
	ErrSeatAlreadyBooked = errors.New("seat already booked")
	ErrSeatNotBooked     = errors.New("seat is not booked")
	ErrDuplicateRequest  = errors.New("duplicate booking request (idempotency)")
	ErrRateLimited       = errors.New("too many requests, please slow down")
	ErrTimeout           = errors.New("booking request timed out")
	ErrVersionMismatch   = errors.New("data was modified by another request (optimistic lock)")
)

// ─── Domain Models ─────────────────────────────────────────────────────────

type SeatStatus string

const (
	StatusAvailable SeatStatus = "available"
	StatusBooked    SeatStatus = "booked"
	StatusLocked    SeatStatus = "locked" // temporary lock during processing
)

type Seat struct {
	ID          string     `json:"id"`
	Label       string     `json:"label"`
	Row         string     `json:"row"`
	Number      int        `json:"number"`
	Status      SeatStatus `json:"status"`
	BookedBy    string     `json:"booked_by,omitempty"`
	BookedAt    *time.Time `json:"booked_at,omitempty"`
	Version     int64      `json:"version"` // optimistic locking
	IdempKey    string     `json:"idemp_key,omitempty"`
}

type BookingRequest struct {
	SeatID       string `json:"seat_id"`
	CustomerName string `json:"customer_name"`
	IdempKey     string `json:"idemp_key"` // idempotency key
	Version      int64  `json:"version"`   // expected version (optimistic lock)
}

type BookingResult struct {
	Success  bool   `json:"success"`
	Message  string `json:"message"`
	Seat     *Seat  `json:"seat,omitempty"`
	CachedAt string `json:"cached_at,omitempty"` // set if result was from idempotency cache
}

type CancelRequest struct {
	SeatID   string `json:"seat_id"`
	Version  int64  `json:"version"`
}

// ─── Rate Limiter (token bucket per IP) ────────────────────────────────────

type tokenBucket struct {
	mu       sync.Mutex
	tokens   float64
	maxToken float64
	refillPS float64 // tokens per second
	lastSeen time.Time
}

func newTokenBucket(max, ratePerSec float64) *tokenBucket {
	return &tokenBucket{
		tokens:   max,
		maxToken: max,
		refillPS: ratePerSec,
		lastSeen: time.Now(),
	}
}

func (b *tokenBucket) Allow() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	elapsed := now.Sub(b.lastSeen).Seconds()
	b.lastSeen = now
	b.tokens += elapsed * b.refillPS
	if b.tokens > b.maxToken {
		b.tokens = b.maxToken
	}
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// ─── Idempotency Cache ─────────────────────────────────────────────────────

type idempEntry struct {
	result    BookingResult
	createdAt time.Time
}

type IdempCache struct {
	mu      sync.RWMutex
	entries map[string]idempEntry
	ttl     time.Duration
}

func newIdempCache(ttl time.Duration) *IdempCache {
	c := &IdempCache{entries: make(map[string]idempEntry), ttl: ttl}
	go c.cleanup()
	return c
}

func (c *IdempCache) Get(key string) (BookingResult, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	e, ok := c.entries[key]
	if !ok || time.Since(e.createdAt) > c.ttl {
		return BookingResult{}, false
	}
	return e.result, true
}

func (c *IdempCache) Set(key string, r BookingResult) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries[key] = idempEntry{result: r, createdAt: time.Now()}
}

func (c *IdempCache) cleanup() {
	ticker := time.NewTicker(c.ttl)
	for range ticker.C {
		c.mu.Lock()
		for k, v := range c.entries {
			if time.Since(v.createdAt) > c.ttl {
				delete(c.entries, k)
			}
		}
		c.mu.Unlock()
	}
}

// ─── Booking Store ─────────────────────────────────────────────────────────

type bookingOp struct {
	req    BookingRequest
	ctx    context.Context
	result chan BookingResult
}

type cancelOp struct {
	req    CancelRequest
	ctx    context.Context
	result chan BookingResult
}

type Store struct {
	mu          sync.RWMutex              // protects seats map
	seats       map[string]*Seat

	// single-worker channel serializes writes → no race conditions
	bookCh      chan bookingOp
	cancelCh    chan cancelOp

	// idempotency
	idemp       *IdempCache

	// rate limiting per "customer name" (demo: use name as key)
	rlMu        sync.Mutex
	rateLimits  map[string]*tokenBucket

	// metrics (atomic)
	totalBooked atomic.Int64
	totalErrors atomic.Int64

	done        chan struct{}
}

func NewStore(rows []string, seatsPerRow int) *Store {
	s := &Store{
		seats:      make(map[string]*Seat),
		bookCh:     make(chan bookingOp, 256),
		cancelCh:   make(chan cancelOp, 256),
		idemp:      newIdempCache(10 * time.Minute),
		rateLimits: make(map[string]*tokenBucket),
		done:       make(chan struct{}),
	}

	// seed seats
	for _, row := range rows {
		for n := 1; n <= seatsPerRow; n++ {
			id := fmt.Sprintf("%s%d", row, n)
			s.seats[id] = &Seat{
				ID:      id,
				Label:   fmt.Sprintf("Row %s – Seat %d", row, n),
				Row:     row,
				Number:  n,
				Status:  StatusAvailable,
				Version: 1,
			}
		}
	}

	// single serialised writer goroutine
	go s.processLoop()
	return s
}

// processLoop is the ONLY goroutine that mutates seat state.
// All booking/cancel requests go through channels → zero races on seat data.
func (s *Store) processLoop() {
	for {
		select {
		case op := <-s.bookCh:
			op.result <- s.doBook(op.req)
		case op := <-s.cancelCh:
			op.result <- s.doCancel(op.req)
		case <-s.done:
			return
		}
	}
}

// ─── Public API (goroutine-safe) ────────────────────────────────────────────

func (s *Store) Book(ctx context.Context, req BookingRequest) (BookingResult, error) {
	// 1. Rate-limit check
	if !s.allowRate(req.CustomerName) {
		s.totalErrors.Add(1)
		return BookingResult{}, ErrRateLimited
	}

	// 2. Idempotency: return cached result if key seen before
	if req.IdempKey != "" {
		if cached, ok := s.idemp.Get(req.IdempKey); ok {
			cached.CachedAt = "idempotency-cache"
			return cached, nil
		}
	}

	// 3. Send to serialised worker
	op := bookingOp{req: req, ctx: ctx, result: make(chan BookingResult, 1)}
	select {
	case s.bookCh <- op:
	case <-ctx.Done():
		return BookingResult{}, ErrTimeout
	}

	select {
	case res := <-op.result:
		// cache result for idempotency
		if req.IdempKey != "" {
			s.idemp.Set(req.IdempKey, res)
		}
		if !res.Success {
			s.totalErrors.Add(1)
		} else {
			s.totalBooked.Add(1)
		}
		return res, nil
	case <-ctx.Done():
		return BookingResult{}, ErrTimeout
	}
}

func (s *Store) Cancel(ctx context.Context, req CancelRequest) (BookingResult, error) {
	op := cancelOp{req: req, ctx: ctx, result: make(chan BookingResult, 1)}
	select {
	case s.cancelCh <- op:
	case <-ctx.Done():
		return BookingResult{}, ErrTimeout
	}
	select {
	case res := <-op.result:
		return res, nil
	case <-ctx.Done():
		return BookingResult{}, ErrTimeout
	}
}

func (s *Store) ListSeats() []*Seat {
	s.mu.RLock()
	defer s.mu.RUnlock()
	list := make([]*Seat, 0, len(s.seats))
	for _, seat := range s.seats {
		cp := *seat
		list = append(list, &cp)
	}
	return list
}

func (s *Store) Stats() map[string]int64 {
	return map[string]int64{
		"total_booked": s.totalBooked.Load(),
		"total_errors": s.totalErrors.Load(),
	}
}

func (s *Store) Shutdown() { close(s.done) }

// ─── Internal (called only from processLoop) ────────────────────────────────

func (s *Store) doBook(req BookingRequest) BookingResult {
	s.mu.Lock()
	defer s.mu.Unlock()

	seat, ok := s.seats[req.SeatID]
	if !ok {
		return BookingResult{Success: false, Message: ErrSeatNotFound.Error()}
	}

	// Optimistic locking: reject if client sent stale version
	if req.Version != 0 && seat.Version != req.Version {
		return BookingResult{Success: false, Message: ErrVersionMismatch.Error()}
	}

	if seat.Status != StatusAvailable {
		return BookingResult{Success: false, Message: ErrSeatAlreadyBooked.Error()}
	}

	now := time.Now()
	seat.Status = StatusBooked
	seat.BookedBy = req.CustomerName
	seat.BookedAt = &now
	seat.Version++
	seat.IdempKey = req.IdempKey

	cp := *seat
	return BookingResult{Success: true, Message: "Booking successful", Seat: &cp}
}

func (s *Store) doCancel(req CancelRequest) BookingResult {
	s.mu.Lock()
	defer s.mu.Unlock()

	seat, ok := s.seats[req.SeatID]
	if !ok {
		return BookingResult{Success: false, Message: ErrSeatNotFound.Error()}
	}
	if req.Version != 0 && seat.Version != req.Version {
		return BookingResult{Success: false, Message: ErrVersionMismatch.Error()}
	}
	if seat.Status != StatusBooked {
		return BookingResult{Success: false, Message: ErrSeatNotBooked.Error()}
	}

	seat.Status = StatusAvailable
	seat.BookedBy = ""
	seat.BookedAt = nil
	seat.Version++
	seat.IdempKey = ""

	cp := *seat
	return BookingResult{Success: true, Message: "Cancellation successful", Seat: &cp}
}

// ─── Rate-limiter helpers ───────────────────────────────────────────────────

func (s *Store) allowRate(key string) bool {
	s.rlMu.Lock()
	b, ok := s.rateLimits[key]
	if !ok {
		b = newTokenBucket(10, 2) // burst 10, 2 req/s
		s.rateLimits[key] = b
	}
	s.rlMu.Unlock()
	return b.Allow()
}
