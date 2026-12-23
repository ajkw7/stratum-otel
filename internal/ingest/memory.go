package ingest

import (
	"errors"
	"log"
	"sync"
	"time"
)

// ErrMemoryFull reports that data was refused because too much is held already. The sender should
// try again later.
var ErrMemoryFull = errors.New("memory limit reached, retry later")

const memoryLogInterval = 10 * time.Second

// MemoryLimiter refuses new telemetry while the amount held in memory is at a limit. A nil
// MemoryLimiter refuses nothing.
type MemoryLimiter struct {
	limit    int64
	buffered func() int64

	mu       sync.Mutex
	inFlight int64
	loggedAt time.Time
}

// NewMemoryLimiter creates a limiter of limit bytes. buffered returns the bytes that accepted
// telemetry takes until it is written to disk; the limiter itself adds the requests in progress.
func NewMemoryLimiter(limit int64, buffered func() int64) *MemoryLimiter {
	return &MemoryLimiter{limit: limit, buffered: buffered}
}

// Reservation is the memory one request takes while it is handled.
type Reservation struct {
	limiter *MemoryLimiter
	bytes   int64
}

// Reserve starts accounting for a request of the given size, or returns ErrMemoryFull. The caller
// must Release the reservation once the request's data has been handed on or dropped.
func (l *MemoryLimiter) Reserve(bytes int64) (*Reservation, error) {
	r := &Reservation{limiter: l}
	return r, r.Resize(bytes)
}

// Resize changes the reservation to bytes, or returns ErrMemoryFull and leaves it as it was. A
// request that is alone is always let through, or one above the limit could never succeed.
func (r *Reservation) Resize(bytes int64) error {
	l := r.limiter
	if l == nil {
		return nil
	}
	buffered := l.buffered()
	l.mu.Lock()
	defer l.mu.Unlock()
	others := buffered + l.inFlight - r.bytes
	if others > 0 && (others >= l.limit || others+bytes > l.limit) {
		if now := time.Now(); now.Sub(l.loggedAt) >= memoryLogInterval {
			l.loggedAt = now
			log.Printf("ingest: refusing data, %d of %d MiB are in use", others>>20, l.limit>>20)
		}
		return ErrMemoryFull
	}
	l.inFlight += bytes - r.bytes
	r.bytes = bytes
	return nil
}

// Release ends the reservation.
func (r *Reservation) Release() {
	if r.limiter == nil {
		return
	}
	r.limiter.mu.Lock()
	defer r.limiter.mu.Unlock()
	r.limiter.inFlight -= r.bytes
	r.bytes = 0
}
