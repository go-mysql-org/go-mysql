package replication

import (
	"context"
	"sync"
	"time"

	"github.com/pingcap/errors"
)

var (
	ErrNeedSyncAgain = errors.New("Last sync error or closed, try sync and get event again")
	ErrSyncClosed    = errors.New("Sync was closed")
)

// BinlogStreamer gets the streaming event.
type BinlogStreamer struct {
	ch     chan *BinlogEvent
	ech    chan error
	err    error
	budget *eventCacheBudget
}

// GetEvent gets the binlog event one by one, it will block until Syncer receives any events from MySQL
// or meets a sync error. You can pass a context (like Cancel or Timeout) to break the block.
func (s *BinlogStreamer) GetEvent(ctx context.Context) (*BinlogEvent, error) {
	if s.err != nil {
		return nil, ErrNeedSyncAgain
	}

	select {
	case c := <-s.ch:
		s.release(c)
		return c, nil
	case s.err = <-s.ech:
		return nil, s.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// GetEventWithStartTime gets the binlog event with starttime, if current binlog event timestamp smaller than specify starttime
// return nil event
func (s *BinlogStreamer) GetEventWithStartTime(ctx context.Context, startTime time.Time) (*BinlogEvent, error) {
	ev, err := s.GetEvent(ctx)
	if ev == nil || int64(ev.Header.Timestamp) < startTime.Unix() {
		return nil, err
	}
	return ev, nil
}

// DumpEvents dumps all left events
func (s *BinlogStreamer) DumpEvents() []*BinlogEvent {
	count := len(s.ch)
	events := make([]*BinlogEvent, count)
	for i := range events {
		events[i] = <-s.ch
		s.release(events[i])
	}
	return events
}

func (s *BinlogStreamer) close() {
	s.closeWithError(nil)
}

func (s *BinlogStreamer) closeWithError(err error) {
	if err == nil {
		err = ErrSyncClosed
	}

	select {
	case s.ech <- err:
	default:
	}
}

func NewBinlogStreamer() *BinlogStreamer {
	return NewBinlogStreamerWithChanSize(10240)
}

func NewBinlogStreamerWithChanSize(chanSize int) *BinlogStreamer {
	s := new(BinlogStreamer)

	if chanSize <= 0 {
		chanSize = 10240
	}

	s.ch = make(chan *BinlogEvent, chanSize)
	s.ech = make(chan error, 4)

	return s
}

// AddEventToStreamer adds a binlog event to the streamer. You can use it when you want to add an event to the streamer manually.
// can be used in replication handlers
func (s *BinlogStreamer) AddEventToStreamer(ev *BinlogEvent) error {
	return s.addEvent(ev, nil, s.ech)
}

// The syncer stops on cancellation. Manual producers stop on a stream error.
func (s *BinlogStreamer) addEvent(ev *BinlogEvent, done <-chan struct{}, errs <-chan error) error {
	for wait := s.reserve(ev); wait != nil; wait = s.reserve(ev) {
		select {
		case <-wait:
		case <-done:
			return errors.New("sync is being closed")
		case err := <-errs:
			return err
		}
	}

	select {
	case s.ch <- ev:
		return nil
	case <-done:
		s.release(ev)
		return errors.New("sync is being closed")
	case err := <-errs:
		s.release(ev)
		return err
	}
}

type eventCacheBudget struct {
	mu          sync.Mutex
	used, limit int
	space       chan struct{}
}

func (b *eventCacheBudget) charge(ev *BinlogEvent) int {
	if ev == nil {
		return 0
	}
	var extra int
	switch e := ev.Event.(type) {
	case *TransactionPayloadEvent:
		extra = e.decompressedSize
	case *RowsEvent:
		extra = e.decompressedSize
	case *QueryEvent:
		if e.compressed {
			extra = cap(e.Query)
		}
	}
	size := cap(ev.RawData)
	// Cap the charge before adding the two capacities to avoid int overflow.
	if extra >= b.limit-size {
		return b.limit
	}
	return size + extra
}

// reserve charges the buffers or returns a channel to wait on before retrying.
// An oversized event takes the entire budget so it can still be delivered.
func (s *BinlogStreamer) reserve(ev *BinlogEvent) <-chan struct{} {
	b := s.budget
	if b == nil {
		return nil
	}
	charge := b.charge(ev)
	b.mu.Lock()
	defer b.mu.Unlock()
	if charge <= b.limit-b.used {
		b.used += charge
		return nil
	}
	if b.space == nil {
		b.space = make(chan struct{})
	}
	return b.space
}

func (s *BinlogStreamer) release(ev *BinlogEvent) {
	b := s.budget
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.used -= b.charge(ev)
	if b.space != nil {
		close(b.space)
		b.space = nil
	}
}

// AddErrorToStreamer adds an error to the streamer.
func (s *BinlogStreamer) AddErrorToStreamer(err error) bool {
	select {
	case s.ech <- err:
		return true
	default:
		return false
	}
}
