package replication

import (
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/packet"
)

func TestEventCacheBytes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		conn, peer := net.Pipe()
		defer peer.Close()
		b := NewBinlogSyncer(BinlogSyncerConfig{ServerID: 1, EventCacheCount: 4, EventCacheBytes: 1})
		b.c = &client.Conn{Conn: packet.NewConn(conn)}
		defer b.Close()
		s := b.startDumpStream()

		// Even a single heartbeat exceeds the budget. It must make progress alone.
		for i := range 2 {
			_, err := peer.Write(readAheadHeartbeat(byte(i), uint32(i+1)))
			require.NoError(t, err)
		}
		synctest.Wait()
		require.Len(t, s.ch, 1)
		first, err := s.GetEvent(t.Context())
		require.NoError(t, err)
		require.EqualValues(t, 1, first.Header.LogPos)
		synctest.Wait()
		require.Len(t, s.ch, 1)

		_, err = peer.Write(readAheadHeartbeat(2, 3))
		require.NoError(t, err)
		synctest.Wait()
		b.Close()
		events := s.DumpEvents()
		require.Len(t, events, 1)
		require.EqualValues(t, 2, events[0].Header.LogPos)
	})
}

func TestEventCacheBytesMixedSizes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := NewBinlogStreamerWithChanSize(4)
		s.budget = &eventCacheBudget{limit: 10}
		first := &BinlogEvent{Header: &EventHeader{Timestamp: 1}, RawData: make([]byte, 1, 6)}
		second := &BinlogEvent{RawData: make([]byte, 1, 4)}
		third := &BinlogEvent{RawData: make([]byte, 7)}
		require.NoError(t, s.AddEventToStreamer(first))
		require.NoError(t, s.AddEventToStreamer(second))
		done := make(chan error, 1)
		go func() { done <- s.AddEventToStreamer(third) }()
		synctest.Wait()
		require.Len(t, s.ch, 2)

		// Filtering the first event frees six bytes, still one short.
		ev, err := s.GetEventWithStartTime(t.Context(), time.Unix(2, 0))
		require.NoError(t, err)
		require.Nil(t, ev)
		synctest.Wait()
		require.Len(t, s.ch, 1)
		require.Equal(t, []*BinlogEvent{second}, s.DumpEvents())
		require.NoError(t, <-done)
		ev, err = s.GetEvent(t.Context())
		require.NoError(t, err)
		require.Same(t, third, ev)
	})
}

func TestEventCacheBytesInterruptedSend(t *testing.T) {
	// A six-byte event waits on the full channel, a seven-byte event on the byte limit.
	for _, size := range []int{6, 7} {
		synctest.Test(t, func(t *testing.T) {
			s := NewBinlogStreamerWithChanSize(1)
			s.budget = &eventCacheBudget{limit: 10}
			require.NoError(t, s.AddEventToStreamer(&BinlogEvent{RawData: make([]byte, 4)}))
			done := make(chan error, 1)
			go func() { done <- s.AddEventToStreamer(&BinlogEvent{RawData: make([]byte, size)}) }()
			synctest.Wait()
			require.True(t, s.AddErrorToStreamer(ErrSyncClosed))
			require.ErrorIs(t, <-done, ErrSyncClosed)
			require.Len(t, s.DumpEvents(), 1)
			require.NoError(t, s.AddEventToStreamer(&BinlogEvent{RawData: make([]byte, 10)}))
		})
	}
}
