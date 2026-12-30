package replication

import (
	"bytes"
	"compress/zlib"
	"net"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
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

func TestEventCacheBytesCompressed(t *testing.T) {
	check := func(t *testing.T, ev *BinlogEvent, extra int) {
		t.Helper()
		s := NewBinlogStreamerWithChanSize(1)
		s.budget = &eventCacheBudget{limit: 1 << 20}
		require.NoError(t, s.AddEventToStreamer(ev))
		require.Equal(t, cap(ev.RawData)+extra, s.budget.used)
		_, err := s.GetEvent(t.Context())
		require.NoError(t, err)
		require.Zero(t, s.budget.used)
	}

	t.Run("MySQL transaction", func(t *testing.T) {
		raw := rawPayloadEvent(5000, ZSTD, uint64(len(fixtureStream(t))), newTestTransactionPayloadEvent().Payload)
		p := payloadParser(false)
		defer p.Close()
		ev, err := p.Parse(raw)
		require.NoError(t, err)
		// All eight events share the buffer starting at the first event.
		inner := ev.Event.(*TransactionPayloadEvent).Events
		require.Len(t, inner, 8)
		check(t, ev, cap(inner[0].RawData))
		// The compressed event fits, but the decompressed payload does not.
		b := eventCacheBudget{limit: cap(raw) + 1}
		require.Equal(t, b.limit, b.charge(ev))

		p.SetDeferTransactionPayloadDecoding(true)
		ev, err = p.Parse(raw)
		require.NoError(t, err)
		check(t, ev, 0)
	})

	// MariaDB's zlib header with one byte for the uncompressed length.
	compress := func(t *testing.T, data []byte) []byte {
		t.Helper()
		buf := bytes.NewBuffer([]byte{0x81, byte(len(data))})
		w := zlib.NewWriter(buf)
		_, err := w.Write(data)
		require.NoError(t, err)
		require.NoError(t, w.Close())
		return buf.Bytes()
	}
	t.Run("MariaDB rows", func(t *testing.T) {
		rows := &RowsEvent{
			compressed:    true,
			eventType:     MARIADB_WRITE_ROWS_COMPRESSED_EVENT_V1,
			Table:         &TableMapEvent{ColumnType: []byte{mysql.MYSQL_TYPE_VARCHAR}, ColumnMeta: []uint16{255}},
			ColumnCount:   1,
			ColumnBitmap1: []byte{1},
		}
		data := []byte{0, 3, 'a', 'b', 'c'}
		raw := compress(t, data)
		require.NoError(t, rows.DecodeData(0, raw))
		check(t, &BinlogEvent{RawData: raw, Event: rows}, len(data))
	})
	t.Run("MariaDB query", func(t *testing.T) {
		query := []byte("CREATE TABLE t (i INT)")
		raw := append(make([]byte, 14), compress(t, query)...)
		e := &QueryEvent{compressed: true}
		require.NoError(t, e.Decode(raw))
		check(t, &BinlogEvent{RawData: raw, Event: e}, len(query))

		// An ordinary query is a slice of RawData.
		raw = append(make([]byte, 14), query...)
		e = &QueryEvent{}
		require.NoError(t, e.Decode(raw))
		check(t, &BinlogEvent{RawData: raw, Event: e}, 0)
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
