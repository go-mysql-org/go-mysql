package replication

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/test_util"
)

// fixtureStream returns the decompressed payload of
// newTestTransactionPayloadEvent: eight events, from BEGIN to XID. Its
// UncompressedSize (and Size) are not the payload's, so tests build events
// with rawPayloadEvent and len(fixtureStream(t)).
func fixtureStream(t *testing.T) []byte {
	t.Helper()
	src := newTestTransactionPayloadEvent()
	d, err := zstd.NewReader(nil)
	require.NoError(t, err)
	defer d.Close()
	stream, err := d.DecodeAll(src.Payload, nil)
	require.NoError(t, err)
	require.Len(t, stream, 2442)
	return stream
}

// paddedStream returns fixtureStream with four IGNORABLE_EVENTs of 1 MiB
// before the XID, so that a stream frame of it gets the window the encoder is
// given.
func paddedStream(t *testing.T) []byte {
	t.Helper()
	stream := fixtureStream(t)
	ends := eventEnds(stream)
	xidStart := ends[len(ends)-2]
	padding := make([]byte, EventHeaderSize+1<<20)
	for i := range padding {
		padding[i] = byte(i % 251)
	}
	clear(padding[:EventHeaderSize])
	padding[4] = byte(IGNORABLE_EVENT)
	binary.LittleEndian.PutUint32(padding[9:], uint32(len(padding)))
	padded := append([]byte{}, stream[:xidStart]...)
	for range 4 {
		padded = append(padded, padding...)
	}
	return append(padded, stream[xidStart:]...)
}

// eventEnds returns the offset at which each event in stream ends.
func eventEnds(stream []byte) []int {
	var ends []int
	for off := 0; off+EventHeaderSize <= len(stream); {
		off += int(binary.LittleEndian.Uint32(stream[off+9:]))
		ends = append(ends, off)
	}
	return ends
}

// streamFrame compresses data into one zstd frame written as a stream, with
// no content size in the frame header, as MySQL 8.0 writes payloads.
func streamFrame(t *testing.T, data []byte, opts ...zstd.EOption) []byte {
	t.Helper()
	var buf bytes.Buffer
	w, err := zstd.NewWriter(&buf, opts...)
	require.NoError(t, err)
	_, err = w.Write(data)
	require.NoError(t, err)
	// Without a Flush, Close of a small stream writes a single-segment
	// frame with the content size.
	require.NoError(t, w.Flush())
	require.NoError(t, w.Close())
	var h zstd.Header
	require.NoError(t, h.Decode(buf.Bytes()))
	require.False(t, h.SingleSegment)
	require.False(t, h.HasFCS)
	return buf.Bytes()
}

// eventHeader returns a 19-byte event header of the given type and size.
func eventHeader(typ EventType, size uint32) []byte {
	h := make([]byte, EventHeaderSize)
	h[4] = byte(typ)
	binary.LittleEndian.PutUint32(h[9:], size)
	return h
}

// singleSegmentFrame compresses data into a single-segment frame: its window
// is its content size.
func singleSegmentFrame(t *testing.T, data []byte) []byte {
	t.Helper()
	w, err := zstd.NewWriter(nil, zstd.WithSingleSegment(true))
	require.NoError(t, err)
	defer w.Close()
	frame := w.EncodeAll(data, nil)
	var h zstd.Header
	require.NoError(t, h.Decode(frame))
	require.True(t, h.SingleSegment)
	return frame
}

// rawPayloadEvent returns a TRANSACTION_PAYLOAD_EVENT that ends at logPos,
// with a CRC32 trailer, as the fixture's format description says.
func rawPayloadEvent(logPos uint32, compressionType, uncompressedSize uint64, payload []byte) []byte {
	var body []byte
	field := func(typ, v uint64) {
		value := mysql.PutLengthEncodedInt(v)
		body = append(body, mysql.PutLengthEncodedInt(typ)...)
		body = append(body, mysql.PutLengthEncodedInt(uint64(len(value)))...)
		body = append(body, value...)
	}
	field(OTW_PAYLOAD_SIZE_FIELD, uint64(len(payload)))
	field(OTW_PAYLOAD_COMPRESSION_TYPE_FIELD, compressionType)
	field(OTW_PAYLOAD_UNCOMPRESSED_SIZE_FIELD, uncompressedSize)
	body = append(body, OTW_PAYLOAD_HEADER_END_MARK)
	body = append(body, payload...)

	raw := make([]byte, EventHeaderSize, EventHeaderSize+len(body)+BinlogChecksumLength)
	binary.LittleEndian.PutUint32(raw[0:], 1765900000)
	raw[4] = byte(TRANSACTION_PAYLOAD_EVENT)
	binary.LittleEndian.PutUint32(raw[5:], 1)
	binary.LittleEndian.PutUint32(raw[9:], uint32(cap(raw)))
	binary.LittleEndian.PutUint32(raw[13:], logPos)
	raw = append(raw, body...)
	return binary.LittleEndian.AppendUint32(raw, crc32.ChecksumIEEE(raw))
}

// payloadParser returns a parser that has read the fixture's format
// description.
func payloadParser(deferred bool) *BinlogParser {
	p := NewBinlogParser()
	format := newTestTransactionPayloadEvent().format
	p.format = &format
	p.SetDeferTransactionPayloadDecoding(deferred)
	return p
}

func parsePayloadEvent(t *testing.T, p *BinlogParser, raw []byte) *TransactionPayloadEvent {
	t.Helper()
	ev, err := p.Parse(raw)
	require.NoError(t, err)
	return ev.Event.(*TransactionPayloadEvent)
}

// collectEvents returns the events DecodeEvents passes to fn, and its error.
func collectEvents(e *TransactionPayloadEvent) ([]*BinlogEvent, error) {
	var events []*BinlogEvent
	err := e.DecodeEvents(func(ev *BinlogEvent) error {
		events = append(events, ev)
		return nil
	})
	return events, err
}

func TestTransactionPayloadEventDecodeEvents(t *testing.T) {
	stream := fixtureStream(t)
	padded := paddedStream(t)
	for _, tc := range []struct {
		name    string
		stream  []byte
		payload []byte
	}{
		{"MySQL 8.0.27 frame", stream, newTestTransactionPayloadEvent().Payload},
		{"single-segment frame", stream, singleSegmentFrame(t, stream)},
		{"stream frame", stream, streamFrame(t, stream)},
		// Events over 1 MiB, which DecodeEvents reads into a growing buffer.
		{"events of 1 MiB", padded, streamFrame(t, padded)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const logPos = 5000
			raw := rawPayloadEvent(logPos, ZSTD, uint64(len(tc.stream)), tc.payload)

			eager := parsePayloadEvent(t, payloadParser(false), raw)
			require.Len(t, eager.Events, len(eventEnds(tc.stream)))
			// By default, DecodeEvents walks Events.
			got, err := collectEvents(eager)
			require.NoError(t, err)
			require.Len(t, got, len(eager.Events))
			for i := range got {
				require.Same(t, eager.Events[i], got[i])
			}

			deferred := parsePayloadEvent(t, payloadParser(true), raw)
			require.Empty(t, deferred.Events)
			require.Equal(t, eager.Size, deferred.Size)
			require.Equal(t, eager.UncompressedSize, deferred.UncompressedSize)
			require.Equal(t, eager.CompressionType, deferred.CompressionType)
			require.Equal(t, eager.Payload, deferred.Payload)

			// Each call decodes the payload again, into new events.
			first, err := collectEvents(deferred)
			require.NoError(t, err)
			require.Equal(t, eager.Events, first)
			second, err := collectEvents(deferred)
			require.NoError(t, err)
			require.Equal(t, eager.Events, second)
			require.NotSame(t, first[0], second[0])

			last := len(first) - 1
			for _, ev := range first[:last] {
				require.Equal(t, uint32(logPos-len(raw)), ev.Header.LogPos)
			}
			require.Equal(t, uint32(logPos), first[last].Header.LogPos)
		})
	}
}

// TestTransactionPayloadEventDecodeEventsParserOptions checks that a deferred
// event decodes with the parser's options as they were when the parser read
// it, and that the parser's hooks run in DecodeEvents.
func TestTransactionPayloadEventDecodeEventsParserOptions(t *testing.T) {
	stream := fixtureStream(t)
	raw := rawPayloadEvent(5000, ZSTD, uint64(len(stream)), newTestTransactionPayloadEvent().Payload)

	p := payloadParser(true)
	var rowsDecoded int
	p.SetRowsEventDecodeFunc(func(re *RowsEvent, data []byte) error {
		rowsDecoded++
		return re.Decode(data)
	})
	e := parsePayloadEvent(t, p, raw)
	require.Zero(t, rowsDecoded)

	p.SetUseDecimal(true)
	p.SetRowsEventDecodeFunc(nil)
	events, err := collectEvents(e)
	require.NoError(t, err)
	require.Equal(t, 3, rowsDecoded)
	require.False(t, events[2].Event.(*RowsEvent).useDecimal)

	events, err = collectEvents(parsePayloadEvent(t, p, raw))
	require.NoError(t, err)
	require.Equal(t, 3, rowsDecoded)
	require.True(t, events[2].Event.(*RowsEvent).useDecimal)
}

func TestTransactionPayloadEventDecodeEventsErrors(t *testing.T) {
	stream := fixtureStream(t)
	ends := eventEnds(stream)
	require.Len(t, ends, 8)
	require.Equal(t, len(stream), ends[7])
	xidStart := ends[6]
	require.Equal(t, 2415, xidStart)
	size := uint64(len(stream))

	padded := paddedStream(t)
	paddedSize := uint64(len(padded))

	after := func(extra []byte) []byte {
		return append(append([]byte{}, stream...), extra...)
	}

	corrupt := streamFrame(t, stream)
	corrupt[len(corrupt)-1] ^= 0xff // the frame's checksum

	for _, tc := range []struct {
		name             string
		payload          []byte
		uncompressedSize uint64
		compressionType  uint64
		maxWindow        uint64
		wantErr          string
		wantErrIs        error
		// wantEvents is how many events reach fn, -1 for any number
		// but all of them.
		wantEvents int
	}{
		{
			name:    "payload ends inside the last header",
			payload: streamFrame(t, stream[:xidStart+10]), uncompressedSize: uint64(xidStart + 10),
			// The event before a cut header is not passed on either.
			wantErr: "payload ends inside an event header at offset 2415", wantEvents: 6,
		},
		{
			name:    "payload ends inside the last event",
			payload: streamFrame(t, stream[:len(stream)-3]), uncompressedSize: size - 3,
			wantErr: "event at offset 2415 has size 27, payload has 24 bytes left", wantEvents: 7,
		},
		{
			name:    "payload ends inside the last event, uncompressed size includes it",
			payload: streamFrame(t, stream[:len(stream)-3]), uncompressedSize: size,
			wantErr: "payload decompresses to 2439 bytes, less than its uncompressed size of 2442", wantEvents: 7,
		},
		{
			name:    "payload shorter than its uncompressed size",
			payload: streamFrame(t, stream), uncompressedSize: size + 1,
			wantErr: "payload decompresses to 2442 bytes, less than its uncompressed size of 2443", wantEvents: 7,
		},
		{
			name:    "payload a byte longer than its uncompressed size",
			payload: streamFrame(t, stream), uncompressedSize: size - 1,
			wantErr: "event at offset 2415 has size 27, payload has 26 bytes left", wantEvents: 7,
		},
		{
			name:    "payload an event longer than its uncompressed size",
			payload: streamFrame(t, stream), uncompressedSize: uint64(xidStart),
			wantErr: "payload decompresses to more than its uncompressed size of 2415 bytes", wantEvents: 6,
		},
		{
			name:    "event size below the header size",
			payload: streamFrame(t, append(stream[:xidStart:xidStart], make([]byte, EventHeaderSize)...)), uncompressedSize: uint64(xidStart + EventHeaderSize),
			wantErr: "event at offset 2415 has size 0, payload has 19 bytes left", wantEvents: 7,
		},
		{
			name:    "uncompressed size far above the payload",
			payload: streamFrame(t, stream), uncompressedSize: 1 << 62,
			wantErr: "less than its uncompressed size", wantEvents: 7,
		},
		{
			name:    "event after the XID",
			payload: streamFrame(t, after(eventHeader(IGNORABLE_EVENT, EventHeaderSize))), uncompressedSize: size + EventHeaderSize,
			wantErr: "payload goes on after the XID event, at offset 2442", wantEvents: 7,
		},
		{
			name:    "invalid event header after the XID",
			payload: streamFrame(t, after(eventHeader(IGNORABLE_EVENT, 0))), uncompressedSize: size + EventHeaderSize,
			wantErr: "payload goes on after the XID event, at offset 2442", wantEvents: 7,
		},
		{
			name:    "XID event without a body",
			payload: streamFrame(t, eventHeader(XID_EVENT, EventHeaderSize)), uncompressedSize: EventHeaderSize,
			wantErr: "TransactionPayloadEvent: XIDEvent at offset 0: panic: runtime error: index out of range",
		},
		{
			name:    "event decoder panics after other events",
			payload: streamFrame(t, append(append([]byte{}, stream[:xidStart]...), eventHeader(XID_EVENT, EventHeaderSize)...)), uncompressedSize: uint64(xidStart + EventHeaderSize),
			wantErr: "TransactionPayloadEvent: XIDEvent at offset 2415: panic: runtime error: index out of range", wantEvents: 7,
		},
		{
			name:    "data after the frame",
			payload: append(streamFrame(t, stream), "not zstd"...), uncompressedSize: size,
			wantErrIs: zstd.ErrMagicMismatch, wantEvents: 7,
		},
		{
			name:    "frame checksum mismatch",
			payload: corrupt, uncompressedSize: size,
			wantErrIs: zstd.ErrCRCMismatch, wantEvents: -1,
		},
		{
			name:    "single-segment frame above the window limit",
			payload: singleSegmentFrame(t, stream), uncompressedSize: size, maxWindow: size - 1,
			wantErrIs: zstd.ErrDecoderSizeExceeded,
		},
		{
			name:    "single-segment frame at the window limit",
			payload: singleSegmentFrame(t, stream), uncompressedSize: size, maxWindow: size,
			wantEvents: 8,
		},
		{
			name:    "window above the limit",
			payload: streamFrame(t, padded, zstd.WithWindowSize(1<<20)), uncompressedSize: paddedSize, maxWindow: 1<<20 - 1,
			wantErrIs: zstd.ErrWindowSizeExceeded,
		},
		{
			name:    "window at the limit",
			payload: streamFrame(t, padded, zstd.WithWindowSize(1<<20)), uncompressedSize: paddedSize, maxWindow: 1 << 20,
			wantEvents: 12,
		},
		{
			name:    "invalid window limit",
			payload: streamFrame(t, stream), uncompressedSize: size, maxWindow: 512,
			wantErr: "TransactionPayloadEvent: create zstd decoder",
		},
		{
			name:    "compression type NONE",
			payload: stream, uncompressedSize: size, compressionType: NONE,
			wantErr: "TransactionPayloadEvent has compression type 255 (NONE)",
		},
		{
			name:    "not a zstd frame",
			payload: []byte("not a zstd frame"), uncompressedSize: size,
			wantErrIs: zstd.ErrMagicMismatch,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := payloadParser(true)
			p.SetPayloadDecoderMaxWindowSize(tc.maxWindow)
			// Decode reads only the header fields, so it never fails here.
			e := parsePayloadEvent(t, p, rawPayloadEvent(5000, tc.compressionType, tc.uncompressedSize, tc.payload))

			events, err := collectEvents(e)
			if tc.wantErr == "" && tc.wantErrIs == nil {
				require.NoError(t, err)
				require.Len(t, events, tc.wantEvents)
				return
			}
			require.Error(t, err)
			if tc.wantErr != "" {
				require.ErrorContains(t, err, tc.wantErr)
			}
			if tc.wantErrIs != nil {
				require.ErrorIs(t, err, tc.wantErrIs)
			}
			if tc.wantEvents >= 0 {
				require.Len(t, events, tc.wantEvents)
			}
			// Only an error from fn puts the decoder back in the pool.
			require.Nil(t, p.deferredDecoders.Get())
			// The XID that ends the transaction never comes with an error.
			for _, ev := range events {
				require.NotEqual(t, XID_EVENT, ev.Header.EventType)
			}
		})
	}
}

func TestTransactionPayloadEventDecodeEventsCallbackError(t *testing.T) {
	stream := fixtureStream(t)
	raw := rawPayloadEvent(5000, ZSTD, uint64(len(stream)), newTestTransactionPayloadEvent().Payload)
	errStop := errors.New("stop")
	for _, deferred := range []bool{false, true} {
		for _, stopAt := range []int{3, 8} {
			t.Run(fmt.Sprintf("deferred=%v stop at %d", deferred, stopAt), func(t *testing.T) {
				e := parsePayloadEvent(t, payloadParser(deferred), raw)
				var calls int
				err := e.DecodeEvents(func(*BinlogEvent) error {
					calls++
					if calls == stopAt {
						return errStop
					}
					return nil
				})
				require.Same(t, errStop, err) // returned as is
				require.Equal(t, stopAt, calls)
			})
		}
	}
}

// handleEventFunc is an EventHandler.
type handleEventFunc func(*BinlogEvent) error

func (f handleEventFunc) HandleEvent(e *BinlogEvent) error { return f(e) }

// TestTransactionPayloadEventDecodeEventsGTIDSet checks that XID and Query
// events from a deferred payload get the GTID set the syncer had when it read
// the payload, as they get it without deferred decoding.
func TestTransactionPayloadEventDecodeEventsGTIDSet(t *testing.T) {
	stream := fixtureStream(t)
	raw := rawPayloadEvent(5000, ZSTD, uint64(len(stream)), newTestTransactionPayloadEvent().Payload)
	gset, err := mysql.ParseMysqlGTIDSet("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-23")
	require.NoError(t, err)

	handle := func(cfg BinlogSyncerConfig) *TransactionPayloadEvent {
		var tpe *TransactionPayloadEvent
		cfg.ServerID = 1
		cfg.SynchronousEventHandler = handleEventFunc(func(e *BinlogEvent) error {
			tpe = e.Event.(*TransactionPayloadEvent)
			return nil
		})
		b := NewBinlogSyncer(cfg)
		format := newTestTransactionPayloadEvent().format
		b.parser.format = &format
		b.currGset = gset.Clone()

		ev, err := b.parser.Parse(raw)
		require.NoError(t, err)
		require.NoError(t, b.handleEventAndACK(nil, ev, false))
		// The syncer reads on before the caller decodes the payload.
		require.NoError(t, b.currGset.Update("3e11fa47-71ca-11e1-9e33-c80aa9429562:24"))
		return tpe
	}

	eager, err := collectEvents(handle(BinlogSyncerConfig{}))
	require.NoError(t, err)
	tpe := handle(BinlogSyncerConfig{DeferTransactionPayloadDecoding: true})
	deferred, err := collectEvents(tpe)
	require.NoError(t, err)
	require.Equal(t, eager, deferred)

	query := deferred[0].Event.(*QueryEvent)
	xid := deferred[7].Event.(*XIDEvent)
	require.True(t, gset.Equal(query.GSet), query.GSet.String())
	require.True(t, gset.Equal(xid.GSet), xid.GSet.String())
	require.NotSame(t, query.GSet, xid.GSet)

	// Each event gets its own copy.
	again, err := collectEvents(tpe)
	require.NoError(t, err)
	require.NotSame(t, xid.GSet, again[7].Event.(*XIDEvent).GSet)

	discarded, err := collectEvents(handle(BinlogSyncerConfig{DeferTransactionPayloadDecoding: true, DiscardGTIDSet: true}))
	require.NoError(t, err)
	require.Nil(t, discarded[0].Event.(*QueryEvent).GSet)
	require.Nil(t, discarded[7].Event.(*XIDEvent).GSet)
}

// TestTransactionPayloadEventDecodeEventsConcurrent runs DecodeEvents on one
// event from several goroutines while the parser goes on parsing and its
// options change; run it with -race.
func TestTransactionPayloadEventDecodeEventsConcurrent(t *testing.T) {
	stream := fixtureStream(t)
	raw := rawPayloadEvent(5000, ZSTD, uint64(len(stream)), newTestTransactionPayloadEvent().Payload)
	eager := parsePayloadEvent(t, payloadParser(false), raw)
	p := payloadParser(true)
	e := parsePayloadEvent(t, p, raw)

	results := make([][]*BinlogEvent, 4)
	errs := make([]error, len(results))
	var wg sync.WaitGroup
	for i := range results {
		wg.Go(func() { results[i], errs[i] = collectEvents(e) })
	}
	for i := range 20 {
		p.SetUseDecimal(i%2 == 0)
		p.SetPayloadDecoderMaxWindowSize(uint64(4+4*(i%2)) << 20)
		_, err := collectEvents(parsePayloadEvent(t, p, raw))
		require.NoError(t, err)
		p.Close()
	}
	wg.Wait()
	for i := range results {
		require.NoError(t, errs[i])
		require.Equal(t, eager.Events, results[i])
	}
}

// TestTransactionPayloadEventDecodeEventsWindowLimitChange checks that a
// decoder kept for reuse is not used with another window limit.
func TestTransactionPayloadEventDecodeEventsWindowLimitChange(t *testing.T) {
	padded := paddedStream(t)
	raw := rawPayloadEvent(5000, ZSTD, uint64(len(padded)), streamFrame(t, padded, zstd.WithWindowSize(1<<20)))

	p := payloadParser(true)
	unlimited := parsePayloadEvent(t, p, raw)
	for range 3 {
		_, err := collectEvents(unlimited)
		require.NoError(t, err)
	}

	p.SetPayloadDecoderMaxWindowSize(1<<20 - 1)
	limited := parsePayloadEvent(t, p, raw)
	for range 3 {
		_, err := collectEvents(limited)
		require.ErrorIs(t, err, zstd.ErrWindowSizeExceeded)
		// The event decoded before the change keeps its limit.
		_, err = collectEvents(unlimited)
		require.NoError(t, err)
	}
}

// TestTransactionPayloadEventDecodeEventsReusesDecoders checks that calls do
// not each allocate a decoder with a window, also when fn returns an error:
// the fixture's frame asks for 2 MiB, and a new decoder allocates about
// 2.5 MB. Under -race, sync.Pool drops a quarter of what it is given, which
// still averages well below that.
func TestTransactionPayloadEventDecodeEventsReusesDecoders(t *testing.T) {
	stream := fixtureStream(t)
	raw := rawPayloadEvent(5000, ZSTD, uint64(len(stream)), newTestTransactionPayloadEvent().Payload)
	errStop := errors.New("stop")
	for _, stop := range []bool{false, true} {
		t.Run(fmt.Sprintf("error from fn=%v", stop), func(t *testing.T) {
			p := payloadParser(true)
			decode := func() {
				var calls int
				err := parsePayloadEvent(t, p, raw).DecodeEvents(func(*BinlogEvent) error {
					if calls++; stop && calls == 3 {
						return errStop
					}
					return nil
				})
				if stop {
					require.Same(t, errStop, err)
				} else {
					require.NoError(t, err)
				}
			}
			decode()

			const calls = 100
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			before := ms.TotalAlloc
			for range calls {
				decode()
			}
			runtime.ReadMemStats(&ms)
			perCall := (ms.TotalAlloc - before) / calls
			t.Logf("%d bytes allocated per call", perCall)
			require.Less(t, perCall, uint64(3<<19))
		})
	}
}

// TestTransactionPayloadEventDecodeEventsAfterCallbackError checks that a
// decoder that fn stopped inside a multi-block frame, and that went back to
// the pool, decodes the next call correctly.
func TestTransactionPayloadEventDecodeEventsAfterCallbackError(t *testing.T) {
	padded := paddedStream(t)
	raw := rawPayloadEvent(5000, ZSTD, uint64(len(padded)), streamFrame(t, padded))
	eager := parsePayloadEvent(t, payloadParser(false), raw)
	e := parsePayloadEvent(t, payloadParser(true), raw)
	errStop := errors.New("stop")
	for stopAt := 1; stopAt <= len(eager.Events); stopAt++ {
		var calls int
		err := e.DecodeEvents(func(*BinlogEvent) error {
			if calls++; calls == stopAt {
				return errStop
			}
			return nil
		})
		require.Same(t, errStop, err)

		events, err := collectEvents(e)
		require.NoError(t, err)
		require.Equal(t, eager.Events, events, "after a stop at event %d", stopAt)
	}
}

// TestTransactionPayloadEventDecodeEventsAfterClose checks that Close drops
// the parser's pool of deferred decoders, that an event decoded before Close
// still decodes, and that the next Decode creates a new pool.
func TestTransactionPayloadEventDecodeEventsAfterClose(t *testing.T) {
	stream := fixtureStream(t)
	raw := rawPayloadEvent(5000, ZSTD, uint64(len(stream)), newTestTransactionPayloadEvent().Payload)
	p := payloadParser(true)
	before := parsePayloadEvent(t, p, raw)
	_, err := collectEvents(before)
	require.NoError(t, err)
	require.NotNil(t, p.deferredDecoders)

	p.Close()
	require.Nil(t, p.deferredDecoders)
	_, err = collectEvents(before)
	require.NoError(t, err)

	after := parsePayloadEvent(t, p, raw)
	require.NotNil(t, p.deferredDecoders)
	_, err = collectEvents(after)
	require.NoError(t, err)
}

func TestTransactionPayloadEventDecodeEventsNoPosition(t *testing.T) {
	stream := fixtureStream(t)
	// An outer LogPos below the event's size, such as 0 in an artificial
	// event: inner events keep LogPos 0, as with eager decoding.
	raw := rawPayloadEvent(0, ZSTD, uint64(len(stream)), newTestTransactionPayloadEvent().Payload)
	eager := parsePayloadEvent(t, payloadParser(false), raw)
	events, err := collectEvents(parsePayloadEvent(t, payloadParser(true), raw))
	require.NoError(t, err)
	require.Equal(t, eager.Events, events)
	for _, ev := range events {
		require.Zero(t, ev.Header.LogPos)
	}
}

func TestTransactionPayloadEventDecodeEventsEmpty(t *testing.T) {
	w, err := zstd.NewWriter(nil)
	require.NoError(t, err)
	frame := w.EncodeAll(nil, nil)
	require.NoError(t, w.Close())

	e := parsePayloadEvent(t, payloadParser(true), rawPayloadEvent(5000, ZSTD, 0, frame))
	events, err := collectEvents(e)
	require.NoError(t, err)
	require.Empty(t, events)
}

// TestTransactionPayloadEventDecodeEventsNoGoroutine checks that the decoder
// runs on the caller's goroutine: an asynchronous zstd decoder would still be
// working on the later blocks of this payload when fn gets the first event.
func TestTransactionPayloadEventDecodeEventsNoGoroutine(t *testing.T) {
	padded := paddedStream(t)
	raw := rawPayloadEvent(5000, ZSTD, uint64(len(padded)), streamFrame(t, padded))
	e := parsePayloadEvent(t, payloadParser(true), raw)

	var calls int
	err := e.DecodeEvents(func(*BinlogEvent) error {
		if calls++; calls == 1 {
			buf := make([]byte, 1<<20)
			n := runtime.Stack(buf, true)
			require.NotContains(t, string(buf[:n]), "startStreamDecoder")
		}
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, 12, calls)
}

// TestTransactionPayloadEventDecodeEventsAllocation checks that an event size
// in a malformed payload does not decide the allocation: the payload holds
// only the header of an event that claims 4 GiB. The frame's window is small,
// so that the decoder's own buffers stay small.
func TestTransactionPayloadEventDecodeEventsAllocation(t *testing.T) {
	frame := streamFrame(t, eventHeader(IGNORABLE_EVENT, math.MaxUint32), zstd.WithWindowSize(1<<16))
	raw := rawPayloadEvent(5000, ZSTD, 1<<40, frame)
	e := parsePayloadEvent(t, payloadParser(true), raw)

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	before := ms.TotalAlloc
	_, err := collectEvents(e)
	runtime.ReadMemStats(&ms)
	if math.MaxInt == math.MaxInt32 {
		require.ErrorContains(t, err, "event at offset 0 has size 4294967295")
	} else {
		require.ErrorContains(t, err, "payload decompresses to 19 bytes, less than its uncompressed size")
	}
	require.Less(t, ms.TotalAlloc-before, uint64(4<<20))
}

// TestInnerEventBufferSize checks the growth of the buffer for an inner event,
// also where 8*n overflows int: 1<<32 on 32-bit platforms, which the buffer
// reaches after 512 MiB, and math.MaxInt on all.
func TestInnerEventBufferSize(t *testing.T) {
	for _, tc := range []struct{ n, size, want int }{
		{1 << 20, 100 << 20, 8 << 20},
		{1 << 20, 8<<20 + 1, 8 << 20},
		{1 << 20, 8 << 20, 8 << 20},
		{1 << 20, 8<<20 - 1, 8<<20 - 1},
		{8 << 20, 10 << 20, 10 << 20},
		{512 << 20, math.MaxInt32, math.MaxInt32},
		{math.MaxInt/8 + 1, math.MaxInt, math.MaxInt},
	} {
		require.Equal(t, tc.want, innerEventBufferSize(tc.n, tc.size), "n %d, size %d", tc.n, tc.size)
	}
}

// TestTransactionPayloadEventDecodeTwice checks that Decode on an event that
// was decoded before starts over, in the parser's current mode.
func TestTransactionPayloadEventDecodeTwice(t *testing.T) {
	stream := fixtureStream(t)
	raw := rawPayloadEvent(5000, ZSTD, uint64(len(stream)), newTestTransactionPayloadEvent().Payload)
	body := raw[EventHeaderSize : len(raw)-BinlogChecksumLength]

	p := payloadParser(true)
	e := parsePayloadEvent(t, p, raw)
	gset, err := mysql.ParseMysqlGTIDSet("3e11fa47-71ca-11e1-9e33-c80aa9429562:1-23")
	require.NoError(t, err)
	e.gset = gset

	p.SetDeferTransactionPayloadDecoding(false)
	require.NoError(t, e.Decode(body))
	require.Len(t, e.Events, 8)
	require.Nil(t, e.gset)
	events, err := collectEvents(e)
	require.NoError(t, err)
	for i := range events {
		require.Same(t, e.Events[i], events[i])
	}
	// Decode alone does not stamp positions; parseEvent does.
	require.Zero(t, events[7].Header.LogPos)

	p.SetDeferTransactionPayloadDecoding(true)
	require.NoError(t, e.Decode(body))
	require.Empty(t, e.Events)
	events, err = collectEvents(e)
	require.NoError(t, err)
	require.Len(t, events, 8)
	require.Zero(t, events[7].Header.LogPos)
}

// TestTransactionPayloadEventDecodeEventsMemory decodes a 64 MiB transaction
// that compresses to a few KiB, and checks that DecodeEvents holds only a few
// MiB at a time.
func TestTransactionPayloadEventDecodeEventsMemory(t *testing.T) {
	if testing.Short() {
		t.Skip("decompresses 64 MiB")
	}
	const events, bodySize = 64, 1 << 20
	event := bytes.Repeat([]byte{'a'}, EventHeaderSize+bodySize)
	event[4] = byte(IGNORABLE_EVENT)
	binary.LittleEndian.PutUint32(event[9:], uint32(len(event)))
	xid := make([]byte, EventHeaderSize+8)
	xid[4] = byte(XID_EVENT)
	binary.LittleEndian.PutUint32(xid[9:], uint32(len(xid)))
	stream := append(bytes.Repeat(event, events), xid...)
	// The 2 MiB window that MySQL uses at its default compression level.
	raw := rawPayloadEvent(1<<30, ZSTD, uint64(len(stream)), streamFrame(t, stream, zstd.WithWindowSize(2<<20)))
	t.Logf("%d bytes of events in a payload event of %d bytes", len(stream), len(raw))

	e := parsePayloadEvent(t, payloadParser(true), raw)
	var ms runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&ms)
	base := ms.HeapAlloc
	var calls int
	var peak uint64
	err := e.DecodeEvents(func(ev *BinlogEvent) error {
		calls++
		if calls%8 == 0 {
			runtime.GC()
			runtime.ReadMemStats(&ms)
			if ms.HeapAlloc > base {
				peak = max(peak, ms.HeapAlloc-base)
			}
		}
		// A caller holds the event it handles.
		runtime.KeepAlive(ev)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, events+1, calls)
	t.Logf("live heap grew by at most %d bytes", peak)
	require.Less(t, peak, uint64(16<<20))
}

func TestTransactionPayloadEventDumpDeferred(t *testing.T) {
	stream := fixtureStream(t)
	raw := rawPayloadEvent(5000, ZSTD, uint64(len(stream)), newTestTransactionPayloadEvent().Payload)

	var eager, deferred bytes.Buffer
	parsePayloadEvent(t, payloadParser(false), raw).Dump(&eager)
	parsePayloadEvent(t, payloadParser(true), raw).Dump(&deferred)
	require.Equal(t, eager.String(), deferred.String())
	require.Contains(t, deferred.String(), "XID: ")

	var bad bytes.Buffer
	raw = rawPayloadEvent(5000, ZSTD, uint64(len(stream))+1, newTestTransactionPayloadEvent().Payload)
	parsePayloadEvent(t, payloadParser(true), raw).Dump(&bad)
	require.Contains(t, bad.String(), "Error decoding payload: TransactionPayloadEvent: decompress payload: payload decompresses to 2442 bytes")
	require.True(t, strings.HasSuffix(bad.String(), "=== End of events decoded from compressed payload ===\n\n"))
}

func TestBinlogSyncerConfigDeferTransactionPayloadDecoding(t *testing.T) {
	b := NewBinlogSyncer(BinlogSyncerConfig{
		ServerID:                        1,
		DeferTransactionPayloadDecoding: true,
		PayloadDecoderMaxWindowSize:     1 << 20,
	})
	require.True(t, b.parser.deferTransactionPayloadDecoding)
	require.Equal(t, uint64(1<<20), b.parser.payloadDecoderMaxWindowSize)
}

// TestTransactionPayloadDeferredDecodingServer reads transactions that a real
// server compressed (binlog_transaction_compression) through a BinlogSyncer,
// with and without deferred decoding. Skips unless a MySQL 8.0.20+ server with
// a row-based binlog is reachable.
func TestTransactionPayloadDeferredDecodingServer(t *testing.T) {
	host, port := *test_util.MysqlHost, *test_util.MysqlPort
	password := os.Getenv("MYSQL_PASSWORD")

	c, err := client.Connect(fmt.Sprintf("%s:%s", host, port), "root", password, "")
	if err != nil {
		t.Skip(err.Error())
	}
	defer c.Close()

	res, err := c.Execute("SELECT VERSION(), @@log_bin, @@binlog_format")
	require.NoError(t, err)
	version, err := res.GetString(0, 0)
	require.NoError(t, err)
	if strings.Contains(version, "MariaDB") {
		t.Skip("requires MySQL binlog transaction compression")
	}
	if eq, err := c.CompareServerVersion("8.0.20"); err != nil || eq < 0 {
		t.Skipf("binlog transaction compression needs MySQL 8.0.20, got %s", version)
	}
	logBin, err := res.GetInt(0, 1)
	require.NoError(t, err)
	format, err := res.GetString(0, 2)
	require.NoError(t, err)
	if logBin != 1 || format != "ROW" {
		t.Skipf("need a row-based binlog, got log_bin=%d binlog_format=%s", logBin, format)
	}

	for _, q := range []string{
		"CREATE DATABASE IF NOT EXISTS test",
		"USE test",
		"DROP TABLE IF EXISTS test_payload_deferred",
		"CREATE TABLE test_payload_deferred (id INT PRIMARY KEY, b LONGBLOB) ENGINE=InnoDB",
		"SET SESSION binlog_transaction_compression = ON",
	} {
		_, err = c.Execute(q)
		require.NoError(t, err, q)
	}

	pos, err := binlogPosition(c)
	require.NoError(t, err)

	// A small transaction, then 4 MiB of row data that compresses to a few
	// hundred bytes.
	for _, q := range []string{
		"INSERT INTO test_payload_deferred VALUES (1, 'small')",
		"INSERT INTO test_payload_deferred VALUES (2, REPEAT('a', 4 << 20))",
	} {
		_, err = c.Execute(q)
		require.NoError(t, err, q)
	}

	portNum, err := strconv.ParseUint(port, 10, 16)
	require.NoError(t, err)

	// readPayloads returns the next two TransactionPayloadEvents from pos.
	readPayloads := func(deferred bool) []*TransactionPayloadEvent {
		syncer := NewBinlogSyncer(BinlogSyncerConfig{
			ServerID:                        1002,
			Flavor:                          mysql.MySQLFlavor,
			Host:                            host,
			Port:                            uint16(portNum),
			User:                            "root",
			Password:                        password,
			DeferTransactionPayloadDecoding: deferred,
		})
		defer syncer.Close()

		streamer, err := syncer.StartSync(pos)
		require.NoError(t, err)

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		var payloads []*TransactionPayloadEvent
		for len(payloads) < 2 {
			ev, err := streamer.GetEvent(ctx)
			require.NoError(t, err)
			if tpe, ok := ev.Event.(*TransactionPayloadEvent); ok {
				payloads = append(payloads, tpe)
			}
		}
		return payloads
	}

	eager := readPayloads(false)
	deferred := readPayloads(true)
	t.Logf("%s: payloads of %d and %d bytes, %d and %d uncompressed",
		version, eager[0].Size, eager[1].Size, eager[0].UncompressedSize, eager[1].UncompressedSize)
	require.Greater(t, eager[1].UncompressedSize, uint64(4<<20))
	require.Less(t, eager[1].Size, uint64(1<<20))

	for i := range eager {
		// DecodeEvents checks the decompressed size against the header's,
		// so the server must write the exact size.
		var n uint64
		for _, inner := range eager[i].Events {
			n += uint64(inner.Header.EventSize)
		}
		require.Equal(t, eager[i].UncompressedSize, n)

		require.Empty(t, deferred[i].Events)
		events, err := collectEvents(deferred[i])
		require.NoError(t, err)
		require.Equal(t, eager[i].Events, events)
	}
}

// BenchmarkTransactionPayloadEventDecodeEvents parses the fixture's small
// transaction and passes its events to a callback, eagerly and deferred.
func BenchmarkTransactionPayloadEventDecodeEvents(b *testing.B) {
	src := newTestTransactionPayloadEvent()
	d, err := zstd.NewReader(nil)
	require.NoError(b, err)
	stream, err := d.DecodeAll(src.Payload, nil)
	require.NoError(b, err)
	d.Close()
	raw := rawPayloadEvent(5000, ZSTD, uint64(len(stream)), src.Payload)

	for _, deferred := range []bool{false, true} {
		b.Run(fmt.Sprintf("deferred=%v", deferred), func(b *testing.B) {
			p := payloadParser(deferred)
			b.ReportAllocs()
			for b.Loop() {
				ev, err := p.Parse(raw)
				if err != nil {
					b.Fatal(err)
				}
				err = ev.Event.(*TransactionPayloadEvent).DecodeEvents(func(*BinlogEvent) error { return nil })
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
