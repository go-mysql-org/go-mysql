package replication

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"

	"github.com/go-mysql-org/go-mysql/mysql"
)

// On The Wire: Field Types
// See also binary_log::codecs::binary::Transaction_payload::fields in MySQL
// https://dev.mysql.com/doc/dev/mysql-server/latest/classbinary__log_1_1codecs_1_1binary_1_1Transaction__payload.html#a9fff7ac12ba064f40e9216565c53d07b
//
//nolint:revive // OTW_PAYLOAD_* names mirror the upstream MySQL binlog protocol
const (
	OTW_PAYLOAD_HEADER_END_MARK = iota
	OTW_PAYLOAD_SIZE_FIELD
	OTW_PAYLOAD_COMPRESSION_TYPE_FIELD
	OTW_PAYLOAD_UNCOMPRESSED_SIZE_FIELD
)

// Compression Types
const (
	ZSTD = 0
	NONE = 255
)

type TransactionPayloadEvent struct {
	format FormatDescriptionEvent
	// parent is the BinlogParser that produced this event. The inner
	// parser used to decode the decompressed payload inherits its
	// user-settable options (UseDecimal, RenderJSONAsMySQLText, ...) so
	// that compressed and uncompressed rows decode identically. The
	// parent also owns the decoder pool used by decodePayload, so it
	// must be set before decoding.
	parent           *BinlogParser
	Size             uint64
	UncompressedSize uint64
	CompressionType  uint64
	Payload          []byte
	// Events holds the events decoded from the payload. It stays empty when
	// the parser defers payload decoding (see DecodeEvents).
	Events []*BinlogEvent

	// deferred is set by Decode when the parser defers payload decoding.
	// options is then a copy of the parser's options, taken in Decode, from
	// which DecodeEvents builds its inner parser and takes its decoders.
	deferred bool
	options  *BinlogParser
	// logPos and eventSize come from the event's header, so that
	// DecodeEvents stamps inner events like stampInnerEventPositions.
	logPos, eventSize uint32
	// gset is the GTID set BinlogSyncer stores on a deferred event for the
	// XID and Query events inside it.
	gset mysql.GTIDSet
}

func (e *TransactionPayloadEvent) compressionType() string {
	switch e.CompressionType {
	case ZSTD:
		return "ZSTD"
	case NONE:
		return "NONE"
	default:
		return "Unknown"
	}
}

func (e *TransactionPayloadEvent) Dump(w io.Writer) {
	fmt.Fprintf(w, "Payload Size: %d\n", e.Size)
	fmt.Fprintf(w, "Payload Uncompressed Size: %d\n", e.UncompressedSize)
	fmt.Fprintf(w, "Payload CompressionType: %s\n", e.compressionType())
	fmt.Fprintf(w, "Payload Body: \n%s", hex.Dump(e.Payload))
	fmt.Fprintln(w, "=== Start of events decoded from compressed payload ===")
	err := e.DecodeEvents(func(event *BinlogEvent) error {
		event.Dump(w)
		return nil
	})
	if err != nil {
		fmt.Fprintf(w, "Error decoding payload: %v\n", err)
	}
	fmt.Fprintln(w, "=== End of events decoded from compressed payload ===")
	fmt.Fprintln(w)
}

// Decode decodes the event's fields and, unless the parser defers payload
// decoding, decompresses the payload and decodes the events in it into
// Events. With deferred decoding, it only takes a copy of the parser's
// options for DecodeEvents.
func (e *TransactionPayloadEvent) Decode(data []byte) error {
	// Drop what an earlier Decode of this event left.
	*e = TransactionPayloadEvent{format: e.format, parent: e.parent}
	err := e.decodeFields(data)
	if err != nil {
		return err
	}
	if e.parent != nil && e.parent.deferTransactionPayloadDecoding {
		if e.parent.deferredDecoders == nil {
			e.parent.deferredDecoders = new(sync.Pool)
		}
		e.deferred = true
		e.options = e.parent.cloneForPayloadDecode()
		return nil
	}
	return e.decodePayload()
}

func (e *TransactionPayloadEvent) decodeFields(data []byte) error {
	// MySQL writes the field type, the field length and the value with
	// net_store_length (Transaction_payload::encode), so each of them is a
	// length-encoded integer, not a fixed-width one.
	for {
		fieldType, n, err := payloadLengthEncodedInt(data)
		if err != nil {
			return err
		}
		data = data[n:]
		if fieldType == OTW_PAYLOAD_HEADER_END_MARK {
			e.Payload = data
			return nil
		}
		fieldLength, n, err := payloadLengthEncodedInt(data)
		if err != nil {
			return err
		}
		data = data[n:]
		if fieldLength > uint64(len(data)) {
			return errors.New("TransactionPayloadEvent: header field runs past the event")
		}
		field := data[:fieldLength]
		data = data[fieldLength:]

		var dst *uint64
		switch fieldType {
		case OTW_PAYLOAD_SIZE_FIELD:
			dst = &e.Size
		case OTW_PAYLOAD_COMPRESSION_TYPE_FIELD:
			dst = &e.CompressionType
		case OTW_PAYLOAD_UNCOMPRESSED_SIZE_FIELD:
			dst = &e.UncompressedSize
		default:
			// Unknown fields are skipped by their length, as MySQL does.
			continue
		}
		if *dst, _, err = payloadLengthEncodedInt(field); err != nil {
			return err
		}
	}
}

// payloadLengthEncodedInt decodes one net_store_length integer and returns
// it with the number of bytes it occupies. Unlike mysql.LengthEncodedInt it
// checks that the bytes are there.
func payloadLengthEncodedInt(b []byte) (uint64, int, error) {
	if len(b) == 0 {
		return 0, 0, errors.New("TransactionPayloadEvent: truncated header")
	}
	need := 1
	switch b[0] {
	case 0xfb, 0xff:
		return 0, 0, fmt.Errorf("TransactionPayloadEvent: invalid length-encoded integer 0x%x", b[0])
	case 0xfc:
		need = 3
	case 0xfd:
		need = 4
	case 0xfe:
		need = 9
	}
	if len(b) < need {
		return 0, 0, errors.New("TransactionPayloadEvent: truncated header")
	}
	v, _, n := mysql.LengthEncodedInt(b)
	return v, n, nil
}

// stampInnerEventPositions fixes LogPos of decoded inner events. MySQL copies
// them from transaction cache before position fixup, so they arrive with
// LogPos=0. Stamp checkpoint-equivalent positions: payload start for
// mid-transaction events (resume there replays whole transaction, matching
// uncompressed semantics), payload end for final event (XID/COMMIT, resume
// there skips transaction)
func (e *TransactionPayloadEvent) stampInnerEventPositions(h *EventHeader) {
	e.logPos, e.eventSize = h.LogPos, h.EventSize
	for i, inner := range e.Events {
		e.stampInnerEventPosition(inner, i == len(e.Events)-1)
	}
}

// stampInnerEventPosition stamps one inner event as described at
// stampInnerEventPositions, with the outer position saved by it.
func (e *TransactionPayloadEvent) stampInnerEventPosition(inner *BinlogEvent, last bool) {
	if e.logPos < e.eventSize {
		return
	}
	if last {
		inner.Header.LogPos = e.logPos
	} else {
		inner.Header.LogPos = e.logPos - e.eventSize
	}
}

// innerFormat returns the format description for the events in the payload:
// the outer one, without checksums.
func (e *TransactionPayloadEvent) innerFormat() *FormatDescriptionEvent {
	return &FormatDescriptionEvent{
		Version:                e.format.Version,
		ServerVersion:          e.format.ServerVersion,
		CreateTimestamp:        e.format.CreateTimestamp,
		EventHeaderLength:      e.format.EventHeaderLength,
		EventTypeHeaderLengths: e.format.EventTypeHeaderLengths,
		ChecksumAlgorithm:      BINLOG_CHECKSUM_ALG_OFF,
	}
}

func (e *TransactionPayloadEvent) checkCompressionType() error {
	if e.CompressionType != ZSTD {
		return fmt.Errorf("TransactionPayloadEvent has compression type %d (%s)",
			e.CompressionType, e.compressionType())
	}
	return nil
}

func (e *TransactionPayloadEvent) decodePayload() error {
	if err := e.checkCompressionType(); err != nil {
		return err
	}

	// The parser caches one zstd decoder across events instead of
	// building a new decoder per event; getPayloadDecoder reports
	// creation errors.
	decoder, err := e.parent.getPayloadDecoder()
	if err != nil {
		return err
	}
	payloadUncompressed, err := decoder.DecodeAll(e.Payload, nil)
	if err != nil {
		// Be conservative: close and drop the decoder instead of
		// returning it to the cache.
		decoder.Close()
		return err
	}
	e.parent.putPayloadDecoder(decoder)

	// The uncompressed data needs to be split up into individual events for Parse()
	// to work on them. We can't use the parent parser directly as we need to disable
	// checksums but we still need the initialization from the FormatDescriptionEvent.
	// We can't modify the parent parser as it is used elsewhere. We do however want
	// to inherit user-settable decode options (UseDecimal, RenderJSONAsMySQLText,
	// IgnoreJSONDecodeError, ...) so that rows inside a compressed payload decode
	// with the same semantics as uncompressed rows.
	var parser *BinlogParser
	if e.parent != nil {
		parser = e.parent.cloneForPayloadDecode()
	} else {
		parser = NewBinlogParser()
	}
	parser.format = e.innerFormat()

	offset := uint32(0)
	for {
		payloadUncompressedLength := uint32(len(payloadUncompressed))
		if offset+13 > payloadUncompressedLength {
			break
		}
		eventLength := binary.LittleEndian.Uint32(payloadUncompressed[offset+9 : offset+13])
		if offset+eventLength > payloadUncompressedLength {
			return fmt.Errorf("Event length of %d with offset %d in uncompressed payload exceeds payload length of %d",
				eventLength, offset, payloadUncompressedLength)
		}
		data := payloadUncompressed[offset : offset+eventLength]

		pe, err := parser.Parse(data)
		if err != nil {
			return err
		}
		e.Events = append(e.Events, pe)

		offset += eventLength
	}

	return nil
}

// DecodeEvents calls fn for each event in the payload, in order. It stops at
// the first error from fn and returns it.
//
// By default, Decode has already decoded the payload into Events, and
// DecodeEvents calls fn for each element of Events, so callers can use it
// whether or not decoding is deferred.
//
// With deferred decoding (BinlogParser.SetDeferTransactionPayloadDecoding,
// BinlogSyncerConfig.DeferTransactionPayloadDecoding), Events is empty, and
// each call decompresses the payload as a stream and parses one event at a
// time. It holds the zstd window that the payload's frame asks for, up to
// BinlogParser.SetPayloadDecoderMaxWindowSize (512 MiB by default), and one
// event, not the whole transaction. fn gets the events that Events would
// hold: decoded with the parser's options as they were when it decoded this
// event, with the same LogPos, and, from a BinlogSyncer, with GSet set on XID
// and Query events. Each call returns new events. Later events are decoded
// with the table maps fn has already got, so fn must not modify the events
// until DecodeEvents returns. Calls may run at the same time, on one event or
// on several, and on any goroutine. The parser's RowsEventDecodeFunc and
// TableMapOptionalMetaDecodeFunc then run on the goroutine that calls
// DecodeEvents, possibly while the parser runs them for later events, so they
// must be safe for concurrent use.
//
// With deferred decoding, an error can come after fn got some of the events,
// and the caller must treat the transaction as incomplete. DecodeEvents
// passes the last event, normally the XID event that ends the transaction,
// only once the payload has decompressed without error to exactly
// UncompressedSize bytes, and nothing may follow an XID event. This is
// stricter than eager decoding, which does not check UncompressedSize and
// ignores up to 12 bytes after the last event. The events take no more than
// UncompressedSize bytes: DecodeEvents fails as soon as the payload
// decompresses to more, and it reads an event into a buffer that grows with
// the data, not with the size in the event's header. The window and the
// decoded events, such as their rows, take memory on top of that.
func (e *TransactionPayloadEvent) DecodeEvents(fn OnEventFunc) error {
	if !e.deferred {
		for _, event := range e.Events {
			if err := fn(event); err != nil {
				return err
			}
		}
		return nil
	}
	return e.decodeEventsDeferred(fn)
}

func (e *TransactionPayloadEvent) decodeEventsDeferred(fn OnEventFunc) error {
	if err := e.checkCompressionType(); err != nil {
		return err
	}

	// The decoder runs on this goroutine (concurrency 1), and it checks the
	// window of a single-segment frame, which is the frame's content size.
	// It reads from a bytes.Reader, not a bytes.Buffer, which zstd would
	// decode whole while it is smaller than WithDecodeBuffersBelow, and a
	// small payload can hold a large transaction.
	decoder, err := e.options.getDeferredDecoder()
	if err != nil {
		return err
	}
	var fnFailed bool
	if err = decoder.Reset(bytes.NewReader(e.Payload)); err == nil {
		err = e.streamEvents(decoder, func(event *BinlogEvent) error {
			fnErr := fn(event)
			fnFailed = fnErr != nil
			return fnErr
		})
	}
	// An error from fn leaves the decoder inside the payload, and the next
	// Reset starts it over, so it goes back to the pool. After any other
	// error, close it, as decodePayload does after a decompression error.
	if err != nil && !fnFailed {
		decoder.Close()
		return err
	}
	e.options.putDeferredDecoder(decoder)
	return err
}

// streamEvents passes the events in the decompressed payload to fn.
func (e *TransactionPayloadEvent) streamEvents(decoder io.Reader, fn OnEventFunc) error {
	parser := e.options.cloneForPayloadDecode()
	parser.format = e.innerFormat()
	r := bufio.NewReader(&payloadSizeReader{r: decoder, size: e.UncompressedSize})

	// An event is passed to fn once the header of another one follows it,
	// and the last one, with the end position, only after a clean end. An
	// XID event ends the transaction, so nothing may follow it.
	var pending *BinlogEvent
	var offset uint64
	for {
		header, err := r.Peek(EventHeaderSize)
		if len(header) == 0 && err == io.EOF {
			break
		} else if err == io.EOF {
			return fmt.Errorf("TransactionPayloadEvent: payload ends inside an event header at offset %d", offset)
		} else if err != nil {
			return fmt.Errorf("TransactionPayloadEvent: decompress payload: %w", err)
		}
		if pending != nil {
			if pending.Header.EventType == XID_EVENT {
				return fmt.Errorf("TransactionPayloadEvent: payload goes on after the XID event, at offset %d", offset)
			}
			e.stampInnerEventPosition(pending, false)
			if err := fn(pending); err != nil {
				return err
			}
			pending = nil
		}

		size := binary.LittleEndian.Uint32(header[9:])
		if size < EventHeaderSize || uint64(size) > e.UncompressedSize-offset || uint64(size) > math.MaxInt {
			return fmt.Errorf("TransactionPayloadEvent: event at offset %d has size %d, payload has %d bytes left",
				offset, size, e.UncompressedSize-offset)
		}
		data, err := readInnerEvent(r, int(size))
		if err != nil {
			return fmt.Errorf("TransactionPayloadEvent: decompress payload: %w", err)
		}
		if pending, err = parseInnerEvent(parser, data, offset); err != nil {
			return err
		}
		offset += uint64(size)
		if e.gset != nil {
			switch event := pending.Event.(type) {
			case *XIDEvent:
				event.GSet = e.gset.Clone()
			case *QueryEvent:
				event.GSet = e.gset.Clone()
			}
		}
	}
	if pending == nil {
		return nil
	}
	e.stampInnerEventPosition(pending, true)
	return fn(pending)
}

// readInnerEvent reads an event of size bytes. Its buffer starts at up to
// 1 MiB and then grows to at most eight times what it has read, so a size in
// a malformed payload costs little more than the data behind it.
func readInnerEvent(r io.Reader, size int) ([]byte, error) {
	data := make([]byte, min(size, 1<<20))
	n := 0
	for {
		m, err := io.ReadFull(r, data[n:])
		n += m
		if err != nil {
			return nil, err
		}
		if n == size {
			return data, nil
		}
		grown := make([]byte, innerEventBufferSize(n, size))
		copy(grown, data)
		data = grown
	}
}

// innerEventBufferSize returns min(8*n, size), the size of the buffer for an
// event of size bytes after n bytes have been read, without overflowing int.
func innerEventBufferSize(n, size int) int {
	if n <= (size-1)/8 { // 8*n < size
		return 8 * n
	}
	return size
}

// parseInnerEvent parses the event at offset in the decompressed payload.
// Some event decoders panic on malformed data. DecodeEvents runs on the
// caller's goroutine, outside BinlogSyncer's recover, so a panic in the
// parser becomes an error here.
func parseInnerEvent(parser *BinlogParser, data []byte, offset uint64) (event *BinlogEvent, err error) {
	defer func() {
		if r := recover(); r != nil {
			event = nil
			err = fmt.Errorf("TransactionPayloadEvent: %s at offset %d: panic: %v",
				EventType(data[4]), offset, r)
		}
	}()
	return parser.Parse(data)
}

// payloadSizeReader reads a decompressed payload. Unless it is exactly size
// bytes long, it returns an error instead of io.EOF. It never returns a byte
// past size, and it reads at most one.
type payloadSizeReader struct {
	r    io.Reader
	n    uint64
	size uint64
	err  error
}

func (r *payloadSizeReader) Read(p []byte) (int, error) {
	if r.err != nil {
		return 0, r.err
	}
	if rest := r.size - r.n; uint64(len(p)) > rest {
		p = p[:rest+1]
	}
	n, err := r.r.Read(p)
	r.n += uint64(n)
	switch {
	case r.n > r.size:
		n -= int(r.n - r.size)
		r.err = fmt.Errorf("payload decompresses to more than its uncompressed size of %d bytes", r.size)
	case err == io.EOF && r.n < r.size:
		r.err = fmt.Errorf("payload decompresses to %d bytes, less than its uncompressed size of %d", r.n, r.size)
	case err != nil:
		r.err = err
	}
	return n, r.err
}
