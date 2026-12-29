package replication

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"log/slog"
	"net"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/packet"
)

func TestMariadbGTIDListEvent(t *testing.T) {
	// single GTID, 1-2-3
	data := []byte{1, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0}
	ev := MariadbGTIDListEvent{}
	err := ev.Decode(data)
	require.NoError(t, err)
	require.Len(t, ev.GTIDs, 1)
	require.Equal(t, uint32(1), ev.GTIDs[0].DomainID)
	require.Equal(t, uint32(2), ev.GTIDs[0].ServerID)
	require.Equal(t, uint64(3), ev.GTIDs[0].SequenceNumber)

	// multi GTIDs, 1-2-3,4-5-6,7-8-9
	data = []byte{3, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 5, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0, 7, 0, 0, 0, 8, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 0}
	ev = MariadbGTIDListEvent{}
	err = ev.Decode(data)
	require.NoError(t, err)
	require.Len(t, ev.GTIDs, 3)
	for i := range 3 {
		require.Equal(t, uint32(1+3*i), ev.GTIDs[i].DomainID)
		require.Equal(t, uint32(2+3*i), ev.GTIDs[i].ServerID)
		require.Equal(t, uint64(3+3*i), ev.GTIDs[i].SequenceNumber)
	}
}

// TestMariadbGTIDListEventCount checks that a count above the GTIDs in the
// event gives an error before the list is allocated.
func TestMariadbGTIDListEventCount(t *testing.T) {
	ev := MariadbGTIDListEvent{}
	err := ev.Decode([]byte{2, 0, 0, 0})
	require.EqualError(t, err, "MariadbGTIDListEvent: truncated list of 2 GTIDs: unexpected EOF")
	require.Nil(t, ev.GTIDs)
}

// wholeEvents has an event of each type whose decoder reads fixed-size fields,
// except GTID_TAGGED_LOG_EVENT, which TestGtidTaggedLogEvent covers.
var wholeEvents = []struct {
	eventType EventType
	data      []byte
	want      Event
	// decodes returns whether the event still decodes when cut to n bytes; nil
	// if it never does.
	decodes func(n int) bool
}{
	{
		eventType: FORMAT_DESCRIPTION_EVENT,
		data:      eventErrorFDE[EventHeaderSize:],
		want: &FormatDescriptionEvent{
			Version: 4, ServerVersion: "5.7.22-log", CreateTimestamp: 0x63726164, EventHeaderLength: 19,
			EventTypeHeaderLengths: eventErrorFDE[EventHeaderSize+57 : len(eventErrorFDE)-5],
			ChecksumAlgorithm:      BINLOG_CHECKSUM_ALG_CRC32,
		},
		decodes: func(n int) bool { return n >= 57+5 },
	},
	{
		eventType: ROTATE_EVENT,
		data:      []byte("\x04\x00\x00\x00\x00\x00\x00\x00binlog.000002"),
		want:      &RotateEvent{Position: 4, NextLogName: []byte("binlog.000002")},
		decodes:   func(n int) bool { return n >= 8 },
	},
	{
		eventType: QUERY_EVENT,
		data:      []byte("\x01\x00\x00\x00\x02\x00\x00\x00\x04\x03\x00\x02\x00\x05\x06test\x00BEGIN"),
		want: &QueryEvent{
			SlaveProxyID: 1, ExecutionTime: 2, ErrorCode: 3,
			StatusVars: []byte{5, 6}, Schema: []byte("test"), Query: []byte("BEGIN"),
		},
		decodes: func(n int) bool { return n >= 13+2+4+1 },
	},
	{
		eventType: XID_EVENT,
		data:      []byte{1, 2, 3, 4, 5, 6, 7, 8},
		want:      &XIDEvent{XID: 0x0807060504030201},
	},
	{
		eventType: INTVAR_EVENT,
		data:      []byte{2, 23, 0, 0, 0, 0, 0, 0, 0},
		want:      &IntVarEvent{Type: INSERT_ID, Value: 23},
	},
	{
		eventType: BEGIN_LOAD_QUERY_EVENT,
		data:      []byte("\x07\x00\x00\x001,2\n"),
		want:      &BeginLoadQueryEvent{FileID: 7, BlockData: []byte("1,2\n")},
		decodes:   func(n int) bool { return n >= 4 },
	},
	{
		eventType: EXECUTE_LOAD_QUERY_EVENT,
		data: []byte("\x01\x00\x00\x00\x02\x00\x00\x00\x03\x04\x00\x05\x00" +
			"\x06\x00\x00\x00\x07\x00\x00\x00\x08\x00\x00\x00\x09" + "\x00\x00\x00\x00\x00abc\x00LOAD DATA"),
		want: &ExecuteLoadQueryEvent{
			SlaveProxyID: 1, ExecutionTime: 2, SchemaLength: 3, ErrorCode: 4, StatusVars: 5,
			FileID: 6, StartPos: 7, EndPos: 8, DupHandlingFlags: 9,
		},
		// The decoder does not read the status vars, the schema and the query.
		decodes: func(n int) bool { return n >= 26 },
	},
	{
		eventType: ROWS_QUERY_EVENT,
		data:      []byte("\x08SELECT 1"),
		want:      &RowsQueryEvent{Query: []byte("SELECT 1")},
		decodes:   func(n int) bool { return n >= 1 },
	},
	{
		// both optional fields (original commit timestamp and server version)
		eventType: GTID_EVENT,
		data: []byte("\x01" + "0123456789abcdef" + "\x03\x00\x00\x00\x00\x00\x00\x00" +
			"\x02" + "\x04\x00\x00\x00\x00\x00\x00\x00" + "\x05\x00\x00\x00\x00\x00\x00\x00" +
			"\x06\x00\x00\x00\x00\x00\x80" + "\x07\x00\x00\x00\x00\x00\x00" +
			"\xfc\x00\x01" + "\x08\x00\x00\x80" + "\x09\x00\x00\x00"),
		want: &GTIDEvent{
			CommitFlag: 1, SID: []byte("0123456789abcdef"), GNO: 3, LastCommitted: 4, SequenceNumber: 5,
			ImmediateCommitTimestamp: 6, OriginalCommitTimestamp: 7, TransactionLength: 256,
			ImmediateServerVersion: 8, OriginalServerVersion: 9,
		},
		// Older servers end the event after the GNO (25 bytes), the logical
		// timestamps (42), the commit timestamps (56) or the transaction length
		// (59). A cut inside the logical timestamps, the immediate commit timestamp
		// or the immediate server version decodes like such an event.
		decodes: func(n int) bool { return n >= 25 && n < 49 || n == 56 || n >= 59 && n < 63 },
	},
	{
		eventType: HEARTBEAT_LOG_EVENT_V2,
		data:      []byte("\x01\x0dbinlog.000001\x02\x04\xfd\xbb\xaf\x27\x00"),
		want:      &HeartbeatEvent{Version: 2, Filename: "binlog.000001", Offset: 2600891},
		// Whole fields decode.
		decodes: func(n int) bool { return n == 0 || n == 15 || n == 21 },
	},
	{
		eventType: MARIADB_GTID_EVENT,
		data:      []byte{1, 0, 0, 0, 0, 0, 0, 0, 2, 0, 0, 0, BINLOG_MARIADB_FL_GROUP_COMMIT_ID, 3, 0, 0, 0, 0, 0, 0, 0},
		want: &MariadbGTIDEvent{
			GTID:  mysql.MariadbGTID{DomainID: 2, SequenceNumber: 1},
			Flags: BINLOG_MARIADB_FL_GROUP_COMMIT_ID, CommitID: 3,
		},
	},
	{
		// a flag in the upper 4 bits of the count
		eventType: MARIADB_GTID_LIST_EVENT,
		data:      []byte{2, 0, 0, 0x10, 1, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 5, 0, 0, 0, 6, 0, 0, 0, 0, 0, 0, 0},
		want: &MariadbGTIDListEvent{GTIDs: []mysql.MariadbGTID{
			{DomainID: 1, ServerID: 2, SequenceNumber: 3},
			{DomainID: 4, ServerID: 5, SequenceNumber: 6},
		}},
	},
}

// parseEventBody parses an event without a checksum from its type and body. It
// leaves a TRANSACTION_PAYLOAD_EVENT compressed, because a few bytes of zstd can
// declare gigabytes of content.
func parseEventBody(eventType EventType, data []byte) (Event, error) {
	p := NewBinlogParser()
	p.SetDeferTransactionPayloadDecoding(true)
	// Post-header lengths of 10 bytes: 6-byte table ids.
	p.format = &FormatDescriptionEvent{EventTypeHeaderLengths: bytes.Repeat([]byte{10}, 255)}
	return p.parseEvent(&EventHeader{EventType: eventType}, data, data)
}

// TestParseEventTruncated cuts events at every byte, with and without capacity
// past the cut. The event must give an error unless decodes allows the cut.
func TestParseEventTruncated(t *testing.T) {
	for _, tc := range wholeEvents {
		t.Run(tc.eventType.String(), func(t *testing.T) {
			ev, err := parseEventBody(tc.eventType, tc.data)
			require.NoError(t, err)
			require.Equal(t, tc.want, ev)

			for n := range tc.data {
				for _, data := range [][]byte{tc.data[:n], tc.data[:n:n]} {
					_, err := parseEventBody(tc.eventType, data)
					if tc.decodes != nil && tc.decodes(n) {
						require.NoError(t, err, "cut to %d bytes", n)
					} else {
						require.ErrorIs(t, err, io.ErrUnexpectedEOF, "cut to %d bytes", n)
					}
				}
			}
		})
	}
}

// taggedGTIDEvent is a GTID_TAGGED_LOG_EVENT from MySQL 9.2, also used in the
// serialization package.
var taggedGTIDEvent = []byte{
	0x2, 0x76, 0x0, 0x0, 0x2, 0x2, 0x25, 0x2, 0xdc, 0xf0, 0x9, 0x2, 0x30, 0xf9, 0x3, 0x22, 0xbd, 0x3,
	0xad, 0x2, 0x21, 0x2, 0x44, 0x44, 0x5a, 0x68, 0x51, 0x3, 0x22, 0x4, 0x4, 0x6, 0xc, 0x66, 0x6f, 0x6f, 0x62,
	0x61, 0x7a, 0x8, 0x0, 0xa, 0x4, 0xc, 0x7f, 0x15, 0x83, 0x22, 0x2d, 0x5c, 0x2e, 0x6, 0x10, 0x49, 0x3, 0x12,
	0xc3, 0x2, 0xb,
}

func TestGtidTaggedLogEvent(t *testing.T) {
	want := &GtidTaggedLogEvent{GTIDEvent{
		CommitFlag: 1, SID: []byte{0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11},
		Tag: mysql.NewTag("foobaz"), GNO: 1, SequenceNumber: 1,
		ImmediateCommitTimestamp: 1739823289369365, OriginalCommitTimestamp: 1739823289369365,
		TransactionLength: 210, ImmediateServerVersion: 90200, OriginalServerVersion: 90200,
	}}
	ev, err := parseEventBody(GTID_TAGGED_LOG_EVENT, taggedGTIDEvent)
	require.NoError(t, err)
	require.Equal(t, want, ev)

	// with a commit_group_ticket (field 11) of 5
	withTicket := append(slices.Clip(taggedGTIDEvent), 11<<1, 5<<1)
	withTicket[1] = uint8(len(withTicket) << 1)
	ev, err = parseEventBody(GTID_TAGGED_LOG_EVENT, withTicket)
	require.NoError(t, err)
	require.Equal(t, want, ev)

	for _, data := range [][]byte{taggedGTIDEvent, withTicket} {
		for n := range data {
			_, err := parseEventBody(GTID_TAGGED_LOG_EVENT, data[:n])
			require.Error(t, err, "%d of %d bytes", n, len(data))
		}
	}

	// an event of 3 bytes without fields
	_, err = parseEventBody(GTID_TAGGED_LOG_EVENT, []byte{2, 3 << 1, 0})
	require.ErrorContains(t, err, "GtidTaggedLogEvent: missing field gtid_flags")
}

// FuzzParseEvent checks that the parser does not panic on any event type.
func FuzzParseEvent(f *testing.F) {
	for _, tc := range wholeEvents {
		f.Add(uint8(tc.eventType), tc.data)
	}
	f.Add(uint8(GTID_TAGGED_LOG_EVENT), taggedGTIDEvent)
	f.Fuzz(func(t *testing.T, eventType uint8, data []byte) {
		_, _ = parseEventBody(EventType(eventType), data) // errors are acceptable
	})
}

func TestMariadbGTIDEvent(t *testing.T) {
	data := []byte{
		1, 2, 3, 4, 5, 6, 7, 8, // SequenceNumber
		0x2a, 1, 0x3b, 4, // DomainID
		0xff,                                           // Flags
		0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, // commitID
	}
	ev := MariadbGTIDEvent{}
	err := ev.Decode(data)

	require.NoError(t, err)

	require.Equal(t, uint64(0x0807060504030201), ev.GTID.SequenceNumber)
	require.Equal(t, uint32(0x043b012a), ev.GTID.DomainID)
	require.Equal(t, byte(0xff), ev.Flags)
	require.True(t, ev.IsDDL())
	require.True(t, ev.IsStandalone())
	require.True(t, ev.IsGroupCommit())
	require.Equal(t, uint64(0x1716151413121110), ev.CommitID)
	set, err := ev.GTIDNext()
	require.NoError(t, err)
	require.Equal(t, "70975786-0-578437695752307201", set.String())
}

func TestGTIDEventMysql8NewFields(t *testing.T) {
	testcases := []struct {
		data                           []byte
		expectImmediateCommitTimestamp uint64
		expectOriginalCommitTimestamp  uint64
		expectTransactionLength        uint64
		expectImmediateServerVersion   uint32
		expectOriginalServerVersion    uint32
		expectGTID                     string
		expectSequenceNumber           int64
		expectLastCommitted            int64
	}{
		{
			// master: mysql-5.7, slave: mysql-8.0
			data:                           []byte("\x00Z\xa7*\u007fD\xa8\x11\xea\x94\u007f\x02B\xac\x19\x00\x02\x02\x01\x00\x00\x00\x00\x00\x00\x02v\x00\x00\x00\x00\x00\x00\x00w\x00\x00\x00\x00\x00\x00\x00\xc1G\x81\x16x\xa0\x85\x00\x00\x00\x00\x00\x00\x00\xfc\xc5\x03\x938\x01\x80\x00\x00\x00\x00"),
			expectImmediateCommitTimestamp: 1583812517644225,
			expectOriginalCommitTimestamp:  0,
			expectTransactionLength:        965,
			expectImmediateServerVersion:   80019,
			expectOriginalServerVersion:    0,
			expectGTID:                     "5aa72a7f-44a8-11ea-947f-0242ac190002:258",
			expectSequenceNumber:           119,
			expectLastCommitted:            118,
		},
		{
			// mysql-5.7 only
			data:                           []byte("\x00Z\xa7*\u007fD\xa8\x11\xea\x94\u007f\x02B\xac\x19\x00\x02\x03\x01\x00\x00\x00\x00\x00\x00\x025\x00\x00\x00\x00\x00\x00\x006\x00\x00\x00\x00\x00\x00\x00"),
			expectImmediateCommitTimestamp: 0,
			expectOriginalCommitTimestamp:  0,
			expectTransactionLength:        0,
			expectImmediateServerVersion:   0,
			expectOriginalServerVersion:    0,
			expectGTID:                     "5aa72a7f-44a8-11ea-947f-0242ac190002:259",
			expectSequenceNumber:           54,
			expectLastCommitted:            53,
		},
		{
			// mysql-8.0 only
			data:                           []byte("\x00\\\xcc\x103D\xa8\x11\xea\xbdY\x02B\xac\x19\x00\x03w\x00\x00\x00\x00\x00\x00\x00\x02x\x00\x00\x00\x00\x00\x00\x00y\x00\x00\x00\x00\x00\x00\x00j0\xb1>x\xa0\x05\xfc\xc3\x03\x938\x01\x00"),
			expectImmediateCommitTimestamp: 1583813191872618,
			expectOriginalCommitTimestamp:  1583813191872618,
			expectTransactionLength:        963,
			expectImmediateServerVersion:   80019,
			expectOriginalServerVersion:    80019,
			expectGTID:                     "5ccc1033-44a8-11ea-bd59-0242ac190003:119",
			expectSequenceNumber:           121,
			expectLastCommitted:            120,
		},
	}

	for i, tc := range testcases {
		ev := new(GTIDEvent)
		err := ev.Decode(tc.data)
		require.NoError(t, err)
		require.Equal(t, tc.expectImmediateCommitTimestamp, ev.ImmediateCommitTimestamp)
		require.Equal(t, tc.expectOriginalCommitTimestamp, ev.OriginalCommitTimestamp)
		require.Equal(t, tc.expectTransactionLength, ev.TransactionLength)
		require.Equal(t, tc.expectImmediateServerVersion, ev.ImmediateServerVersion)
		require.Equal(t, tc.expectOriginalServerVersion, ev.OriginalServerVersion)
		set, err := ev.GTIDNext()
		require.NoError(t, err)
		assert.Equal(t, tc.expectGTID, set.String(), fmt.Sprintf("testcase: %d", i))
		assert.Equal(t, tc.expectSequenceNumber, ev.SequenceNumber, fmt.Sprintf("testcase: %d", i))
		assert.Equal(t, tc.expectLastCommitted, ev.LastCommitted, fmt.Sprintf("testcase: %d", i))
	}
}

func TestIntVarEvent(t *testing.T) {
	// IntVarEvent Type LastInsertID, Value 13
	data := []byte{1, 13, 0, 0, 0, 0, 0, 0, 0}
	ev := IntVarEvent{}
	err := ev.Decode(data)
	require.NoError(t, err)
	require.Equal(t, LAST_INSERT_ID, ev.Type)
	require.Equal(t, uint64(13), ev.Value)

	// IntVarEvent Type InsertID, Value 23
	data = []byte{2, 23, 0, 0, 0, 0, 0, 0, 0}
	ev = IntVarEvent{}
	err = ev.Decode(data)
	require.NoError(t, err)
	require.Equal(t, INSERT_ID, ev.Type)
	require.Equal(t, uint64(23), ev.Value)
}

func TestPreviousGTIDEvent(t *testing.T) {
	testcases := []struct {
		input    []byte
		GTIDSets string
	}{
		{
			[]byte{0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1},
			"",
		},
		{
			[]byte{0x1, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x4, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0},
			"896e7882-18fe-11ef-ab88-22222d34d411:1-3",
		},
		{
			[]byte{0x1, 0x2, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x5, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11, 0x8, 0x61, 0x61, 0x61, 0x61, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0},
			"896e7882-18fe-11ef-ab88-22222d34d411:1-4:aaaa:1",
		},
		{
			[]byte{0x1, 0x7, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x5, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11, 0x8, 0x61, 0x61, 0x61, 0x61, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11, 0x6, 0x61, 0x62, 0x63, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x4, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11, 0xa, 0x62, 0x62, 0x62, 0x62, 0x62, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11, 0xc, 0x62, 0x62, 0x62, 0x62, 0x62, 0x62, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11, 0x2, 0x78, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x12, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x3, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0},
			"896e7882-18fe-11ef-ab88-22222d34d411:1-4:aaaa:1:abc:1-3:bbbbb:1:bbbbbb:1:x:1,896e7882-18fe-11ef-ab88-22222d34d412:1-2",
		},
		{
			[]byte{0x01, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x04, 0x2f, 0x20, 0xcc, 0xbc, 0x4c, 0x11, 0xef, 0xa1, 0xd0, 0x02, 0x42, 0xac, 0x11, 0x00, 0x02, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x2f, 0x20, 0xcc, 0xbc, 0x4c, 0x11, 0xef, 0xa1, 0xd0, 0x02, 0x42, 0xac, 0x11, 0x00, 0x02, 0x06, 0x61, 0x61, 0x61, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x2f, 0x20, 0xcc, 0xbc, 0x4c, 0x11, 0xef, 0xa1, 0xd0, 0x02, 0x42, 0xac, 0x11, 0x00, 0x02, 0x28, 0x74, 0x61, 0x67, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x30, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x2f, 0x20, 0xcc, 0xbc, 0x4c, 0x11, 0xef, 0xa1, 0xd0, 0x02, 0x42, 0xac, 0x11, 0x00, 0x02, 0x40, 0x74, 0x61, 0x67, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x30, 0x31, 0x32, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00},
			"042f20cc-bc4c-11ef-a1d0-0242ac110002:1-7:aaa:1:tag45678901234567890:1:tag45678901234567890123456789012:1",
		},
		{
			// a UUID with only tagged GTIDs
			[]byte{0x1, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11, 0x8, 0x61, 0x61, 0x61, 0x61, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0},
			"896e7882-18fe-11ef-ab88-22222d34d411:aaaa:1",
		},
		{
			// a UUID whose first entry is tagged, after another UUID
			[]byte{0x1, 0x2, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x5, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x12, 0x8, 0x61, 0x61, 0x61, 0x61, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0},
			"896e7882-18fe-11ef-ab88-22222d34d411:1-4,896e7882-18fe-11ef-ab88-22222d34d412:aaaa:1",
		},
	}

	for _, tc := range testcases {
		e := PreviousGTIDsEvent{}
		err := e.Decode(tc.input)
		require.NoError(t, err)
		require.Equal(t, tc.GTIDSets, e.GTIDSets)
	}
}

func FuzzPreviousGTIDsDecode(f *testing.F) {
	// Valid inputs: seeds from TestPreviousGTIDEvent
	f.Add([]byte{0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1})
	f.Add([]byte{0x1, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x4, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0})
	f.Add([]byte{0x1, 0x2, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x5, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11, 0x8, 0x61, 0x61, 0x61, 0x61, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x2, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0})
	f.Add([]byte{0x01, 0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x04, 0x2f, 0x20, 0xcc, 0xbc, 0x4c, 0x11, 0xef, 0xa1, 0xd0, 0x02, 0x42, 0xac, 0x11, 0x00, 0x02, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x2f, 0x20, 0xcc, 0xbc, 0x4c, 0x11, 0xef, 0xa1, 0xd0, 0x02, 0x42, 0xac, 0x11, 0x00, 0x02, 0x06, 0x61, 0x61, 0x61, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x2f, 0x20, 0xcc, 0xbc, 0x4c, 0x11, 0xef, 0xa1, 0xd0, 0x02, 0x42, 0xac, 0x11, 0x00, 0x02, 0x28, 0x74, 0x61, 0x67, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x30, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x04, 0x2f, 0x20, 0xcc, 0xbc, 0x4c, 0x11, 0xef, 0xa1, 0xd0, 0x02, 0x42, 0xac, 0x11, 0x00, 0x02, 0x40, 0x74, 0x61, 0x67, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x36, 0x37, 0x38, 0x39, 0x30, 0x31, 0x32, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00})
	// Truncated inputs targeting bounds-check paths
	f.Add([]byte{})
	f.Add([]byte{0x1, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1})                                                                                                       // tagged, 1 SID declared, UUID missing
	f.Add([]byte{0x1, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11})       // UUID present, tag length byte missing
	f.Add([]byte{0x1, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11, 0xfe}) // tag length=127, tag bytes missing
	f.Add([]byte{0x1, 0x1, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x89, 0x6e, 0x78, 0x82, 0x18, 0xfe, 0x11, 0xef, 0xab, 0x88, 0x22, 0x22, 0x2d, 0x34, 0xd4, 0x11, 0x0})  // no tag, interval count missing

	f.Fuzz(func(t *testing.T, input []byte) {
		e := PreviousGTIDsEvent{}
		_ = e.Decode(input) // must not panic; errors are acceptable
	})
}

func TestHeartbeatEvent(t *testing.T) {
	testcases := []struct {
		err     bool
		version int
		input   []byte // make sure to strip the 4 byte checksum
		hbEvent HeartbeatEvent
	}{
		{
			false,
			2,
			[]byte{0x1, 0xd, 0x62, 0x69, 0x6e, 0x6c, 0x6f, 0x67, 0x2e, 0x30, 0x30, 0x30, 0x30, 0x30, 0x31, 0x2, 0x1, 0x9e, 0x0},
			HeartbeatEvent{Version: 2, Filename: "binlog.000001", Offset: 158},
		},
		{
			true,
			2,
			// 0x3 is not a valid field type
			[]byte{0x3, 0xd, 0x62, 0x69, 0x6e, 0x6c, 0x6f, 0x67, 0x2e, 0x30, 0x30, 0x30, 0x30, 0x30, 0x31, 0x2, 0x1, 0x9e, 0x0},
			HeartbeatEvent{},
		},
		{
			true,
			2,
			// 0x2, 0x9e is not a valid length encoded integer
			[]byte{0x1, 0xd, 0x62, 0x69, 0x6e, 0x6c, 0x6f, 0x67, 0x2e, 0x30, 0x30, 0x30, 0x30, 0x30, 0x31, 0x2, 0x2, 0x9e, 0x0},
			HeartbeatEvent{Version: 2, Filename: "binlog.000001", Offset: 158},
		},
		{
			false,
			1,
			[]byte{0x62, 0x69, 0x6e, 0x6c, 0x6f, 0x67, 0x2e, 0x30, 0x30, 0x30, 0x30, 0x30, 0x31},
			HeartbeatEvent{Version: 1, Filename: "binlog.000001"},
		},
		{
			true,
			3, // invalid heartbeat version
			[]byte{},
			HeartbeatEvent{},
		},
		{
			false,
			2,
			[]byte{0x1, 0xd, 0x62, 0x69, 0x6e, 0x6c, 0x6f, 0x67, 0x2e, 0x30, 0x30, 0x30, 0x30, 0x30, 0x31, 0x2, 0x4, 0xfd, 0xbb, 0xaf, 0x27, 0x0},
			HeartbeatEvent{Version: 2, Filename: "binlog.000001", Offset: 2600891},
		},
	}

	for _, tc := range testcases {
		e := HeartbeatEvent{Version: tc.version}
		err := e.Decode(tc.input)
		if tc.err {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
			require.Equal(t, tc.hbEvent, e)
		}
	}
}

// TestHeartbeatEventOffset checks offsets that do not fit the length in front of
// them.
func TestHeartbeatEventOffset(t *testing.T) {
	for _, data := range [][]byte{{2, 0}, {2, 1, 0xfc}, {2, 1, 0xfd}, {2, 2, 0xfc, 1}, {2, 8, 0xfe, 1, 2, 3, 4, 5, 6, 7}} {
		for _, data := range [][]byte{data, append(slices.Clip(data), 0, 0, 0)} {
			e := HeartbeatEvent{Version: 2}
			require.ErrorIs(t, e.Decode(data), io.ErrUnexpectedEOF, "% x", data)
		}
	}
	e := HeartbeatEvent{Version: 2}
	require.EqualError(t, e.Decode([]byte{2, 2, 1, 0}), "failed to read binary log offset")
}

func TestEventErrorOmitsData(t *testing.T) {
	// A 1 MiB event body, for example a rows event with a large BLOB value.
	data := bytes.Repeat([]byte("row-value-canary"), 64*1024)
	err := &EventError{
		Header: &EventHeader{EventType: WRITE_ROWS_EVENTv2, LogPos: 1234},
		Data:   data,
		err:    errors.New("decode failed"),
	}

	msg := err.Error()
	require.Less(t, len(msg), 256)
	require.NotContains(t, msg, "row-value-canary")
	require.Contains(t, msg, "Data length 1048576")
	require.Contains(t, msg, "Err: decode failed")
}

// FORMAT_DESCRIPTION_EVENT (CRC32 checksums) and TABLE_MAP_EVENT for table id
// 108 from TestRowsEventDecodeFunc. The TABLE_MAP_EVENT starts at 123 and ends
// at 167.
var (
	eventErrorFDE      = []byte{0x64, 0x61, 0x72, 0x63, 0xf, 0xb, 0x0, 0x0, 0x0, 0x77, 0x0, 0x0, 0x0, 0x7b, 0x0, 0x0, 0x0, 0x1, 0x0, 0x4, 0x0, 0x35, 0x2e, 0x37, 0x2e, 0x32, 0x32, 0x2d, 0x6c, 0x6f, 0x67, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x0, 0x64, 0x61, 0x72, 0x63, 0x13, 0x38, 0xd, 0x0, 0x8, 0x0, 0x12, 0x0, 0x4, 0x4, 0x4, 0x4, 0x12, 0x0, 0x0, 0x5f, 0x0, 0x4, 0x1a, 0x8, 0x0, 0x0, 0x0, 0x8, 0x8, 0x8, 0x2, 0x0, 0x0, 0x0, 0xa, 0xa, 0xa, 0x2a, 0x2a, 0x0, 0x12, 0x34, 0x0, 0x1, 0xb8, 0x78, 0x9d, 0xfe}
	eventErrorTableMap = []byte{0x8d, 0x61, 0x72, 0x63, 0x13, 0xb, 0x0, 0x0, 0x0, 0x2c, 0x0, 0x0, 0x0, 0xa7, 0x0, 0x0, 0x0, 0x1, 0x0, 0x6c, 0x0, 0x0, 0x0, 0x0, 0x0, 0x1, 0x0, 0x2, 0x64, 0x62, 0x0, 0x3, 0x74, 0x62, 0x6c, 0x0, 0x1, 0x3, 0x0, 0x0, 0x63, 0x17, 0xe6, 0xf0}
)

// eventErrorPaths returns the ways an application reads events that report a
// decode error as an *EventError. Each one reads the events until the first
// error and returns it. Parse returns the *EventError itself, the others wrap
// it with errors.Trace. optionalMetaDecodeFunc, if not nil, is set on the
// parser, or on the BinlogSyncer for GetEvent.
func eventErrorPaths(events [][]byte, optionalMetaDecodeFunc func([]byte) error) []struct {
	name string
	run  func() error
} {
	newParser := func() *BinlogParser {
		parser := NewBinlogParser()
		parser.SetTableMapOptionalMetaDecodeFunc(optionalMetaDecodeFunc)
		return parser
	}
	ignoreEvent := func(*BinlogEvent) error { return nil }

	return []struct {
		name string
		run  func() error
	}{
		{"Parse", func() error {
			parser := newParser()
			for _, event := range events {
				if _, err := parser.Parse(event); err != nil {
					return err
				}
			}
			return nil
		}},
		{"ParseSingleEvent", func() error {
			parser := newParser()
			r := bytes.NewReader(bytes.Join(events, nil))
			for range events {
				if _, err := parser.ParseSingleEvent(r, ignoreEvent); err != nil {
					return err
				}
			}
			return nil
		}},
		{"ParseReader", func() error {
			return newParser().ParseReader(bytes.NewReader(bytes.Join(events, nil)), ignoreEvent)
		}},
		{"GetEvent", func() error {
			// A BinlogSyncer reads the events from a fake server.
			conn, server := net.Pipe()
			b := NewBinlogSyncer(BinlogSyncerConfig{
				ServerID:                       1,
				Logger:                         slog.New(slog.NewTextHandler(io.Discard, nil)),
				TableMapOptionalMetaDecodeFunc: optionalMetaDecodeFunc,
			})
			b.c = &client.Conn{Conn: packet.NewConn(conn)}
			s := NewBinlogStreamer()
			b.wg.Add(1)
			go b.onStream(s)

			writerDone := make(chan struct{})
			go func() {
				defer close(writerDone)
				for i, event := range events {
					// Packet length and sequence id, then an OK packet with the event.
					p := binary.LittleEndian.AppendUint32(nil, uint32(1+len(event)))
					p[3] = byte(i)
					p = append(p, mysql.OK_HEADER)
					if _, err := server.Write(append(p, event...)); err != nil {
						return
					}
				}
			}()
			// Close both ends before waiting: an unread net.Pipe write blocks.
			defer func() {
				b.Close()
				_ = server.Close()
				<-writerDone
			}()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			for {
				if _, err := s.GetEvent(ctx); err != nil {
					return err
				}
			}
		}},
	}
}

// TestEventErrorAs does what an application does with a decode error from
// BinlogParser or from BinlogStreamer.GetEvent: errors.As gives it the
// *EventError, which still holds the event header and the whole event body,
// while Error() prints the body only as its length.
func TestEventErrorAs(t *testing.T) {
	// WRITE_ROWS_EVENTv2 for table id 109, which has no TABLE_MAP_EVENT, with a
	// 4 KiB row value.
	value := bytes.Repeat([]byte("row-value-canary"), 256)
	body := []byte{
		0x6d, 0x0, 0x0, 0x0, 0x0, 0x0, // table id
		0x1, 0x0, // flags: STMT_END_F
		0x2, 0x0, // extra data length
		0x1, // column count
		0x1, // columns present
		0x0, // null bitmap
	}
	body = binary.LittleEndian.AppendUint16(body, uint16(len(value)))
	body = append(body, value...)

	header := &EventHeader{
		Timestamp: 0x6372618d,
		EventType: WRITE_ROWS_EVENTv2,
		ServerID:  11,
		EventSize: uint32(EventHeaderSize + len(body) + BinlogChecksumLength),
	}
	header.LogPos = 167 + header.EventSize

	rows := make([]byte, EventHeaderSize, header.EventSize)
	binary.LittleEndian.PutUint32(rows[0:], header.Timestamp)
	rows[4] = byte(header.EventType)
	binary.LittleEndian.PutUint32(rows[5:], header.ServerID)
	binary.LittleEndian.PutUint32(rows[9:], header.EventSize)
	binary.LittleEndian.PutUint32(rows[13:], header.LogPos)
	rows = append(rows, body...)
	rows = binary.LittleEndian.AppendUint32(rows, crc32.ChecksumIEEE(rows))

	events := [][]byte{eventErrorFDE, eventErrorTableMap, rows}
	for _, path := range eventErrorPaths(events, nil) {
		t.Run(path.name, func(t *testing.T) {
			err := path.run()

			var eventErr *EventError
			require.ErrorAs(t, err, &eventErr)
			require.Equal(t, header, eventErr.Header)
			require.EqualError(t, eventErr.Unwrap(), "invalid table id 109, no corresponding table map event")
			require.Equal(t, body, eventErr.Data)
			require.Less(t, len(eventErr.Error()), 256)

			msg := err.Error()
			require.NotContains(t, msg, "row-value-canary")
			require.Contains(t, msg, fmt.Sprintf("Data length %d, Err: invalid table id 109, no corresponding table map event", len(body)))
		})
	}
}

// optionalMetaError is the error of a TableMapOptionalMetaDecodeFunc in
// TestEventErrorUnwrap.
type optionalMetaError struct {
	reason string
}

func (e *optionalMetaError) Error() string {
	return "optional metadata rejected: " + e.reason
}

// Format makes fmt verbs print a different text than Error().
func (e *optionalMetaError) Format(s fmt.State, _ rune) {
	_, _ = io.WriteString(s, "formatted")
}

// TestEventErrorUnwrap checks that errors.Is and errors.As reach the decode
// error inside the *EventError on all four paths, and that an EventError built
// without a decode error unwraps to nil and can still be printed.
func TestEventErrorUnwrap(t *testing.T) {
	// eventErrorTableMap cut after the table id and flags, with its event size,
	// end position and checksum updated.
	size := uint32(EventHeaderSize + 8 + BinlogChecksumLength)
	truncated := append([]byte(nil), eventErrorTableMap[:EventHeaderSize+8]...)
	binary.LittleEndian.PutUint32(truncated[9:], size)
	binary.LittleEndian.PutUint32(truncated[13:], 123+size)
	truncated = binary.LittleEndian.AppendUint32(truncated, crc32.ChecksumIEEE(truncated))

	// A decode hook that fails with an error of its own type.
	hookErr := &optionalMetaError{reason: "test"}

	testCases := []struct {
		name                   string
		events                 [][]byte
		optionalMetaDecodeFunc func([]byte) error
		check                  func(t *testing.T, err error)
	}{
		{
			name:   "truncated TABLE_MAP_EVENT",
			events: [][]byte{eventErrorFDE, truncated},
			check: func(t *testing.T, err error) {
				require.ErrorIs(t, err, io.ErrUnexpectedEOF)
			},
		},
		{
			name:                   "TableMapOptionalMetaDecodeFunc error",
			events:                 [][]byte{eventErrorFDE, eventErrorTableMap},
			optionalMetaDecodeFunc: func([]byte) error { return hookErr },
			check: func(t *testing.T, err error) {
				var metaErr *optionalMetaError
				require.ErrorAs(t, err, &metaErr)
				require.Same(t, hookErr, metaErr)
			},
		},
	}

	for _, tc := range testCases {
		for _, path := range eventErrorPaths(tc.events, tc.optionalMetaDecodeFunc) {
			t.Run(tc.name+"/"+path.name, func(t *testing.T) {
				err := path.run()

				tc.check(t, err)

				var eventErr *EventError
				require.ErrorAs(t, err, &eventErr)
				require.Contains(t, eventErr.Error(), "Err: "+eventErr.Unwrap().Error())
			})
		}
	}

	withoutErr := &EventError{Header: &EventHeader{EventType: XID_EVENT}, Data: []byte{1}}
	require.NoError(t, withoutErr.Unwrap())
	require.Equal(t, fmt.Sprintf("Header %#v, Data length 1, Err: ", withoutErr.Header), withoutErr.Error())
}
