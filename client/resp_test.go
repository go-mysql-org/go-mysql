package client

import (
	"net"
	"testing"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/packet"
	"github.com/stretchr/testify/require"
)

func TestDecodeSessionTracking(t *testing.T) {
	data := []struct {
		input  []byte
		result bool
		output *mysql.SessionTrackingInfo
	}{
		{
			[]byte{},
			true,
			&mysql.SessionTrackingInfo{GTID: "", TransactionState: "", Variables: map[string]string(nil), Schema: "", State: "", Characteristics: ""},
		},
		{
			// schema=mysql, state=1
			[]byte{0x1, 0x6, 0x5, 0x6d, 0x79, 0x73, 0x71, 0x6c, 0x2, 0x1, 0x31},
			true,
			&mysql.SessionTrackingInfo{GTID: "", TransactionState: "", Variables: map[string]string(nil), Schema: "mysql", State: "1", Characteristics: ""},
		},
		{
			// got unknown change type 10
			[]byte{0xa, 0x6, 0x5, 0x6d, 0x79, 0x73, 0x71, 0x6c, 0x2, 0x1, 0x31},
			false,
			nil,
		},
		{
			// GTID, autocommit, state
			[]byte{0x0, 0xf, 0xa, 0x61, 0x75, 0x74, 0x6f, 0x63, 0x6f, 0x6d, 0x6d, 0x69, 0x74, 0x3, 0x4f, 0x46, 0x46, 0x2, 0x1, 0x31, 0x3, 0x36, 0x0, 0x34, 0x66, 0x34, 0x39, 0x39, 0x33, 0x63, 0x35, 0x65, 0x2d, 0x64, 0x33, 0x35, 0x33, 0x2d, 0x31, 0x31, 0x66, 0x30, 0x2d, 0x39, 0x62, 0x35, 0x66, 0x2d, 0x65, 0x65, 0x64, 0x65, 0x36, 0x64, 0x35, 0x36, 0x32, 0x36, 0x63, 0x38, 0x3a, 0x31, 0x2d, 0x32, 0x33, 0x38, 0x3a, 0x78, 0x6d, 0x61, 0x73, 0x3a, 0x31, 0x2d, 0x32, 0x39},
			true,
			&mysql.SessionTrackingInfo{GTID: "f4993c5e-d353-11f0-9b5f-eede6d5626c8:1-238:xmas:1-29", TransactionState: "", Variables: map[string]string{"autocommit": "OFF"}, Schema: "", State: "1", Characteristics: ""},
		},
		{
			// Incorrect GTID format
			[]byte{0x0, 0xf, 0xa, 0x61, 0x75, 0x74, 0x6f, 0x63, 0x6f, 0x6d, 0x6d, 0x69, 0x74, 0x3, 0x4f, 0x46, 0x46, 0x2, 0x1, 0x31, 0x3, 0x36, 0x1, 0x34, 0x66, 0x34, 0x39, 0x39, 0x33, 0x63, 0x35, 0x65, 0x2d, 0x64, 0x33, 0x35, 0x33, 0x2d, 0x31, 0x31, 0x66, 0x30, 0x2d, 0x39, 0x62, 0x35, 0x66, 0x2d, 0x65, 0x65, 0x64, 0x65, 0x36, 0x64, 0x35, 0x36, 0x32, 0x36, 0x63, 0x38, 0x3a, 0x31, 0x2d, 0x32, 0x33, 0x38, 0x3a, 0x78, 0x6d, 0x61, 0x73, 0x3a, 0x31, 0x2d, 0x32, 0x39},
			false,
			nil,
		},
		{
			// TransactionState, Characteristics
			[]byte{0x5, 0x9, 0x8, 0x54, 0x5f, 0x5f, 0x5f, 0x5f, 0x5f, 0x5f, 0x5f, 0x4, 0x1d, 0x1c, 0x53, 0x54, 0x41, 0x52, 0x54, 0x20, 0x54, 0x52, 0x41, 0x4e, 0x53, 0x41, 0x43, 0x54, 0x49, 0x4f, 0x4e, 0x20, 0x52, 0x45, 0x41, 0x44, 0x20, 0x4f, 0x4e, 0x4c, 0x59, 0x3b},
			true,
			&mysql.SessionTrackingInfo{GTID: "", TransactionState: "T_______", Variables: map[string]string(nil), Schema: "", State: "", Characteristics: "START TRANSACTION READ ONLY;"},
		},
	}

	for i, tc := range data {
		o, err := decodeSessionTracking(tc.input)
		if tc.result {
			require.NoError(t, err, "case %d", i)
			require.Equal(t, tc.output, o, "case %d", i)
		} else {
			require.Error(t, err, "case %d", i)
		}
	}
}

// TestDecodeSessionTrackingLargeValues verifies that fields longer than 250
// bytes are decoded correctly (requires length-encoded integers, not raw bytes).
func TestDecodeSessionTrackingLargeValues(t *testing.T) {
	longVar := string(make([]byte, 300)) // 300 zero bytes — > 250 so lenenc is 3 bytes
	longGTID := string(make([]byte, 260))

	info := &mysql.SessionTrackingInfo{
		Variables: map[string]string{"long_var": longVar},
		GTID:      longGTID,
	}

	encoded := mysql.EncodeSessionTracking(info)
	decoded, err := decodeSessionTracking(encoded)
	require.NoError(t, err)
	require.Equal(t, longVar, decoded.Variables["long_var"])
	require.Equal(t, longGTID, decoded.GTID)
}

func TestHandleOKPacket(t *testing.T) {
	// CLIENT_SESSION_TRACK + SERVER_SESSION_STATE_CHANGED: reads info string then session tracking.
	c := Conn{
		capability: mysql.CLIENT_PROTOCOL_41 | mysql.CLIENT_SESSION_TRACK,
	}
	data := []byte{0x0, 0x3, 0x0, 0x2, 0x40, 0x0, 0x0, 0x26, 0x52, 0x65, 0x63, 0x6f, 0x72, 0x64, 0x73, 0x3a, 0x20, 0x33, 0x20, 0x20, 0x44, 0x75, 0x70, 0x6c, 0x69, 0x63, 0x61, 0x74, 0x65, 0x73, 0x3a, 0x20, 0x30, 0x20, 0x20, 0x57, 0x61, 0x72, 0x6e, 0x69, 0x6e, 0x67, 0x73, 0x3a, 0x20, 0x30, 0x38, 0x3, 0x36, 0x0, 0x34, 0x66, 0x34, 0x39, 0x39, 0x33, 0x63, 0x35, 0x65, 0x2d, 0x64, 0x33, 0x35, 0x33, 0x2d, 0x31, 0x31, 0x66, 0x30, 0x2d, 0x39, 0x62, 0x35, 0x66, 0x2d, 0x65, 0x65, 0x64, 0x65, 0x36, 0x64, 0x35, 0x36, 0x32, 0x36, 0x63, 0x38, 0x3a, 0x31, 0x2d, 0x32, 0x34, 0x31, 0x3a, 0x78, 0x6d, 0x61, 0x73, 0x3a, 0x31, 0x2d, 0x32, 0x39}
	r, err := c.handleOKPacket(data)
	require.NoError(t, err)
	require.Equal(t, "Records: 3  Duplicates: 0  Warnings: 0", r.StatusMessage)
	require.NotNil(t, r.SessionTracking)

	// CLIENT_SESSION_TRACK without SERVER_SESSION_STATE_CHANGED: reads only the info string.
	c2 := Conn{
		capability: mysql.CLIENT_PROTOCOL_41 | mysql.CLIENT_SESSION_TRACK,
	}
	// OK: affected=0, insert_id=0, status=SERVER_STATUS_AUTOCOMMIT (0x0002, no SESSION_STATE_CHANGED),
	// warnings=0, info="hello" (lenenc 5 + "hello")
	data2 := []byte{
		0x00,       // OK_HEADER
		0x00,       // affected_rows = 0
		0x00,       // insert_id = 0
		0x02, 0x00, // status = SERVER_STATUS_AUTOCOMMIT
		0x00, 0x00, // warnings = 0
		0x05, 'h', 'e', 'l', 'l', 'o', // info = "hello"
	}
	r2, err := c2.handleOKPacket(data2)
	require.NoError(t, err)
	require.Equal(t, "hello", r2.StatusMessage)
	require.Nil(t, r2.SessionTracking)
}

var (
	binaryRowFields  = []*mysql.Field{{Type: mysql.MYSQL_TYPE_LONGLONG}}
	validBinaryRow   = []byte{mysql.OK_HEADER, 0, 42, 0, 0, 0, 0, 0, 0, 0}
	shortBinaryRow   = []byte{mysql.OK_HEADER, 0, 42, 0}
	eofPacketPayload = []byte{mysql.EOF_HEADER, 0, 0, 0x02, 0x00}
)

// serveBinaryRows writes each payload as a packet from the server end of a
// pipe and returns a client connection that reads them.
func serveBinaryRows(t *testing.T, payloads ...[]byte) *Conn {
	t.Helper()
	serverConn, clientConn := net.Pipe()
	t.Cleanup(func() {
		serverConn.Close()
		clientConn.Close()
	})

	serverPC := packet.NewConn(serverConn)
	go func() {
		for _, payload := range payloads {
			if writeServerPacket(serverPC, payload) != nil {
				return
			}
		}
	}()
	return newLocalInfileTestConn(clientConn)
}

func TestReadResultRowsBinary(t *testing.T) {
	c := serveBinaryRows(t, validBinaryRow, eofPacketPayload)
	result := mysql.NewResultReserveResultset(1)
	result.Fields = binaryRowFields
	require.NoError(t, c.readResultRows(result, true))
	require.Equal(t, int64(42), result.Values[0][0].AsInt64())
}

func TestReadResultRowsTruncatedBinaryRow(t *testing.T) {
	// The valid row after the short one shares its buffer, so a read past the
	// short row's length would not panic but parse the wrong bytes.
	c := serveBinaryRows(t, shortBinaryRow, validBinaryRow, eofPacketPayload)
	result := mysql.NewResultReserveResultset(1)
	result.Fields = binaryRowFields
	require.ErrorIs(t, c.readResultRows(result, true), mysql.ErrMalformPacket)
}

func TestReadResultRowsStreamingBinary(t *testing.T) {
	c := serveBinaryRows(t, validBinaryRow, eofPacketPayload)
	result := mysql.NewResultReserveResultset(1)
	result.Fields = binaryRowFields
	var got []int64
	err := c.readResultRowsStreaming(result, true, func(row []mysql.FieldValue) error {
		got = append(got, row[0].AsInt64())
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []int64{42}, got)
}

func TestReadResultRowsStreamingTruncatedBinaryRow(t *testing.T) {
	c := serveBinaryRows(t, shortBinaryRow)
	result := mysql.NewResultReserveResultset(1)
	result.Fields = binaryRowFields
	err := c.readResultRowsStreaming(result, true, func([]mysql.FieldValue) error {
		return nil
	})
	require.ErrorIs(t, err, mysql.ErrMalformPacket)
}

// Under CLIENT_DEPRECATE_EOF the OK packet that ends the rows is the only one
// that carries the warning count of a result set.
func TestReadResultRowsDeprecateEOFWarnings(t *testing.T) {
	// 0xFE, affected rows, insert id, status, 3 warnings
	okPayload := []byte{mysql.EOF_HEADER, 0, 0, 0x02, 0x00, 0x03, 0x00}

	for _, streaming := range []bool{false, true} {
		c := serveBinaryRows(t, validBinaryRow, okPayload)
		c.capability |= mysql.CLIENT_DEPRECATE_EOF
		result := mysql.NewResultReserveResultset(1)
		result.Fields = binaryRowFields

		if streaming {
			require.NoError(t, c.readResultRowsStreaming(result, true, func([]mysql.FieldValue) error {
				return nil
			}))
		} else {
			require.NoError(t, c.readResultRows(result, true))
		}

		require.Equal(t, uint16(3), result.Warnings, "streaming=%v", streaming)
		require.Equal(t, mysql.SERVER_STATUS_AUTOCOMMIT, result.Status)
	}
}

// A server that sends a 5 byte EOF packet despite CLIENT_DEPRECATE_EOF must not
// make the client panic.
func TestReadResultRowsDeprecateEOFShortTerminator(t *testing.T) {
	for _, streaming := range []bool{false, true} {
		c := serveBinaryRows(t, validBinaryRow, []byte{mysql.EOF_HEADER, 0, 0, 0x02, 0x00})
		c.capability |= mysql.CLIENT_DEPRECATE_EOF
		result := mysql.NewResultReserveResultset(1)
		result.Fields = binaryRowFields

		if streaming {
			require.NoError(t, c.readResultRowsStreaming(result, true, func([]mysql.FieldValue) error {
				return nil
			}))
		} else {
			require.NoError(t, c.readResultRows(result, true))
		}

		require.Zero(t, result.Warnings)
		require.Equal(t, mysql.SERVER_STATUS_AUTOCOMMIT, result.Status)
	}
}
