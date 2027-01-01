package server

import (
	"encoding/binary"
	stderrors "errors"
	"fmt"
	"math"
	"strconv"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/stmt"
	"github.com/pingcap/errors"
)

var (
	paramFieldData  = (&mysql.Field{Name: []byte("?")}).Dump()
	columnFieldData = (&mysql.Field{}).Dump()

	// errMalformedPacket is MySQL's ER_MALFORMED_PACKET (1835).
	// mysql.ErrMalformPacket is a plain error and would reach the client as 1105.
	errMalformedPacket = mysql.NewDefaultError(mysql.ER_MALFORMED_PACKET)
)

type Stmt struct {
	Query string
	Args  []any

	Context any

	// paramTypes holds the parameter types from the last execution that sent them.
	// Clients only send them again when they change (new-params-bound flag).
	paramTypes []byte

	// longData holds the bytes sent with COM_STMT_SEND_LONG_DATA per parameter
	// since the last execution. COM_STMT_EXECUTE carries no inline value for them.
	longData [][]byte

	// longDataErr is set when a parameter's long data exceeds
	// MaxAllowedPacket. As in MySQL, every COM_STMT_EXECUTE then fails with it
	// until COM_STMT_RESET.
	longDataErr error

	// cursor holds the result set of an execution that asked for a read-only
	// cursor. COM_STMT_FETCH sends its rows in batches and drains RowDatas.
	cursor *mysql.Resultset

	// PreparedStmt contains common fields shared with client.Stmt for proxy passthrough
	stmt.PreparedStmt
}

func (s *Stmt) Rest(params int, columns int, context any) {
	s.Params = params
	s.Columns = columns
	s.Context = context
	s.ResetParams()
}

func (s *Stmt) ResetParams() {
	s.Args = make([]any, s.Params)
	s.longData = nil
}

// cursorsEnabled reports whether cursors are enabled; true without a Server.
func (c *Conn) cursorsEnabled() bool {
	return c.serverConf == nil || c.serverConf.CursorsEnabled()
}

// maxAllowedPacket is the limit the connection's packet.Conn enforces, so long
// data and inbound packets share one value. Without a packet.Conn it is the
// server's MaxAllowedPacket, and 0 (unlimited) without a Server either.
func (c *Conn) maxAllowedPacket() int {
	if c.Conn != nil {
		return c.MaxAllowedPacket
	}
	if c.serverConf != nil {
		return c.serverConf.MaxAllowedPacket
	}
	return 0
}

func (c *Conn) writePrepare(s *Stmt) error {
	data := make([]byte, 4, 128)

	// status ok
	data = append(data, 0)
	// stmt id
	data = append(data, mysql.Uint32ToBytes(s.ID)...)
	// number columns
	data = append(data, mysql.Uint16ToBytes(uint16(s.Columns))...)
	// number params
	data = append(data, mysql.Uint16ToBytes(uint16(s.Params))...)
	// filter [00]
	data = append(data, 0)
	// warning count
	data = append(data, 0, 0)

	if err := c.WritePacket(data); err != nil {
		return err
	}

	if s.Params > 0 {
		for i := 0; i < s.Params; i++ {
			data = data[0:4]
			if s.RawParamFields != nil && i < len(s.RawParamFields) {
				data = append(data, s.RawParamFields[i]...)
			} else {
				data = append(data, paramFieldData...)
			}

			if err := c.WritePacket(data); err != nil {
				return errors.Trace(err)
			}
		}

		// with CLIENT_DEPRECATE_EOF the parameter definitions have no
		// trailing EOF separator
		if !c.deprecateEOF() {
			if err := c.writeEOF(); err != nil {
				return err
			}
		}
	}

	if s.Columns > 0 {
		for i := 0; i < s.Columns; i++ {
			data = data[0:4]
			if s.RawColumnFields != nil && i < len(s.RawColumnFields) {
				data = append(data, s.RawColumnFields[i]...)
			} else {
				data = append(data, columnFieldData...)
			}

			if err := c.WritePacket(data); err != nil {
				return errors.Trace(err)
			}
		}

		// with CLIENT_DEPRECATE_EOF the column definitions have no trailing
		// EOF separator
		if !c.deprecateEOF() {
			if err := c.writeEOF(); err != nil {
				return err
			}
		}
	}
	return nil
}

func (c *Conn) handleStmtExecute(data []byte) (any, error) {
	if len(data) < 9 {
		return nil, errMalformedPacket
	}

	pos := 0
	id := binary.LittleEndian.Uint32(data[0:4])
	pos += 4

	s, ok := c.stmts[id]
	if !ok {
		return nil, mysql.NewDefaultError(mysql.ER_UNKNOWN_STMT_HANDLER, 5,
			strconv.FormatUint(uint64(id), 10), "stmt_execute")
	}

	// Long data and bound values are consumed by this execution whatever its
	// outcome, including a rejected flag, as in MySQL; the bound types
	// persist.
	defer s.ResetParams()

	if s.longDataErr != nil {
		return nil, s.longDataErr
	}

	flag := data[pos]
	pos++
	// Supported types:
	// - CURSOR_TYPE_NO_CURSOR
	// - CURSOR_TYPE_READ_ONLY
	// - PARAMETER_COUNT_AVAILABLE

	// Make sure the first 4 bits are 0.
	if flag>>4 != 0 {
		return nil, mysql.NewError(mysql.ER_UNKNOWN_ERROR, fmt.Sprintf("unsupported flags 0x%x", flag))
	}

	// Test for unsupported flags in the remaining 4 bits.
	if flag&mysql.CURSOR_TYPE_FOR_UPDATE > 0 {
		return nil, mysql.NewError(mysql.ER_UNKNOWN_ERROR, "unsupported flag CURSOR_TYPE_FOR_UPDATE")
	}
	if flag&mysql.CURSOR_TYPE_SCROLLABLE > 0 {
		return nil, mysql.NewError(mysql.ER_UNKNOWN_ERROR, "unsupported flag CURSOR_TYPE_SCROLLABLE")
	}

	// skip iteration-count, always 1
	pos += 4

	paramNum := s.Params

	if paramNum > 0 {
		nullBitmapLen := (s.Params + 7) >> 3
		if len(data) < (pos + nullBitmapLen + 1) {
			return nil, errMalformedPacket
		}
		nullBitmaps := data[pos : pos+nullBitmapLen]
		pos += nullBitmapLen

		// new-params-bound flag: when 1 the parameter types follow; when 0
		// the client reuses the types it bound last. Parameter values follow
		// either way.
		newParamsBound := data[pos]
		pos++
		if newParamsBound == 1 {
			if len(data) < (pos + (paramNum << 1)) {
				return nil, errMalformedPacket
			}
			// Copied defensively: the types outlive this packet, which belongs
			// to the caller.
			s.paramTypes = append(s.paramTypes[:0], data[pos:pos+(paramNum<<1)]...)
			pos += paramNum << 1
		}

		if err := c.bindStmtArgs(s, nullBitmaps, s.paramTypes, data[pos:]); err != nil {
			return nil, errors.Trace(err)
		}
	}

	// An execution closes the cursor a previous one left open, whether or not
	// this one succeeds: a stale cursor would answer the next fetch with the
	// previous execution's rows.
	c.resetCursor(s)

	var r *mysql.Result
	var err error
	if r, err = c.h.HandleStmtExecute(s.Context, s.Query, s.Args); err != nil {
		return nil, errors.Trace(err)
	}

	// Streaming results, and all results when cursors are disabled, go inline.
	if flag&mysql.CURSOR_TYPE_READ_ONLY == 0 || !c.cursorsEnabled() || r == nil || !r.HasResultset() || r.IsStreaming() {
		return r, nil
	}

	// MySQL answers a cursor execution with the column definitions only; the
	// rows are served by COM_STMT_FETCH, which reads them from s.cursor.
	s.cursor = r.Resultset
	c.SetStatus(mysql.SERVER_STATUS_CURSOR_EXISTS)

	return cursorResult{r.Resultset}, nil
}

// handleStmtFetch serves COM_STMT_FETCH, which asks for the next num_rows rows
// of the cursor opened by COM_STMT_EXECUTE.
func (c *Conn) handleStmtFetch(data []byte) (any, error) {
	if len(data) < 8 {
		return nil, errMalformedPacket
	}

	id := binary.LittleEndian.Uint32(data[0:4])
	numRows := binary.LittleEndian.Uint32(data[4:8])

	s, ok := c.stmts[id]
	if !ok {
		return nil, mysql.NewDefaultError(mysql.ER_UNKNOWN_STMT_HANDLER, 5,
			strconv.FormatUint(uint64(id), 10), "stmt_fetch")
	}

	if s.cursor == nil {
		return nil, mysql.NewDefaultError(mysql.ER_STMT_HAS_NO_OPEN_CURSOR, id)
	}

	// A count larger than what is left serves the rest. Zero is a request for
	// no rows: the batch comes back empty and the cursor stays open, the same
	// answer MySQL gives.
	if n := uint64(len(s.cursor.RowDatas)); uint64(numRows) > n {
		numRows = uint32(n)
	}

	rows := s.cursor.RowDatas[:numRows]
	s.cursor.RowDatas = s.cursor.RowDatas[numRows:]

	// dispatch clears the cursor flags before every command, so the batch that
	// keeps the cursor open has to say so again.
	if len(s.cursor.RowDatas) == 0 {
		s.cursor = nil
		c.SetStatus(mysql.SERVER_STATUS_LAST_ROW_SEND)
	} else {
		c.SetStatus(mysql.SERVER_STATUS_CURSOR_EXISTS)
	}

	return cursorRows(rows), nil
}

// resetCursor closes the cursor of s, if any, and clears its status flags.
func (c *Conn) resetCursor(s *Stmt) {
	s.cursor = nil
	c.UnsetStatus(mysql.SERVER_STATUS_CURSOR_EXISTS)
	c.UnsetStatus(mysql.SERVER_STATUS_LAST_ROW_SEND)
}

func (c *Conn) bindStmtArgs(s *Stmt, nullBitmap, paramTypes, paramValues []byte) error {
	args := s.Args

	// Every param should have a type-and-flag of 2 bytes
	// 0xfe80 == Type 0xfe and Flag 0x80
	// The flag only has one bit and that indicates if it is unsigned or not.
	// Types are 1 byte, but might grow into the 7 unused bits in the future.
	// paramTypes is nil when the client has never bound types; that is only
	// valid while every parameter is NULL, as in MySQL.
	if paramTypes != nil && len(paramTypes)/2 != s.Params {
		return errMalformedPacket
	}

	pos := 0

	var v []byte
	var n int
	var isNull bool
	var err error

	for i := 0; i < s.Params; i++ {
		// A parameter whose value arrived through COM_STMT_SEND_LONG_DATA has
		// no value in this packet, and its NULL bit is ignored, as in MySQL.
		if i < len(s.longData) && s.longData[i] != nil {
			// MySQL: ER_MALFORMED_PACKET when the value's type is unknowable,
			// or is not a string or blob type.
			if paramTypes == nil || !isLongDataType(paramTypes[i<<1]) {
				return errMalformedPacket
			}
			args[i] = mysql.TypedBytes{Type: paramTypes[i<<1], Bytes: s.longData[i]}
			continue
		}

		if nullBitmap[i>>3]&(1<<(uint(i)%8)) > 0 {
			args[i] = nil
			continue
		}

		if paramTypes == nil {
			// MySQL: ER_WRONG_ARGUMENTS, a value with no type to decode it by.
			return mysql.NewDefaultError(mysql.ER_WRONG_ARGUMENTS, "mysqld_stmt_execute")
		}
		tp := paramTypes[i<<1]
		isUnsigned := (paramTypes[(i<<1)+1] & mysql.PARAM_UNSIGNED) > 0

		switch tp {
		case mysql.MYSQL_TYPE_NULL:
			args[i] = nil
			continue

		case mysql.MYSQL_TYPE_TINY:
			if len(paramValues) < (pos + 1) {
				return errMalformedPacket
			}

			if isUnsigned {
				args[i] = paramValues[pos]
			} else {
				args[i] = int8(paramValues[pos])
			}

			pos++
			continue

		case mysql.MYSQL_TYPE_SHORT, mysql.MYSQL_TYPE_YEAR:
			if len(paramValues) < (pos + 2) {
				return errMalformedPacket
			}

			if isUnsigned {
				args[i] = binary.LittleEndian.Uint16(paramValues[pos : pos+2])
			} else {
				args[i] = int16(binary.LittleEndian.Uint16(paramValues[pos : pos+2]))
			}
			pos += 2
			continue

		case mysql.MYSQL_TYPE_INT24, mysql.MYSQL_TYPE_LONG:
			if len(paramValues) < (pos + 4) {
				return errMalformedPacket
			}

			if isUnsigned {
				args[i] = binary.LittleEndian.Uint32(paramValues[pos : pos+4])
			} else {
				args[i] = int32(binary.LittleEndian.Uint32(paramValues[pos : pos+4]))
			}
			pos += 4
			continue

		case mysql.MYSQL_TYPE_LONGLONG:
			if len(paramValues) < (pos + 8) {
				return errMalformedPacket
			}

			if isUnsigned {
				args[i] = binary.LittleEndian.Uint64(paramValues[pos : pos+8])
			} else {
				args[i] = int64(binary.LittleEndian.Uint64(paramValues[pos : pos+8]))
			}
			pos += 8
			continue

		case mysql.MYSQL_TYPE_FLOAT:
			if len(paramValues) < (pos + 4) {
				return errMalformedPacket
			}

			args[i] = math.Float32frombits(binary.LittleEndian.Uint32(paramValues[pos : pos+4]))
			pos += 4
			continue

		case mysql.MYSQL_TYPE_DOUBLE:
			if len(paramValues) < (pos + 8) {
				return errMalformedPacket
			}

			args[i] = math.Float64frombits(binary.LittleEndian.Uint64(paramValues[pos : pos+8]))
			pos += 8
			continue

		case mysql.MYSQL_TYPE_DECIMAL, mysql.MYSQL_TYPE_NEWDECIMAL, mysql.MYSQL_TYPE_VARCHAR, mysql.MYSQL_TYPE_BIT,
			mysql.MYSQL_TYPE_ENUM, mysql.MYSQL_TYPE_SET, mysql.MYSQL_TYPE_TINY_BLOB, mysql.MYSQL_TYPE_MEDIUM_BLOB,
			mysql.MYSQL_TYPE_LONG_BLOB, mysql.MYSQL_TYPE_BLOB, mysql.MYSQL_TYPE_VAR_STRING, mysql.MYSQL_TYPE_STRING,
			mysql.MYSQL_TYPE_GEOMETRY, mysql.MYSQL_TYPE_VECTOR, mysql.MYSQL_TYPE_JSON,
			mysql.MYSQL_TYPE_DATE, mysql.MYSQL_TYPE_NEWDATE,
			mysql.MYSQL_TYPE_TIMESTAMP, mysql.MYSQL_TYPE_DATETIME, mysql.MYSQL_TYPE_TIME:
			if !lengthEncodedIntComplete(paramValues[pos:]) {
				return errMalformedPacket
			}

			v, isNull, n, err = mysql.LengthEncodedString(paramValues[pos:])
			pos += n
			if err != nil {
				return errMalformedPacket
			}

			if !isNull {
				args[i] = mysql.TypedBytes{Type: tp, Bytes: v}
				continue
			}
			args[i] = nil
			continue
		default:
			// MySQL: ER_WRONG_ARGUMENTS for a type it does not know.
			return mysql.NewDefaultError(mysql.ER_WRONG_ARGUMENTS, "mysqld_stmt_execute")
		}
	}
	return nil
}

// stmt send long data command has no response
func (c *Conn) handleStmtSendLongData(data []byte) error {
	if len(data) < 6 {
		return nil
	}

	id := binary.LittleEndian.Uint32(data[0:4])

	s, ok := c.stmts[id]
	if !ok {
		return nil
	}

	paramID := binary.LittleEndian.Uint16(data[4:6])
	if paramID >= uint16(s.Params) || s.longDataErr != nil {
		return nil
	}

	if s.longData == nil {
		s.longData = make([][]byte, s.Params)
	}
	// MySQL bounds each parameter's long data by max_allowed_packet; past it
	// the long data is discarded and the error waits for COM_STMT_EXECUTE.
	if limit := c.maxAllowedPacket(); limit > 0 && len(data)-6 > limit-len(s.longData[paramID]) {
		s.ResetParams()
		s.longDataErr = mysql.NewError(mysql.ER_UNKNOWN_ERROR,
			"Parameter of prepared statement which is set through mysql_send_long_data() is longer than 'max_allowed_packet' bytes")
		return nil
	}
	// append copies defensively: the value outlives this packet, which
	// belongs to the caller. A non-nil empty slice still marks the parameter
	// as sent through long data.
	if s.longData[paramID] == nil {
		s.longData[paramID] = make([]byte, 0, len(data)-6)
	}
	s.longData[paramID] = append(s.longData[paramID], data[6:]...)

	return nil
}

func (c *Conn) handleStmtReset(data []byte) (*mysql.Result, error) {
	if len(data) < 4 {
		return nil, errMalformedPacket
	}

	id := binary.LittleEndian.Uint32(data[0:4])

	s, ok := c.stmts[id]
	if !ok {
		return nil, mysql.NewDefaultError(mysql.ER_UNKNOWN_STMT_HANDLER, 5,
			strconv.FormatUint(uint64(id), 10), "stmt_reset")
	}

	s.ResetParams()
	s.longDataErr = nil
	c.resetCursor(s)

	return mysql.NewResultReserveResultset(0), nil
}

// stmt close command has no response
func (c *Conn) handleStmtClose(data []byte) error {
	if len(data) < 4 {
		return nil
	}

	id := binary.LittleEndian.Uint32(data[0:4])

	stmt, ok := c.stmts[id]
	if !ok {
		return nil
	}

	if err := c.h.HandleStmtClose(stmt.Context); err != nil {
		return err
	}

	c.resetCursor(stmt)
	delete(c.stmts, id)

	return nil
}

// ResetStmts deallocates every prepared statement on the connection, calling
// HandleStmtClose for each, as MySQL does on COM_RESET_CONNECTION and
// COM_CHANGE_USER. A handler that implements COM_RESET_CONNECTION through
// HandleOtherCommand calls it so that statement IDs the client no longer
// holds stop resolving. Every statement is removed even if HandleStmtClose
// fails; the errors are joined.
func (c *Conn) ResetStmts() error {
	var errs []error
	for id, st := range c.stmts {
		if err := c.h.HandleStmtClose(st.Context); err != nil {
			errs = append(errs, err)
		}
		c.resetCursor(st)
		delete(c.stmts, id)
	}
	return stderrors.Join(errs...)
}

// isLongDataType reports whether MySQL accepts COM_STMT_SEND_LONG_DATA for a
// parameter of type tp: only the string and blob types.
func isLongDataType(tp byte) bool {
	switch tp {
	case mysql.MYSQL_TYPE_TINY_BLOB, mysql.MYSQL_TYPE_MEDIUM_BLOB, mysql.MYSQL_TYPE_LONG_BLOB,
		mysql.MYSQL_TYPE_BLOB, mysql.MYSQL_TYPE_VAR_STRING, mysql.MYSQL_TYPE_STRING:
		return true
	}
	return false
}
