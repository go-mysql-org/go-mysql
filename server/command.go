package server

import (
	"bytes"
	"errors"
	"fmt"
	"log"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/packet"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-mysql-org/go-mysql/stmt"
	"github.com/go-mysql-org/go-mysql/utils"
)

// Handler is what a server needs to implement the client-server protocol
type Handler interface {
	// handle COM_INIT_DB command, you can check whether the dbName is valid, or other.
	// It also handles the database the client names in the handshake response: that one is
	// selected once the client is authenticated, before OnAuthSuccess, and only if the name is not empty.
	UseDB(dbName string) error
	// handle COM_QUERY command, like SELECT, INSERT, UPDATE, etc...
	// If Result has a Resultset (SELECT, SHOW, etc...), we will send this as the response, otherwise, we will send Result
	HandleQuery(query string) (*mysql.Result, error)
	// handle COM_FILED_LIST command
	HandleFieldList(table string, fieldWildcard string) ([]*mysql.Field, error)
	// handle COM_STMT_PREPARE, params is the param number for this statement, columns is the column number
	// context will be used later for statement execute
	HandleStmtPrepare(query string) (params int, columns int, context any, err error)
	// handle COM_STMT_EXECUTE, context is the previous one set in prepare
	// query is the statement prepare query, and args is the params for this statement
	HandleStmtExecute(context any, query string, args []any) (*mysql.Result, error)
	// handle COM_STMT_CLOSE, context is the previous one set in prepare
	// this handler has no response
	HandleStmtClose(context any) error
	// handle any other command that is not currently handled by the library,
	// default implementation for this method will return an ER_UNKNOWN_ERROR
	HandleOtherCommand(cmd byte, data []byte) error
}

// MultiResultHandler is implemented by a Handler that answers one COM_QUERY
// with several results, e.g. for CLIENT_MULTI_STATEMENTS. Every COM_QUERY,
// including a single statement, then goes to HandleMultiQuery; HandleQuery is
// not called.
type MultiResultHandler interface {
	// HandleMultiQuery passes every result but the last to more, which writes
	// it with SERVER_MORE_RESULTS_EXISTS, and returns the last result or an
	// error, as HandleQuery does. Set the status flags and warnings for each
	// result before passing it to more. If more returns an error, return at once.
	HandleMultiQuery(query string, more func(*mysql.Result) error) (*mysql.Result, error)
}

// ReplicationHandler is for handlers that want to implement the replication protocol
type ReplicationHandler interface {
	// handle Replication command
	HandleRegisterSlave(data []byte) error
	HandleBinlogDump(pos mysql.Position) (*replication.BinlogStreamer, error)
	HandleBinlogDumpGTID(gtidSet *mysql.MysqlGTIDSet) (*replication.BinlogStreamer, error)
}

// HandleCommand is handling commands received by the server
// https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_command_phase.html
func (c *Conn) HandleCommand() error {
	if c.Conn == nil {
		return fmt.Errorf("connection closed")
	}

	data, err := c.ReadPacket()
	if err != nil {
		// As MySQL does: report the oversized command, then close, since the
		// undrained payload leaves the stream desynced anyway.
		if errors.Is(err, packet.ErrPacketTooLarge) {
			if writeErr := c.writeError(mysql.NewDefaultError(mysql.ER_NET_PACKET_TOO_LARGE)); writeErr == nil {
				_ = c.Flush()
			}
		}
		c.Close()
		c.Conn = nil
		return err
	}

	v := c.dispatch(data)

	err = c.WriteValue(v)
	if err == nil && c.Conn != nil {
		// Push the buffered response out before blocking on the next command.
		err = c.Flush()
	}

	if c.Conn != nil {
		c.ResetSequence()
	}

	if err != nil {
		c.Close()
		c.Conn = nil
	}
	return err
}

func (c *Conn) dispatch(data []byte) any {
	// Cursor flags describe the response to the command being handled. They
	// live on the connection, so they are cleared here rather than left for
	// whatever the next unrelated OK or EOF packet happens to report.
	c.UnsetStatus(mysql.SERVER_STATUS_CURSOR_EXISTS)
	c.UnsetStatus(mysql.SERVER_STATUS_LAST_ROW_SEND)

	if len(data) == 0 {
		// MySQL reads an empty packet as COM_SLEEP, which it rejects as an
		// unknown command.
		return mysql.NewDefaultError(mysql.ER_UNKNOWN_COM_ERROR)
	}
	cmd := data[0]
	data = data[1:]

	switch cmd {
	case mysql.COM_QUIT:
		c.Close()
		c.Conn = nil
		return noResponse{}
	case mysql.COM_QUERY:
		if h, ok := c.h.(MultiResultHandler); ok {
			return c.handleMultiQuery(h, utils.ByteSliceToString(data))
		}
		r, err := c.h.HandleQuery(utils.ByteSliceToString(data))
		if err != nil {
			return err
		}
		return r
	case mysql.COM_PING:
		return nil
	case mysql.COM_INIT_DB:
		if err := c.h.UseDB(utils.ByteSliceToString(data)); err != nil {
			return err
		}
		return nil
	case mysql.COM_CHANGE_USER:
		if h, ok := c.h.(ChangeUserHandler); ok {
			return c.handleChangeUser(h, data)
		}
		return c.h.HandleOtherCommand(cmd, data)
	case mysql.COM_FIELD_LIST:
		before, after, _ := bytes.Cut(data, []byte{0x00})
		table := utils.ByteSliceToString(before)
		wildcard := utils.ByteSliceToString(after)

		fs, err := c.h.HandleFieldList(table, wildcard)
		if err != nil {
			return err
		}
		return fs
	case mysql.COM_STMT_PREPARE:
		c.stmtID++
		st := new(Stmt)
		st.ID = c.stmtID
		st.Query = utils.ByteSliceToString(data)
		var err error
		if st.Params, st.Columns, st.Context, err = c.h.HandleStmtPrepare(st.Query); err != nil {
			return err
		}
		if provider, ok := st.Context.(*stmt.PreparedStmt); ok {
			st.RawParamFields = provider.RawParamFields
			st.RawColumnFields = provider.RawColumnFields
		}
		st.ResetParams()
		c.stmts[c.stmtID] = st
		return st
	case mysql.COM_STMT_EXECUTE:
		r, err := c.handleStmtExecute(data)
		if err != nil {
			return err
		}
		return r
	case mysql.COM_STMT_FETCH:
		r, err := c.handleStmtFetch(data)
		if err != nil {
			return err
		}
		return r
	case mysql.COM_STMT_CLOSE:
		if err := c.handleStmtClose(data); err != nil {
			return err
		}
		return noResponse{}
	case mysql.COM_STMT_SEND_LONG_DATA:
		if err := c.handleStmtSendLongData(data); err != nil {
			return err
		}
		return noResponse{}
	case mysql.COM_STMT_RESET:
		r, err := c.handleStmtReset(data)
		if err != nil {
			return err
		}
		return r
	case mysql.COM_SET_OPTION:
		if err := c.h.HandleOtherCommand(cmd, data); err != nil {
			return err
		}

		return eofResponse{}
	case mysql.COM_REGISTER_SLAVE:
		if h, ok := c.h.(ReplicationHandler); ok {
			return h.HandleRegisterSlave(data)
		}
		return c.h.HandleOtherCommand(cmd, data)
	case mysql.COM_BINLOG_DUMP:
		if h, ok := c.h.(ReplicationHandler); ok {
			pos, err := parseBinlogDump(data)
			if err != nil {
				return err
			}
			s, err := h.HandleBinlogDump(pos)
			if err != nil {
				return err
			}
			return s
		}
		return c.h.HandleOtherCommand(cmd, data)
	case mysql.COM_BINLOG_DUMP_GTID:
		if h, ok := c.h.(ReplicationHandler); ok {
			gtidSet, err := parseBinlogDumpGTID(data)
			if err != nil {
				return err
			}
			s, err := h.HandleBinlogDumpGTID(gtidSet)
			if err != nil {
				return err
			}
			return s
		}
		return c.h.HandleOtherCommand(cmd, data)
	default:
		return c.h.HandleOtherCommand(cmd, data)
	}
}

// handleMultiQuery answers a COM_QUERY through h. Results passed to more are
// written at once; the returned result or error ends the response.
func (c *Conn) handleMultiQuery(h MultiResultHandler, query string) any {
	var ended error
	r, err := h.HandleMultiQuery(query, func(r *mysql.Result) error {
		if ended != nil {
			return ended
		}
		ended = c.writeMoreResult(r)
		return ended
	})
	switch {
	case errors.Is(ended, errStreamAnswered):
		return noResponse{}
	case ended != nil:
		return writeFailed{ended}
	case err != nil:
		return err
	}
	return r
}

// EmptyHandler is a mostly empty implementation for demonstration purposes
type EmptyHandler struct{}

// EmptyReplicationHandler is a empty handler that implements the replication protocol
type EmptyReplicationHandler struct {
	EmptyHandler
}

// UseDB is called for COM_INIT_DB
func (h EmptyHandler) UseDB(dbName string) error {
	log.Printf("Received: UseDB %s", dbName)
	return nil
}

// HandleQuery is called for COM_QUERY
func (h EmptyHandler) HandleQuery(query string) (*mysql.Result, error) {
	log.Printf("Received: Query: %s", query)

	// These two queries are implemented for minimal support for MySQL Shell
	if query == `SET NAMES 'utf8mb4';` {
		return nil, nil
	}
	if query == `select concat(@@version, ' ', @@version_comment)` {
		r, err := mysql.BuildSimpleResultset([]string{"concat(@@version, ' ', @@version_comment)"}, [][]any{
			{"8.0.11"},
		}, false)
		if err != nil {
			return nil, err
		}
		return mysql.NewResult(r), nil
	}

	return nil, fmt.Errorf("not supported now")
}

// HandleFieldList is called for COM_FIELD_LIST packets
// Note that COM_FIELD_LIST has been deprecated since MySQL 5.7.11
// https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_com_field_list.html
func (h EmptyHandler) HandleFieldList(table string, fieldWildcard string) ([]*mysql.Field, error) {
	log.Printf("Received: FieldList: table=%s, fieldWildcard:%s", table, fieldWildcard)
	return nil, fmt.Errorf("not supported now")
}

// HandleStmtPrepare is called for COM_STMT_PREPARE
func (h EmptyHandler) HandleStmtPrepare(query string) (int, int, any, error) {
	log.Printf("Received: StmtPrepare: %s", query)
	return 0, 0, nil, fmt.Errorf("not supported now")
}

// 'context' isn't used but replacing it with `_` would remove important information for who
// wants to extend this later.
//revive:disable:unused-parameter

// HandleStmtExecute is called for COM_STMT_EXECUTE
func (h EmptyHandler) HandleStmtExecute(context any, query string, args []any) (*mysql.Result, error) {
	log.Printf("Received: StmtExecute: %s (args: %v)", query, args)
	return nil, fmt.Errorf("not supported now")
}

// HandleStmtClose is called for COM_STMT_CLOSE
func (h EmptyHandler) HandleStmtClose(context any) error {
	log.Println("Received: StmtClose")
	return nil
}

//revive:enable:unused-parameter

// HandleRegisterSlave is called for COM_REGISTER_SLAVE
func (h EmptyReplicationHandler) HandleRegisterSlave(data []byte) error {
	log.Printf("Received: RegisterSlave: %x", data)
	return fmt.Errorf("not supported now")
}

// HandleBinlogDump is called for COM_BINLOG_DUMP (non-GTID)
func (h EmptyReplicationHandler) HandleBinlogDump(pos mysql.Position) (*replication.BinlogStreamer, error) {
	log.Printf("Received: BinlogDump: pos=%s", pos.String())
	return nil, fmt.Errorf("not supported now")
}

// HandleBinlogDumpGTID is called for COM_BINLOG_DUMP_GTID
func (h EmptyReplicationHandler) HandleBinlogDumpGTID(gtidSet *mysql.MysqlGTIDSet) (*replication.BinlogStreamer, error) {
	log.Printf("Received: BinlogDumpGTID: gtidSet=%s", gtidSet.String())
	return nil, fmt.Errorf("not supported now")
}

// HandleOtherCommand is called for commands not handled elsewhere
func (h EmptyHandler) HandleOtherCommand(cmd byte, data []byte) error {
	log.Printf("Received: OtherCommand: cmd=%x, data=%x", cmd, data)
	return mysql.NewError(
		mysql.ER_UNKNOWN_ERROR,
		fmt.Sprintf("command %d is not supported now", cmd),
	)
}
