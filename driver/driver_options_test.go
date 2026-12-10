package driver

import (
	"context"
	"database/sql"
	sqlDriver "database/sql/driver"
	"fmt"
	"math"
	"net"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/errors"
	"github.com/stretchr/testify/require"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
)

var _ server.Handler = &mockHandler{}

type testServer struct {
	*server.Server

	listener net.Listener
	handler  *mockHandler
}

type mockHandler struct {
	// the number of times a query executed
	queryCount atomic.Int32
	modifier   *sync.WaitGroup
}

func TestDriverOptions_SetRetriesOn(t *testing.T) {
	srv := createMockServer(t)
	defer srv.Stop()
	var wg sync.WaitGroup
	srv.handler.modifier = &wg
	wg.Add(3)

	conn, err := sql.Open("mysql", "root@127.0.0.1:3307/test?readTimeout=100ms")
	defer func() {
		_ = conn.Close()
	}()
	require.NoError(t, err)

	rows, err := conn.QueryContext(context.TODO(), "select * from slow;")
	require.Nil(t, rows)

	// we want to get a golang database/sql/driver ErrBadConn
	require.ErrorIs(t, err, sqlDriver.ErrBadConn)

	wg.Wait()
	// here we issue assert that even though we only issued 1 query, that the retries
	// remained on and there were 3 calls to the DB.
	require.EqualValues(t, 3, srv.handler.queryCount.Load())
}

func TestDriverOptions_SetRetriesOff(t *testing.T) {
	srv := createMockServer(t)
	defer srv.Stop()
	var wg sync.WaitGroup
	srv.handler.modifier = &wg
	wg.Add(1)

	conn, err := sql.Open("mysql", "root@127.0.0.1:3307/test?readTimeout=100ms&retries=off")
	defer func() {
		_ = conn.Close()
	}()
	require.NoError(t, err)

	rows, err := conn.QueryContext(context.TODO(), "select * from slow;")
	require.Nil(t, rows)
	// we want the native error from this driver implementation
	require.ErrorIs(t, err, mysql.ErrBadConn)

	wg.Wait()
	// here we issue assert that even though we only issued 1 query, that the retries
	// remained on and there were 3 calls to the DB.
	require.EqualValues(t, 1, srv.handler.queryCount.Load())
}

func TestDriverOptions_SetCollation(t *testing.T) {
	c := &client.Conn{}
	err := CollationOption(c, "latin2_bin")
	require.NoError(t, err)
	require.Equal(t, "latin2_bin", c.GetCollation())
}

func TestDriverOptions_SetCompression(t *testing.T) {
	var err error
	c := &client.Conn{}
	err = CompressOption(c, "zlib")
	require.NoError(t, err)
	require.True(t, c.HasCapability(mysql.CLIENT_COMPRESS))

	err = CompressOption(c, "zstd")
	require.NoError(t, err)
	require.True(t, c.HasCapability(mysql.CLIENT_ZSTD_COMPRESSION_ALGORITHM))

	err = CompressOption(c, "uncompressed")
	require.NoError(t, err)
	require.False(t, c.HasCapability(mysql.CLIENT_COMPRESS))
	require.False(t, c.HasCapability(mysql.CLIENT_ZSTD_COMPRESSION_ALGORITHM))

	require.Error(t, CompressOption(c, "foo"))
}

func TestDriverOptions_ConnectTimeout(t *testing.T) {
	srv := createMockServer(t)
	defer srv.Stop()

	conn, err := sql.Open("mysql", "root@127.0.0.1:3307/test?timeout=1s")
	defer func() {
		_ = conn.Close()
	}()
	require.NoError(t, err)

	rows, err := conn.QueryContext(context.TODO(), "select * from table;")
	require.NotNil(t, rows)
	require.NoError(t, err)

	conn.Close()
}

func TestDriverOptions_BufferSize(t *testing.T) {
	srv := createMockServer(t)
	defer srv.Stop()

	SetDSNOptions(map[string]DriverOption{
		"bufferSize": func(c *client.Conn, value string) error {
			var err error
			c.BufferSize, err = strconv.Atoi(value)
			return err
		},
	})

	conn, err := sql.Open("mysql", "root@127.0.0.1:3307/test?bufferSize=4096")
	defer func() {
		_ = conn.Close()
	}()
	require.NoError(t, err)

	rows, err := conn.QueryContext(context.TODO(), "select * from table;")
	require.NotNil(t, rows)
	require.NoError(t, err)

	conn.Close()
}

func TestDriverOptions_ReadTimeout(t *testing.T) {
	srv := createMockServer(t)
	defer srv.Stop()

	conn, err := sql.Open("mysql", "root@127.0.0.1:3307/test?readTimeout=100ms")
	defer func() {
		_ = conn.Close()
	}()
	require.NoError(t, err)

	rows, err := conn.QueryContext(context.TODO(), "select * from slow;")
	require.Nil(t, rows)
	require.Error(t, err)

	rows, err = conn.QueryContext(context.TODO(), "select * from fast;")
	require.NotNil(t, rows)
	require.NoError(t, err)

	conn.Close()
}

// TestDriverOptions_ContextCancelDuringQuery cancels a statement while its
// response is pending. The context watcher must interrupt the in-flight I/O
// without mutating packet state owned by the active operation; run with -race.
func TestDriverOptions_ContextCancelDuringQuery(t *testing.T) {
	srv := createMockServer(t)
	defer srv.Stop()

	conn, err := sql.Open("mysql", "root@127.0.0.1:3307/test?retries=off")
	require.NoError(t, err)
	defer func() {
		_ = conn.Close()
	}()

	const slowWithArg = "select a, b from slow where a = ?"
	for _, tc := range []struct {
		name  string
		query func(ctx context.Context) (*sql.Rows, error)
	}{
		{
			// (*Conn).QueryContext without arguments: text protocol.
			name: "text protocol",
			query: func(ctx context.Context) (*sql.Rows, error) {
				return conn.QueryContext(ctx, "select * from slow;")
			},
		},
		{
			// (*Conn).QueryContext with arguments: client.Conn.Execute runs an
			// internal prepare/execute/close.
			name: "query with args",
			query: func(ctx context.Context) (*sql.Rows, error) {
				return conn.QueryContext(ctx, slowWithArg, 1)
			},
		},
		{
			// PrepareContext followed by (*stmt).QueryContext.
			name: "prepared statement",
			query: func(ctx context.Context) (*sql.Rows, error) {
				stmt, err := conn.PrepareContext(ctx, slowWithArg)
				if err != nil {
					return nil, err
				}
				defer stmt.Close()
				return stmt.QueryContext(ctx, 1)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()

			start := time.Now()
			rows, err := tc.query(ctx)
			require.Nil(t, rows)
			require.Error(t, err)
			// The mock server delays "slow" responses by one second.
			require.Less(t, time.Since(start), 900*time.Millisecond)

			// The pool must discard the interrupted connection and serve the next query.
			rows, err = conn.QueryContext(context.Background(), "select * from fast;")
			require.NoError(t, err)
			require.NoError(t, rows.Close())
		})
	}
}

func TestDriverOptions_writeTimeout(t *testing.T) {
	srv := createMockServer(t)
	defer srv.Stop()

	// use a writeTimeout that will fail parsing by ParseDuration resulting
	// in a conn open error. The Open() won't fail until the ExecContext()
	// call though, because that's when golang database/sql package will open
	// the actual connection.
	conn, err := sql.Open("mysql", "root@127.0.0.1:3307/test?writeTimeout=10")
	require.NoError(t, err)
	require.NotNil(t, conn)

	// here we should fail because of the missing time unit in the duration.
	result, err := conn.ExecContext(context.TODO(), "select 1;")
	require.Contains(t, err.Error(), "missing unit in duration")
	require.Error(t, err)
	require.Nil(t, result)
	require.NoError(t, conn.Close())

	// use an almost zero (1ns) writeTimeout to ensure the insert statement
	// can't write before the timeout. Just want to make sure ExecContext()
	// will throw an error.
	conn, err = sql.Open("mysql", "root@127.0.0.1:3307/test?writeTimeout=1ns")
	defer func() {
		_ = conn.Close()
	}()
	require.NoError(t, err)

	// ExecContext() should fail due to the write timeout of 1ns
	result, err = conn.ExecContext(context.TODO(), "insert into slow(a,b) values(1,2);")
	require.Error(t, err)
	require.Contains(t, err.Error(), "i/o timeout")
	require.Nil(t, result)

	conn.Close()
}

func TestDriverOptions_namedValueChecker(t *testing.T) {
	AddNamedValueChecker(func(nv *sqlDriver.NamedValue) error {
		rv := reflect.ValueOf(nv.Value)
		if rv.Kind() != reflect.Uint64 {
			// fallback to the default value converter when the value is not a uint64
			return sqlDriver.ErrSkip
		}

		return nil
	})

	srv := createMockServer(t)
	defer srv.Stop()
	conn, err := sql.Open("mysql", "root@127.0.0.1:3307/test?writeTimeout=1s")
	defer func() {
		_ = conn.Close()
	}()
	require.NoError(t, err)
	defer conn.Close()

	// the NamedValueChecker will return ErrSkip for types that are NOT uint64, so make
	// sure those make it to the server ok first.
	int32Stmt, err := conn.Prepare("select ?")
	require.NoError(t, err)
	defer int32Stmt.Close()
	r1, err := int32Stmt.Query(math.MaxInt32)
	require.NoError(t, err)
	require.NotNil(t, r1)

	var i32 int32
	require.True(t, r1.Next())
	require.NoError(t, r1.Scan(&i32))
	require.True(t, math.MaxInt32 == i32)

	// Now make sure that the uint64 makes it to the server as well, this case will be handled
	// by the NamedValueChecker (i.e. it will not return ErrSkip)
	stmt, err := conn.Prepare("select a, b from fast where uint64 = ?")
	require.NoError(t, err)
	defer stmt.Close()

	var val uint64 = math.MaxUint64
	result, err := stmt.Query(val)
	require.NoError(t, err)
	require.NotNil(t, result)

	var a uint64
	var b string
	require.True(t, result.Next())
	require.NoError(t, result.Scan(&a, &b))
	require.True(t, math.MaxUint64 == a)
}

func createMockServer(t *testing.T) *testServer {
	authHandler := server.NewInMemoryAuthenticationHandler()
	require.NoError(t, authHandler.AddUser(*testUser, *testPassword))
	defaultServer := server.NewDefaultServer()

	l, err := net.Listen("tcp", "127.0.0.1:3307")
	require.NoError(t, err)

	handler := &mockHandler{}

	s := server.NewDefaultServer()

	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}

			go func() {
				co, err := s.NewCustomizedConn(conn, authHandler, handler)
				if err != nil {
					return
				}
				for {
					err = co.HandleCommand()
					if err != nil {
						return
					}
				}
			}()
		}
	}()

	return &testServer{
		Server:   defaultServer,
		listener: l,
		handler:  handler,
	}
}

func (s *testServer) Stop() {
	s.listener.Close()
}

func (h *mockHandler) UseDB(dbName string) error {
	return nil
}

func (h *mockHandler) handleQuery(query string, binary bool, args []any) (*mysql.Result, error) {
	defer func() {
		if h.modifier != nil {
			h.modifier.Done()
		}
	}()

	h.queryCount.Add(1)
	ss := strings.Split(query, " ")
	switch strings.ToLower(ss[0]) {
	case "select":
		var r *mysql.Resultset
		var err error
		// for handle go mysql driver select @@max_allowed_packet
		if strings.Contains(strings.ToLower(query), "max_allowed_packet") {
			r, err = mysql.BuildSimpleResultset([]string{"@@max_allowed_packet"}, [][]any{
				{mysql.MaxPayloadLen},
			}, binary)
		} else {
			if ss[1] == "?" {
				r, err = mysql.BuildSimpleResultset([]string{"a"}, [][]any{
					{args[0].(int64)},
				}, binary)
			} else {
				if strings.Contains(query, "slow") {
					time.Sleep(time.Second)
				}

				var aValue uint64 = 1
				if strings.Contains(query, "uint64") {
					aValue = math.MaxUint64
				}

				r, err = mysql.BuildSimpleResultset([]string{"a", "b"}, [][]any{
					{aValue, "hello world"},
				}, binary)
			}
		}

		if err != nil {
			return nil, errors.Trace(err)
		}
		return &mysql.Result{
			Status:       0,
			Warnings:     0,
			InsertId:     0,
			AffectedRows: 0,
			Resultset:    r,
		}, nil
	case "insert":
		return &mysql.Result{
			Status:       0,
			Warnings:     0,
			InsertId:     1,
			AffectedRows: 0,
			Resultset:    nil,
		}, nil
	default:
		return nil, fmt.Errorf("invalid query %s", query)
	}
}

func (h *mockHandler) HandleQuery(query string) (*mysql.Result, error) {
	return h.handleQuery(query, false, nil)
}

func (h *mockHandler) HandleFieldList(table string, fieldWildcard string) ([]*mysql.Field, error) {
	return nil, nil
}

func (h *mockHandler) HandleStmtPrepare(query string) (params int, columns int, context any, err error) {
	params = 1
	columns = 2
	return params, columns, nil, nil
}

func (h *mockHandler) HandleStmtExecute(context any, query string, args []any) (*mysql.Result, error) {
	if strings.HasPrefix(strings.ToLower(query), "select") {
		return h.handleQuery(query, true, args)
	}

	return &mysql.Result{
		Status:       0,
		Warnings:     0,
		InsertId:     1,
		AffectedRows: 0,
		Resultset:    nil,
	}, nil
}

func (h *mockHandler) HandleStmtClose(context any) error {
	return nil
}

func (h *mockHandler) HandleOtherCommand(cmd byte, data []byte) error {
	return nil
}
