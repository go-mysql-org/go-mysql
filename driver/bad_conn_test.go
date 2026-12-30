package driver

import (
	"context"
	"database/sql"
	sqlDriver "database/sql/driver"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
)

// badConnServer answers SELECT 'x' with x, FAIL with an error and every other
// statement with OK.
type badConnServer struct {
	server.EmptyHandler

	addr string

	mu    sync.Mutex
	conns []net.Conn

	// The reply to a query with the prefix slow waits until release is closed.
	slow    string
	release chan struct{}
}

func newBadConnServer(t *testing.T) *badConnServer {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { l.Close() })

	s := &badConnServer{addr: l.Addr().String(), release: make(chan struct{})}
	srv := server.NewDefaultServer()
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns = append(s.conns, conn)
			s.mu.Unlock()
			go func() {
				co, err := srv.NewConn(conn, "root", "", s)
				for err == nil {
					err = co.HandleCommand()
				}
			}()
		}
	}()
	t.Cleanup(s.closeConns)
	return s
}

// closeConns closes all connections without telling the clients.
func (s *badConnServer) closeConns() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, conn := range s.conns {
		conn.Close()
	}
	s.conns = nil
}

func (s *badConnServer) HandleQuery(query string) (*mysql.Result, error) {
	if s.slow != "" && strings.HasPrefix(query, s.slow) {
		<-s.release
	}
	if query == "FAIL" {
		return nil, mysql.NewDefaultError(mysql.ER_UNKNOWN_ERROR)
	}
	value, ok := strings.CutPrefix(query, "SELECT ")
	if !ok {
		return nil, nil
	}
	rs, err := mysql.BuildSimpleResultset([]string{"v"}, [][]any{{strings.Trim(value, "'")}}, false)
	if err != nil {
		return nil, err
	}
	return mysql.NewResult(rs), nil
}

func (s *badConnServer) HandleStmtPrepare(query string) (int, int, any, error) {
	return strings.Count(query, "?"), 0, nil, nil
}

func (s *badConnServer) HandleStmtExecute(any, string, []any) (*mysql.Result, error) {
	return nil, nil
}

func openConn(t *testing.T, dsn string) *Conn {
	t.Helper()
	c, err := driver{}.Open(dsn)
	require.NoError(t, err)
	t.Cleanup(func() { c.Close() })
	return c.(*Conn)
}

// Whatever call finds out that the connection is bad, the connection has to be
// closed, and database/sql must not put it back into the pool.
func TestBadConnIsInvalidated(t *testing.T) {
	ctx := context.Background()
	s := newBadConnServer(t)
	begin := func(t *testing.T, c *Conn) sqlDriver.Tx {
		tx, err := c.BeginTx(ctx, sqlDriver.TxOptions{})
		require.NoError(t, err)
		return tx
	}
	prepare := func(t *testing.T, c *Conn) *stmt {
		st, err := c.PrepareContext(ctx, "INSERT INTO t VALUES (?)")
		require.NoError(t, err)
		return st.(*stmt)
	}
	values := []sqlDriver.Value{int64(1)}
	named := []sqlDriver.NamedValue{{Ordinal: 1, Value: int64(1)}}

	for _, tc := range []struct {
		name string
		// retried is true if the call returns driver.ErrBadConn with retries=on.
		retried bool
		// prepare returns the call to test on the bad connection.
		prepare func(t *testing.T, c *Conn) func() error
	}{
		{"Prepare", false, func(_ *testing.T, c *Conn) func() error {
			return func() error { _, err := c.Prepare("SELECT 1"); return err }
		}},
		{"PrepareContext", false, func(_ *testing.T, c *Conn) func() error {
			return func() error { _, err := c.PrepareContext(ctx, "SELECT 1"); return err }
		}},
		{"Begin", false, func(_ *testing.T, c *Conn) func() error {
			return func() error { _, err := c.Begin(); return err }
		}},
		{"BeginTx", false, func(_ *testing.T, c *Conn) func() error {
			return func() error { _, err := c.BeginTx(ctx, sqlDriver.TxOptions{}); return err }
		}},
		{"Commit", false, func(t *testing.T, c *Conn) func() error { return begin(t, c).Commit }},
		{"Rollback", false, func(t *testing.T, c *Conn) func() error { return begin(t, c).Rollback }},
		{"Exec", true, func(_ *testing.T, c *Conn) func() error {
			return func() error { _, err := c.Exec("INSERT", nil); return err }
		}},
		{"ExecContext", true, func(_ *testing.T, c *Conn) func() error {
			return func() error { _, err := c.ExecContext(ctx, "INSERT", nil); return err }
		}},
		{"Query", true, func(_ *testing.T, c *Conn) func() error {
			return func() error { _, err := c.Query("SELECT 1", nil); return err }
		}},
		{"QueryContext", true, func(_ *testing.T, c *Conn) func() error {
			return func() error { _, err := c.QueryContext(ctx, "SELECT ?", named); return err }
		}},
		{"stmt.Exec", true, func(t *testing.T, c *Conn) func() error {
			st := prepare(t, c)
			return func() error { _, err := st.Exec(values); return err }
		}},
		{"stmt.ExecContext", true, func(t *testing.T, c *Conn) func() error {
			st := prepare(t, c)
			return func() error { _, err := st.ExecContext(ctx, named); return err }
		}},
		{"stmt.Query", true, func(t *testing.T, c *Conn) func() error {
			st := prepare(t, c)
			return func() error { _, err := st.Query(values); return err }
		}},
		{"stmt.QueryContext", true, func(t *testing.T, c *Conn) func() error {
			st := prepare(t, c)
			return func() error { _, err := st.QueryContext(ctx, named); return err }
		}},
	} {
		for _, retries := range []string{"on", "off"} {
			t.Run(tc.name+"/retries="+retries, func(t *testing.T) {
				c := openConn(t, "root@"+s.addr+"/test?retries="+retries)
				call := tc.prepare(t, c)
				require.True(t, c.IsValid())

				s.closeConns()
				err := call()
				if tc.retried && retries == "on" {
					require.ErrorIs(t, err, sqlDriver.ErrBadConn)
				} else {
					require.ErrorIs(t, err, mysql.ErrBadConn)
				}
				requireInvalidated(t, c)
			})
		}
	}

	t.Run("Ping", func(t *testing.T) {
		c := openConn(t, "root@"+s.addr+"/test")
		s.closeConns()
		require.ErrorIs(t, c.Ping(ctx), sqlDriver.ErrBadConn)
		requireInvalidated(t, c)
	})

	// There is no reply to COM_STMT_CLOSE, only the write can fail.
	t.Run("stmt.Close", func(t *testing.T) {
		c := openConn(t, "root@"+s.addr+"/test")
		st := prepare(t, c)
		require.NoError(t, c.Conn.Conn.Conn.(*net.TCPConn).CloseWrite())
		require.ErrorIs(t, st.Close(), mysql.ErrBadConn)
		requireInvalidated(t, c)
	})
}

func requireInvalidated(t *testing.T, c *Conn) {
	t.Helper()
	require.False(t, c.IsValid())
	require.ErrorIs(t, c.SetDeadline(time.Time{}), net.ErrClosed)
	require.NoError(t, c.Close())
}

// An error from the server says nothing about the connection.
func TestServerErrorKeepsConn(t *testing.T) {
	s := newBadConnServer(t)
	c := openConn(t, "root@"+s.addr+"/test")
	_, err := c.Exec("FAIL", nil)
	var myErr *mysql.MyError
	require.ErrorAs(t, err, &myErr)
	require.True(t, c.IsValid())
	require.NoError(t, c.Ping(context.Background()))
}

// A bad connection stays bad, whatever the next calls return.
func TestBadConnStaysInvalid(t *testing.T) {
	s := newBadConnServer(t)
	c := openConn(t, "root@"+s.addr+"/test?retries=off")
	st, err := c.Prepare("INSERT INTO t VALUES (?)")
	require.NoError(t, err)

	s.closeConns()
	_, err = c.Exec("INSERT", nil)
	require.ErrorIs(t, err, mysql.ErrBadConn)

	_, err = st.(*stmt).Exec(nil)
	require.ErrorContains(t, err, "argument mismatch")
	require.False(t, c.IsValid())

	// The statement is gone with the connection, so this is not an error.
	require.NoError(t, st.Close())
}

// The context can end after the reply was read. The connection is closed then,
// although the call itself succeeds.
func TestContextDoneInvalidatesConn(t *testing.T) {
	s := newBadConnServer(t)
	c := openConn(t, "root@"+s.addr+"/test")

	ctx, cancel := context.WithCancel(context.Background())
	stop := c.watchCtx(ctx)
	require.NoError(t, c.Conn.Ping())
	require.True(t, c.IsValid())
	cancel()
	require.Eventually(t, func() bool { return !c.IsValid() }, 5*time.Second, time.Millisecond)
	stop()
	requireInvalidated(t, c)
}

// After a COMMIT that hit readTimeout, the next query used to get the late
// reply of the COMMIT, and every later query the result of the one before it.
func TestLateReplyIsNotUsed(t *testing.T) {
	for _, retries := range []string{"on", "off"} {
		for _, slow := range []string{"COMMIT", "ROLLBACK"} {
			t.Run(slow+"/retries="+retries, func(t *testing.T) {
				t.Parallel()
				s := newBadConnServer(t)
				s.slow = slow
				db, err := sql.Open("mysql", "root@"+s.addr+"/test?readTimeout=1s&retries="+retries)
				require.NoError(t, err)
				defer db.Close()
				db.SetMaxOpenConns(1)

				tx, err := db.Begin()
				require.NoError(t, err)
				if slow == "COMMIT" {
					err = tx.Commit()
				} else {
					err = tx.Rollback()
				}
				close(s.release)
				require.ErrorIs(t, err, mysql.ErrBadConn)

				for _, want := range []string{"a", "b"} {
					var got string
					require.NoError(t, db.QueryRow("SELECT '"+want+"'").Scan(&got))
					require.Equal(t, want, got)
				}
			})
		}
	}
}
