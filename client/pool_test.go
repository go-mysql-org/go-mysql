package client

import (
	"context"
	"fmt"
	"net"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-mysql-org/go-mysql/packet"
	"github.com/go-mysql-org/go-mysql/test_util"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
)

type poolTestSuite struct {
	suite.Suite
	port string
}

func TestPoolSuite(t *testing.T) {
	segs := strings.SplitSeq(*test_util.MysqlPort, ",")
	for seg := range segs {
		suite.Run(t, &poolTestSuite{port: seg})
	}
}

func (s *poolTestSuite) TestPool_Close() {
	addr := fmt.Sprintf("%s:%s", *test_util.MysqlHost, s.port)
	pool, err := NewPoolWithOptions(addr, *testUser, *testPassword, "",
		WithPoolLimits(5, 10, 5),
	)
	require.NoError(s.T(), err)

	conn, err := pool.GetConn(context.Background())
	require.NoError(s.T(), err)
	err = conn.Ping()
	require.NoError(s.T(), err)
	pool.PutConn(conn)
	pool.Close()
	var poolStats ConnectionStats
	pool.GetStats(&poolStats)
	require.Equal(s.T(), 0, poolStats.IdleCount)
	require.Len(s.T(), pool.readyConnection, 0)
	_, err = pool.GetConn(context.Background())
	require.Error(s.T(), err)
}

// A test of its own, not part of poolTestSuite: synctest needs everything inside
// its bubble, so the pool gets fake connections instead of a server.
func TestPool_CloseWhenExhausted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		pool := &Pool{
			maxAlive:        1,
			readyConnection: make(chan Connection),
			connect: func() (*Conn, error) {
				conn, _ := net.Pipe()
				return &Conn{Conn: packet.NewConn(conn)}, nil
			},
		}
		pool.ctx, pool.cancel = context.WithCancel(context.Background())
		pool.wg.Add(1)
		go pool.newConnectionProducer()

		// take the only connection, so the pool is at maxAlive
		conn, err := pool.GetConn(context.Background())
		require.NoError(t, err)
		defer pool.PutConn(conn)

		waiting := make(chan error, 1)
		go func() {
			_, err := pool.GetConn(context.Background())
			waiting <- err
		}()
		synctest.Wait() // GetConn is now waiting

		closed := make(chan struct{})
		go func() {
			pool.Close()
			close(closed)
		}()

		select {
		case <-closed:
		case <-time.After(time.Second):
			t.Fatal("Close did not return")
		}
		select {
		case err := <-waiting:
			require.ErrorContains(t, err, "pool closed")
		case <-time.After(time.Second):
			t.Fatal("GetConn did not return")
		}
	})
}

func (s *poolTestSuite) TestPool_WrongPassword() {
	addr := fmt.Sprintf("%s:%s", *test_util.MysqlHost, s.port)

	_, err := NewPoolWithOptions(addr, *testUser, "wrong-password", "",
		WithPoolLimits(5, 10, 5),
		WithNewPoolPingTimeout(time.Second),
	)

	require.ErrorContains(s.T(), err, "ERROR 1045 (28000): Access denied for user")
}

func (s *poolTestSuite) TestPool_WrongAddr() {
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	require.NoError(s.T(), err)

	laddr, ok := l.Addr().(*net.TCPAddr)
	require.True(s.T(), ok)

	_ = l.Close()

	_, err = NewPoolWithOptions(laddr.String(), *testUser, *testPassword, "",
		WithPoolLimits(5, 10, 5),
		WithNewPoolPingTimeout(time.Second),
	)

	require.Error(s.T(), err)
}
