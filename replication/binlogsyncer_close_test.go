package replication_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
	"github.com/go-mysql-org/go-mysql/server"
)

// How a fakeServer answers the queries for its identity, time and uptime.
const (
	answer        = iota
	identityError // an error for the identity
	badPacket     // a packet out of sequence before the identity
	timeError     // an error for the time
	noTime        // no rows for the time
	uptimeError   // an error for the uptime
	restarted     // the uptime after a restart in the second of the first dump
	stallGreeting // no greeting on a new connection
	stallIdentity // no answer to the identity query
	stallKill     // no answer to KILL
)

// startTime is the time on a fakeServer when it is first asked for it.
const startTime = 1000

// fakeServer is a server that a BinlogSyncer can start a dump on. It answers
// the identity query with those of vars that the query names, and records the
// statements it gets. Its clock moves on by a second after each query for the
// time.
type fakeServer struct {
	addr     string
	vars     [][]any
	mode     atomic.Int32 // answer, identityError, ...
	failUUID atomic.Bool  // SET @slave_uuid returns an error
	time     atomic.Int64
	stalled  atomic.Int32 // number of connections that do not get an answer
	ended    atomic.Int32 // number of connection handlers that have returned
	srv      *server.Server

	mu      sync.Mutex
	conns   []net.Conn
	queries []string
	dumps   []*replication.BinlogStreamer
}

func newFakeServer(t *testing.T, vars ...string) *fakeServer {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := newUnboundServer(vars...)
	s.addr = ln.Addr().String()
	t.Cleanup(func() {
		ln.Close()
		s.stop()
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.serve(c)
		}
	}()
	return s
}

// newUnboundServer returns a fakeServer that does not listen, for use with serve.
func newUnboundServer(vars ...string) *fakeServer {
	s := &fakeServer{srv: server.NewServer("8.0.11", mysql.DEFAULT_COLLATION_ID, mysql.AUTH_NATIVE_PASSWORD, nil, nil)}
	s.time.Store(startTime)
	for i := 0; i+1 < len(vars); i += 2 {
		s.vars = append(s.vars, []any{vars[i], vars[i+1]})
	}
	return s
}

// serve starts to serve c.
func (s *fakeServer) serve(c net.Conn) {
	s.mu.Lock()
	s.conns = append(s.conns, c)
	s.mu.Unlock()
	if s.mode.Load() == stallGreeting {
		s.stalled.Add(1)
		return
	}
	go func() {
		defer s.ended.Add(1)
		conn, err := s.srv.NewConn(c, "root", "", &fakeHandler{s: s, c: c})
		for err == nil {
			err = conn.HandleCommand()
		}
	}()
}

func (s *fakeServer) stop() {
	s.dropConns()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, d := range s.dumps {
		d.AddErrorToStreamer(io.EOF)
	}
}

// stats returns the number of connections and dumps, and the KILL statements.
func (s *fakeServer) stats() (conns, dumps int, kills []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, q := range s.queries {
		if strings.HasPrefix(q, "KILL") {
			kills = append(kills, q)
		}
	}
	return len(s.conns), len(s.dumps), kills
}

func (s *fakeServer) dropConns() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, c := range s.conns {
		c.Close()
	}
}

type fakeHandler struct {
	server.EmptyReplicationHandler
	s *fakeServer
	c net.Conn
}

func (h *fakeHandler) HandleQuery(q string) (*mysql.Result, error) {
	h.s.mu.Lock()
	h.s.queries = append(h.s.queries, q)
	h.s.mu.Unlock()
	mode := h.s.mode.Load()
	switch {
	case mode == stallIdentity && strings.Contains(q, "'server_uuid'"), mode == stallKill && strings.HasPrefix(q, "KILL"):
		h.s.stalled.Add(1)
		_, _ = h.c.Read(make([]byte, 1)) // until the connection is closed
		return nil, io.EOF
	case strings.Contains(q, "'server_uuid'"):
		if mode == identityError {
			return nil, mysql.NewError(mysql.ER_SPECIFIC_ACCESS_DENIED_ERROR, "access denied")
		}
		if mode == badPacket {
			_, _ = h.c.Write([]byte{0, 0, 0, 0x7f})
		}
		var rows [][]any
		for _, v := range h.s.vars {
			if strings.Contains(q, fmt.Sprintf("'%s'", v[0])) {
				rows = append(rows, v)
			}
		}
		return result([]string{"Variable_name", "Value"}, rows...)
	case strings.Contains(q, "UNIX_TIMESTAMP()"):
		if mode == timeError {
			return nil, mysql.NewError(mysql.ER_UNKNOWN_ERROR, "unknown error")
		}
		if mode == noTime {
			return nil, nil
		}
		return result([]string{"UNIX_TIMESTAMP()"}, []any{h.s.time.Add(1) - 1})
	case strings.Contains(q, "'Uptime'"):
		if mode == uptimeError {
			return nil, mysql.NewError(mysql.ER_UNKNOWN_ERROR, "unknown error")
		}
		started := int64(startTime - 1)
		if mode == restarted {
			started = startTime
		}
		return result([]string{"Variable_name", "Value"}, []any{"Uptime", fmt.Sprint(h.s.time.Load() - started)})
	case strings.Contains(q, "@slave_uuid") && h.s.failUUID.Load():
		return nil, mysql.NewError(mysql.ER_UNKNOWN_ERROR, "unknown error")
	}
	return nil, nil
}

func result(names []string, rows ...[]any) (*mysql.Result, error) {
	rs, err := mysql.BuildSimpleTextResultset(names, rows)
	if err != nil {
		return nil, err
	}
	return mysql.NewResult(rs), nil
}

func (h *fakeHandler) HandleRegisterSlave([]byte) error { return nil }

func (h *fakeHandler) HandleBinlogDumpGTID(*mysql.MysqlGTIDSet) (*replication.BinlogStreamer, error) {
	d := replication.NewBinlogStreamer()
	h.s.mu.Lock()
	h.s.dumps = append(h.s.dumps, d)
	h.s.mu.Unlock()
	return d, nil
}

// newSyncer returns a syncer that connects with dial. The logger can be nil.
func newSyncer(logger *slog.Logger, dial func(ctx context.Context) (net.Conn, error)) *replication.BinlogSyncer {
	return replication.NewBinlogSyncer(replication.BinlogSyncerConfig{
		ServerID: 1001, Flavor: mysql.MySQLFlavor, Host: "db", Port: 3306, User: "root",
		MaxReconnectAttempts: 1,
		Logger:               logger,
		Dialer:               func(ctx context.Context, _, _ string) (net.Conn, error) { return dial(ctx) },
	})
}

// startSyncer starts a syncer whose connections go to the server in target,
// and waits for the server to start the dump.
func startSyncer(t *testing.T, target *atomic.Pointer[fakeServer]) (*replication.BinlogSyncer, *replication.BinlogStreamer, error) {
	b := newSyncer(nil, func(ctx context.Context) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", target.Load().addr)
	})
	t.Cleanup(b.Close)
	gset, err := mysql.ParseMysqlGTIDSet("")
	require.NoError(t, err)
	s, err := b.StartSyncGTID(gset)
	if err == nil {
		waitForDumps(t, target.Load(), 1)
	}
	return b, s, err
}

func waitForDumps(t *testing.T, s *fakeServer, n int) {
	require.Eventually(t, func() bool { _, dumps, _ := s.stats(); return dumps == n }, 10*time.Second, 10*time.Millisecond)
}

func TestCloseKillsOnlyOnSameServer(t *testing.T) {
	uuidA := []string{"hostname", "h", "server_id", "1", "server_uuid", "uuid-a"}
	tests := []struct {
		name    string
		dumpOn  []string // identity of the server the dump is on
		closeOn []string // identity of the server Close reaches, if another one
		atStart int32    // how the dump server answers at the start
		atClose int32    // and in Close
		kill    bool     // Close kills the dump
		dial    bool     // Close opens a connection
	}{
		{name: "same server", dumpOn: uuidA, kill: true, dial: true},
		{name: "another server_uuid", dumpOn: uuidA, closeOn: []string{"hostname", "h", "server_id", "1", "server_uuid", "uuid-b"}, dial: true},
		{name: "same server_uuid, another hostname", dumpOn: uuidA, closeOn: []string{"hostname", "other", "server_id", "1", "server_uuid", "uuid-a"}, dial: true},
		{name: "same server_uuid, another server_id", dumpOn: uuidA, closeOn: []string{"hostname", "h", "server_id", "2", "server_uuid", "uuid-a"}, dial: true},
		{name: "another server_uid", dumpOn: []string{"hostname", "h", "server_id", "1", "server_uid", "uid-a"}, closeOn: []string{"hostname", "h", "server_id", "1", "server_uid", "uid-b"}, dial: true},
		{name: "restarted", dumpOn: uuidA, atClose: restarted, dial: true},
		{name: "uptime error in Close", dumpOn: uuidA, atClose: uptimeError, dial: true},
		{name: "time error in Close", dumpOn: uuidA, atClose: timeError, dial: true},
		{name: "no time in Close", dumpOn: uuidA, atClose: noTime, dial: true},
		{name: "time error at the start", dumpOn: uuidA, atStart: timeError},
		{name: "no time at the start", dumpOn: uuidA, atStart: noTime},
		{name: "identity error in Close", dumpOn: uuidA, atClose: identityError, dial: true},
		{name: "identity error at the start", dumpOn: uuidA, atStart: identityError},
		{name: "no identity", dumpOn: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			a, b := newFakeServer(t, tt.dumpOn...), newFakeServer(t, tt.closeOn...)
			a.mode.Store(tt.atStart)
			var target atomic.Pointer[fakeServer]
			target.Store(a)
			syncer, _, err := startSyncer(t, &target)
			require.NoError(t, err)
			id := syncer.LastConnectionID()

			a.mode.Store(tt.atClose)
			if tt.closeOn != nil {
				target.Store(b)
			}
			syncer.Close()

			var want []string
			if tt.kill {
				want = []string{fmt.Sprintf("KILL %d", id)}
			}
			connsA, _, killsA := a.stats()
			connsB, _, killsB := b.stats()
			require.Equal(t, want, killsA)
			require.Empty(t, killsB)
			require.Equal(t, tt.dial, connsA+connsB == 2, "%d connections to the dump server, %d to the other", connsA, connsB)
		})
	}
}

func TestCloseAfterReconnect(t *testing.T) {
	var target atomic.Pointer[fakeServer]

	t.Run("identity error on the new connection", func(t *testing.T) {
		a := newFakeServer(t, "server_uuid", "uuid-a")
		target.Store(a)
		syncer, _, err := startSyncer(t, &target)
		require.NoError(t, err)

		a.mode.Store(identityError)
		a.dropConns()
		waitForDumps(t, a, 2)
		syncer.Close()

		conns, _, kills := a.stats()
		require.Empty(t, kills)
		require.Equal(t, 2, conns)
	})

	t.Run("reconnect failed before the dump", func(t *testing.T) {
		a := newFakeServer(t, "server_uuid", "uuid-a")
		target.Store(a)
		syncer, s, err := startSyncer(t, &target)
		require.NoError(t, err)
		id := syncer.LastConnectionID()

		a.failUUID.Store(true)
		a.dropConns()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err = s.GetEvent(ctx) // the syncer gives up after one attempt
		require.ErrorContains(t, err, "unknown error")
		require.Eventually(t, func() bool { return a.ended.Load() == 1 }, 10*time.Second, 10*time.Millisecond,
			"the connection of the failed attempt is still open")
		syncer.Close()

		// Close kills the last dump, not the connection that failed.
		_, _, kills := a.stats()
		require.Equal(t, []string{fmt.Sprintf("KILL %d", id)}, kills)
	})

	t.Run("reconnect to another server failed before the dump", func(t *testing.T) {
		a := newFakeServer(t, "server_uuid", "uuid-a")
		b := newFakeServer(t, "server_uuid", "uuid-b")
		b.failUUID.Store(true)
		target.Store(a)
		syncer, s, err := startSyncer(t, &target)
		require.NoError(t, err)

		target.Store(b)
		a.dropConns()
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err = s.GetEvent(ctx)
		require.ErrorContains(t, err, "unknown error")
		syncer.Close() // reaches B, which read B's identity but has no dump

		_, _, killsA := a.stats()
		_, _, killsB := b.stats()
		require.Empty(t, killsA)
		require.Empty(t, killsB)
	})
}

// TestCloseInterruptsSetup checks that Close does not wait for a server that
// accepts a connection and then does not answer.
func TestCloseInterruptsSetup(t *testing.T) {
	newSyncerFor := func(a *fakeServer) *replication.BinlogSyncer {
		return newSyncer(nil, func(ctx context.Context) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, "tcp", a.addr)
		})
	}
	waitForStall := func(t *testing.T, a *fakeServer) {
		require.Eventually(t, func() bool { return a.stalled.Load() == 1 }, 10*time.Second, 10*time.Millisecond)
	}
	closeSyncer := func(t *testing.T, syncer *replication.BinlogSyncer) {
		closed := make(chan struct{})
		go func() {
			syncer.Close()
			close(closed)
		}()
		select {
		case <-closed:
		case <-time.After(5 * time.Second):
			t.Fatal("Close hangs")
		}
	}

	starts := map[string]func(*replication.BinlogSyncer) (*replication.BinlogStreamer, error){
		"StartSync": func(b *replication.BinlogSyncer) (*replication.BinlogStreamer, error) {
			return b.StartSync(mysql.Position{Name: "binlog.000001", Pos: 4})
		},
		"StartSyncGTID": func(b *replication.BinlogSyncer) (*replication.BinlogStreamer, error) {
			return b.StartSyncGTID(&mysql.MysqlGTIDSet{})
		},
	}
	for name, stall := range map[string]int32{"greeting": stallGreeting, "identity": stallIdentity} {
		for startName, start := range starts {
			t.Run(startName+", "+name, func(t *testing.T) {
				a := newFakeServer(t, "server_uuid", "uuid-a")
				syncer := newSyncerFor(a)
				a.mode.Store(stall)
				started := make(chan error, 1)
				go func() {
					_, err := start(syncer)
					started <- err
				}()
				waitForStall(t, a)
				closeSyncer(t, syncer)
				require.Equal(t, replication.ErrSyncClosed, <-started)
			})
		}

		t.Run("reconnect, "+name, func(t *testing.T) {
			a := newFakeServer(t, "server_uuid", "uuid-a")
			syncer := newSyncerFor(a)
			s, err := syncer.StartSyncGTID(&mysql.MysqlGTIDSet{})
			require.NoError(t, err)
			waitForDumps(t, a, 1)
			id := syncer.LastConnectionID()

			a.mode.Store(stall)
			a.dropConns()
			waitForStall(t, a)
			a.mode.Store(answer)
			closeSyncer(t, syncer)

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, err = s.GetEvent(ctx)
			require.Equal(t, replication.ErrSyncClosed, err)
			_, _, kills := a.stats()
			require.Equal(t, []string{fmt.Sprintf("KILL %d", id)}, kills)
		})
	}
}

// dumpConn calls afterDump when it has sent a dump command.
type dumpConn struct {
	net.Conn
	afterDump func()
	closed    context.CancelFunc
}

func (c dumpConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if len(p) > 4 && p[4] == mysql.COM_BINLOG_DUMP_GTID {
		c.afterDump()
	}
	return n, err
}

func (c dumpConn) Close() error {
	c.closed()
	return c.Conn.Close()
}

// TestCloseAfterDumpCommand checks that a start fails if Close interrupts it
// after the dump command, and that Close kills this dump.
func TestCloseAfterDumpCommand(t *testing.T) {
	a := newFakeServer(t, "server_uuid", "uuid-a")
	var syncer *replication.BinlogSyncer
	closed := make(chan struct{})
	syncer = newSyncer(nil, func(ctx context.Context) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", a.addr)
		if err != nil {
			return nil, err
		}
		connClosed, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		return dumpConn{Conn: conn, closed: cancel, afterDump: func() {
			go func() {
				syncer.Close()
				close(closed)
			}()
			<-connClosed.Done()
		}}, nil
	})

	_, err := syncer.StartSyncGTID(&mysql.MysqlGTIDSet{})
	require.Equal(t, replication.ErrSyncClosed, err)
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close hangs")
	}
	_, _, kills := a.stats()
	require.Equal(t, []string{fmt.Sprintf("KILL %d", syncer.LastConnectionID())}, kills)
}

// noDeadlineConn refuses read deadlines, so Close closes it to end the stream.
// A deadline would not work with synctest, because the syncer takes the time for
// it from utils.Now, which reads the real clock.
type noDeadlineConn struct{ net.Conn }

func (noDeadlineConn) SetReadDeadline(time.Time) error { return os.ErrNoDeadline }

// TestCloseLimitsKill checks that Close gives up on the KILL after 10 seconds if
// the server does not answer.
func TestCloseLimitsKill(t *testing.T) {
	for name, stall := range map[string]int32{"greeting": stallGreeting, "identity": stallIdentity, "kill": stallKill} {
		t.Run(name, func(t *testing.T) {
			a := newUnboundServer("server_uuid", "uuid-a")
			synctest.Test(t, func(t *testing.T) {
				defer a.stop()
				var log bytes.Buffer
				b := newSyncer(slog.New(slog.NewTextHandler(&log, nil)), func(context.Context) (net.Conn, error) {
					c, s := net.Pipe()
					a.serve(s)
					return noDeadlineConn{c}, nil
				})
				_, err := b.StartSyncGTID(&mysql.MysqlGTIDSet{})
				require.NoError(t, err)

				a.mode.Store(stall)
				start := time.Now()
				b.Close()
				require.Equal(t, 10*time.Second, time.Since(start))
				require.Contains(t, log.String(), "the server did not answer in 10s")
				_, _, kills := a.stats()
				if stall == stallKill {
					require.Len(t, kills, 1)
				} else {
					require.Empty(t, kills)
				}
			})
		})
	}
}

// TestStartSyncFailsOnBrokenConnection checks that a protocol error on the
// identity query fails the registration: the connection is out of step with
// the server, so the syncer must not go on using it.
func TestStartSyncFailsOnBrokenConnection(t *testing.T) {
	a := newFakeServer(t, "server_uuid", "uuid-a")
	a.mode.Store(badPacket)
	var target atomic.Pointer[fakeServer]
	target.Store(a)
	_, _, err := startSyncer(t, &target)
	require.ErrorIs(t, err, mysql.ErrBadConn)
}
