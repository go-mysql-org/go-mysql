package replication_test

import (
	"context"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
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

	mu      sync.Mutex
	conns   []net.Conn
	queries []string
	dumps   []*replication.BinlogStreamer
}

func newFakeServer(t *testing.T, vars ...string) *fakeServer {
	return newFakeServerVersion(t, "8.0.11", vars...)
}

func newFakeServerVersion(t *testing.T, version string, vars ...string) *fakeServer {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := &fakeServer{addr: ln.Addr().String()}
	s.time.Store(startTime)
	for i := 0; i+1 < len(vars); i += 2 {
		s.vars = append(s.vars, []any{vars[i], vars[i+1]})
	}
	srv := server.NewServer(version, mysql.DEFAULT_COLLATION_ID, mysql.AUTH_NATIVE_PASSWORD, nil, nil)
	t.Cleanup(func() {
		ln.Close()
		s.dropConns()
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, d := range s.dumps {
			d.AddErrorToStreamer(io.EOF)
		}
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			s.conns = append(s.conns, c)
			s.mu.Unlock()
			go func() {
				conn, err := srv.NewConn(c, "root", "", &fakeHandler{s: s, c: c})
				for err == nil {
					err = conn.HandleCommand()
				}
			}()
		}
	}()
	return s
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

// startSyncer starts a syncer whose connections go to the server in target,
// and waits for the server to start the dump.
func startSyncer(t *testing.T, target *atomic.Pointer[fakeServer]) (*replication.BinlogSyncer, *replication.BinlogStreamer, error) {
	b := replication.NewBinlogSyncer(replication.BinlogSyncerConfig{
		ServerID: 1001, Flavor: mysql.MySQLFlavor, Host: "db", Port: 3306, User: "root",
		MaxReconnectAttempts: 1,
		Dialer: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, target.Load().addr)
		},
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
