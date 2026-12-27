package driver

import (
	"context"
	"crypto/tls"
	"net"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
	"github.com/go-mysql-org/go-mysql/test_util/test_keys"
)

// serveTLSTest runs srv on a free port for the user "u" with password "p" and
// returns its address.
func serveTLSTest(t *testing.T, srv *server.Server) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			go func() {
				co, err := srv.NewConn(conn, "u", "p", &mockHandler{})
				for err == nil {
					err = co.HandleCommand()
				}
			}()
		}
	}()
	return l.Addr().String()
}

// ssl=custom without a registered config used to connect in plaintext.
func TestCustomTLSWithoutConfigIsRefused(t *testing.T) {
	srv := server.NewServer("8.0.12", mysql.DEFAULT_COLLATION_ID, mysql.AUTH_NATIVE_PASSWORD, test_keys.RSAKey(), nil)
	addr := serveTLSTest(t, srv)

	for _, option := range []string{"ssl", "tls"} {
		ci, err := ParseDSN("u:p@" + addr + "/test?" + option + "=custom")
		require.NoError(t, err)
		c, err := ci.Connect(context.Background())
		if c != nil {
			c.Close()
		}
		require.ErrorContains(t, err, "SetCustomTLSConfig")
	}
}

// SetCustomTLSConfig accepts every DSN form the driver does. It used to store
// the config of a DSN without a scheme under an address that never matched.
func TestSetCustomTLSConfigDSNForms(t *testing.T) {
	for name, dsn := range map[string]func(addr string) string{
		"with scheme":    func(addr string) string { return "mysql://u:p@" + addr + "/test?ssl=custom" },
		"without scheme": func(addr string) string { return "u:p@" + addr + "/test?ssl=custom" },
		"tcp()":          func(addr string) string { return "u:p@tcp(" + addr + ")/test?ssl=custom" },
	} {
		t.Run(name, func(t *testing.T) {
			dsn := dsn(serveTLSTest(t, server.NewDefaultServer()))
			require.NoError(t, SetCustomTLSConfig(dsn, test_keys.CaPem, nil, nil, true, ""))

			ci, err := ParseDSN(dsn)
			require.NoError(t, err)
			c, err := ci.Connect(context.Background())
			require.NoError(t, err)
			defer c.Close()
			require.IsType(t, &tls.Conn{}, c.(*Conn).Conn.Conn.Conn)
		})
	}
}

func TestSetCustomTLSConfigWithoutAddress(t *testing.T) {
	require.Error(t, SetCustomTLSConfig("/test?ssl=custom", test_keys.CaPem, nil, nil, true, ""))
}
