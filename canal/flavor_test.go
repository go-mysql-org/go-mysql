package canal

import (
	"net"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
)

// rowFormatHandler answers the query of NewCanal for binlog_format.
type rowFormatHandler struct {
	server.EmptyHandler
}

func (rowFormatHandler) HandleQuery(q string) (*mysql.Result, error) {
	if !strings.Contains(q, "'binlog_format'") {
		return nil, nil
	}
	rs, err := mysql.BuildSimpleTextResultset([]string{"Variable_name", "Value"}, [][]any{{"binlog_format", "ROW"}})
	if err != nil {
		return nil, err
	}
	return mysql.NewResult(rs), nil
}

func TestNewCanalFlavor(t *testing.T) {
	for _, tc := range []struct {
		flavor, version, want string
	}{
		{"", "8.4.0", mysql.MySQLFlavor},
		{"", "11.4.14-MariaDB-log", mysql.MariaDBFlavor},
		{mysql.MySQLFlavor, "11.4.14-MariaDB-log", mysql.MySQLFlavor},
		{"MariaDB", "11.4.14-MariaDB-log", mysql.MariaDBFlavor},
	} {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { ln.Close() })
		srv := server.NewServer(tc.version, mysql.DEFAULT_COLLATION_ID, mysql.AUTH_NATIVE_PASSWORD, nil, nil)
		go func() {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			conn, err := srv.NewConn(c, "root", "", rowFormatHandler{})
			for err == nil {
				err = conn.HandleCommand()
			}
		}()

		cfg := NewDefaultConfig()
		cfg.Addr = ln.Addr().String()
		cfg.Flavor = tc.flavor
		cfg.Dump.ExecutionPath = ""
		c, err := NewCanal(cfg)
		require.NoError(t, err)
		require.Equal(t, tc.want, cfg.Flavor, "%+v", tc)
		c.Close()
	}
}
