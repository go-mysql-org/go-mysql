package replication_test

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/replication"
)

func TestSyncerFlavor(t *testing.T) {
	const mariadbVersion = "11.4.14-MariaDB-log"
	for _, tc := range []struct {
		name, flavor, version string
		used                  string // the flavor that the syncer uses
		misconfigured         bool
	}{
		{"detect MySQL", "", "8.4.0", mysql.MySQLFlavor, false},
		{"detect MariaDB", "", mariadbVersion, mysql.MariaDBFlavor, false},
		{"MySQL", mysql.MySQLFlavor, "8.4.0", mysql.MySQLFlavor, false},
		{"MariaDB", mysql.MariaDBFlavor, mariadbVersion, mysql.MariaDBFlavor, false},
		{"MariaDB in mixed case", "MariaDB", mariadbVersion, mysql.MariaDBFlavor, false},
		{"MySQL flavor on MariaDB", mysql.MySQLFlavor, mariadbVersion, mysql.MySQLFlavor, true},
		{"MariaDB flavor on MySQL", mysql.MariaDBFlavor, "8.4.0", mysql.MariaDBFlavor, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newFakeServerVersion(t, tc.version)
			var log bytes.Buffer
			b := replication.NewBinlogSyncer(replication.BinlogSyncerConfig{
				ServerID: 1001, Flavor: tc.flavor, Host: "db", Port: 3306, User: "root",
				DisableRetrySync: true,
				Logger:           slog.New(slog.NewTextHandler(&log, nil)),
				Dialer: func(ctx context.Context, network, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, network, s.addr)
				},
			})
			_, err := b.StartSync(mysql.Position{Name: "binlog.000001", Pos: 4})
			// Close waits for the goroutine that writes to log.
			b.Close()
			require.NoError(t, err)

			s.mu.Lock()
			defer s.mu.Unlock()
			require.Equal(t, tc.used == mysql.MariaDBFlavor, slices.Contains(s.queries, "SET @mariadb_slave_capability=4"))
			require.Contains(t, log.String(), `msg="Connected to server" flavor=`+tc.used+" ")
			if tc.misconfigured {
				require.Contains(t, log.String(), "misconfigured flavor for server")
			} else {
				require.NotContains(t, log.String(), "misconfigured flavor for server")
			}
		})
	}
}
