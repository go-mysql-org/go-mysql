package mysql

import (
	"fmt"
	"strings"
)

// DetectFlavor returns the flavor of a server from the version that it reports
// in the handshake, in VERSION() or in a binlog format description event:
// [MariaDBFlavor] if the version names MariaDB, and [MySQLFlavor] otherwise.
func DetectFlavor(serverVersion string) string {
	if strings.Contains(strings.ToLower(serverVersion), "mariadb") {
		return MariaDBFlavor
	}
	return MySQLFlavor
}

// ValidateFlavor returns an error if flavor is not [MySQLFlavor] or
// [MariaDBFlavor], in any letter case.
func ValidateFlavor(flavor string) error {
	switch strings.ToLower(flavor) {
	case MySQLFlavor:
		return nil
	case MariaDBFlavor:
		return nil
	default:
		return fmt.Errorf("%s is not a valid flavor", flavor)
	}
}
