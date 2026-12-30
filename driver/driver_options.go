package driver

import (
	"fmt"
	"time"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
)

// DriverOption sets configuration on a client connection before the MySQL handshake.
// The value represents the query string parameter value supplied by in the DNS.
//
//nolint:revive // driver.Option may have been a better name, but this is already in use.
type DriverOption func(c *client.Conn, value string) error

// UseSslOption sets the connection to use a tls.Config with InsecureSkipVerify set to true.
// Use SetTLSConfig() if you need a custom tls.Config
func UseSslOption(c *client.Conn) error {
	c.UseSSL(true)
	return nil
}

// UseSslSkipVerifyOption sets the connection to use a tls.Config with InsecureSkipVerify set to true.
// Currently the same as `SetTLSConfig`.
func UseSslSkipVerifyOption(c *client.Conn) error {
	c.UseSSL(true)
	return nil
}

func CollationOption(c *client.Conn, value string) error {
	return c.SetCollation(value)
}

func ReadTimeoutOption(c *client.Conn, value string) error {
	var err error
	c.ReadTimeout, err = time.ParseDuration(value)
	if err != nil {
		return fmt.Errorf("invalid duration value for readTimeout option: %w", err)
	}
	return nil
}

func WriteTimeoutOption(c *client.Conn, value string) error {
	var err error
	c.WriteTimeout, err = time.ParseDuration(value)
	if err != nil {
		return fmt.Errorf("invalid duration value for writeTimeout option: %w", err)
	}
	return nil
}

func CompressOption(c *client.Conn, value string) error {
	switch value {
	case "zlib":
		_ = c.SetCapability(mysql.CLIENT_COMPRESS)
	case "zstd":
		_ = c.SetCapability(mysql.CLIENT_ZSTD_COMPRESSION_ALGORITHM)
	case "uncompressed":
		c.UnsetCapability(mysql.CLIENT_COMPRESS)
		c.UnsetCapability(mysql.CLIENT_ZSTD_COMPRESSION_ALGORITHM)
	default:
		return fmt.Errorf("invalid compression algorithm '%s', valid values are 'zstd','zlib','uncompressed'", value)
	}

	return nil
}
