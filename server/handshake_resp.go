package server

import (
	"bytes"
	"crypto/tls"
	"encoding/binary"
	stderrors "errors"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/pingcap/errors"
)

func (c *Conn) readHandshakeResponse() error {
	data, pos, err := c.readFirstPart()
	if err != nil {
		return err
	}
	if pos, err = c.readUserName(data, pos); err != nil {
		return err
	}
	authData, authLen, pos, err := c.readAuthData(data, pos)
	if err != nil {
		return err
	}

	pos += authLen

	var db string
	if db, pos, err = c.readDb(data, pos); err != nil {
		return err
	}

	if pos, err = c.readPluginName(data, pos); err != nil {
		return err
	}

	cont, err := c.handleAuthMatch(authData)
	if err != nil {
		return err
	}
	if cont {
		// read connection attributes
		if c.capability&mysql.CLIENT_CONNECT_ATTRS > 0 {
			// readAttributes returns new position for further processing of data
			_, err = c.readAttributes(data, pos)
			if err != nil {
				return err
			}
		}

		// try to authenticate the client
		if err = c.compareAuthData(c.authPluginName, authData); err != nil {
			return err
		}
	}

	// Like MySQL, select the database only once the client is authenticated,
	// and only if the client named one.
	if db != "" {
		return c.h.UseDB(db)
	}
	return nil
}

func (c *Conn) readFirstPart() ([]byte, int, error) {
	data, err := c.ReadPacket()
	if err != nil {
		return nil, 0, err
	}

	return c.decodeFirstPart(data)
}

func (c *Conn) decodeFirstPart(data []byte) (newData []byte, pos int, err error) {
	// prevent 'panic: runtime error: index out of range' error
	defer func() {
		if recover() != nil {
			err = mysql.NewDefaultError(mysql.ER_HANDSHAKE_ERROR)
		}
	}()

	// check CLIENT_PROTOCOL_41
	if uint32(binary.LittleEndian.Uint16(data[:2]))&mysql.CLIENT_PROTOCOL_41 == 0 {
		return nil, 0, errors.New("CLIENT_PROTOCOL_41 compatible client is required")
	}

	// capability
	c.capability = binary.LittleEndian.Uint32(data[:4])
	if c.capability&mysql.CLIENT_SECURE_CONNECTION == 0 {
		return nil, 0, errors.New("CLIENT_SECURE_CONNECTION compatible client is required")
	}
	pos += 4

	// skip max packet size
	pos += 4

	// connection's default character set as defined
	c.charset = data[pos]
	c.collationID = uint16(data[pos])
	pos++

	// skip reserved 23[00]
	pos += 23

	// is this a SSLRequest packet?
	if len(data) == (4 + 4 + 1 + 23) {
		if c.serverConf.capability&mysql.CLIENT_SSL == 0 {
			return nil, 0, errors.Errorf("The host '%s' does not support SSL connections", c.RemoteAddr().String())
		}
		// switch to TLS
		tlsConn := tls.Server(c.Conn.Conn, c.serverConf.tlsConfig)
		if err := tlsConn.Handshake(); err != nil {
			return nil, 0, err
		}
		c.Conn.Conn = tlsConn

		// mysql handshake again
		return c.readFirstPart()
	}
	return data, pos, nil
}

func (c *Conn) readUserName(data []byte, pos int) (int, error) {
	if pos > len(data) {
		return 0, mysql.NewDefaultError(mysql.ER_HANDSHAKE_ERROR)
	}
	idx := bytes.IndexByte(data[pos:], 0x00)
	if idx < 0 {
		return 0, mysql.NewDefaultError(mysql.ER_HANDSHAKE_ERROR)
	}
	// user name
	user := string(data[pos : pos+idx])
	pos += idx + 1
	c.user = user
	return pos, nil
}

// readDb reads the name of the database the client asks to connect to, if any.
func (c *Conn) readDb(data []byte, pos int) (string, int, error) {
	if c.capability&mysql.CLIENT_CONNECT_WITH_DB != 0 {
		if len(data[pos:]) == 0 {
			return "", pos, nil
		}

		idx := bytes.IndexByte(data[pos:], 0x00)
		if idx < 0 {
			return "", 0, mysql.NewDefaultError(mysql.ER_HANDSHAKE_ERROR)
		}
		db := string(data[pos : pos+idx])
		pos += idx + 1
		return db, pos, nil
	}
	return "", pos, nil
}

func (c *Conn) readPluginName(data []byte, pos int) (int, error) {
	if c.capability&mysql.CLIENT_PLUGIN_AUTH != 0 {
		if pos > len(data) {
			return 0, mysql.NewDefaultError(mysql.ER_HANDSHAKE_ERROR)
		}
		idx := bytes.IndexByte(data[pos:], 0x00)
		if idx < 0 {
			// malformed: CLIENT_PLUGIN_AUTH set but auth plugin name
			// is not NUL-terminated
			return 0, mysql.NewDefaultError(mysql.ER_HANDSHAKE_ERROR)
		}
		c.authPluginName = string(data[pos : pos+idx])
		pos += idx + 1
	} else {
		// The method used is Native Authentication if both CLIENT_PROTOCOL_41 and CLIENT_SECURE_CONNECTION are set,
		// but CLIENT_PLUGIN_AUTH is not set, so we fallback to 'mysql_native_password'
		c.authPluginName = mysql.AUTH_NATIVE_PASSWORD
	}
	return pos, nil
}

func (c *Conn) readAuthData(data []byte, pos int) (auth []byte, authLen int, newPos int, err error) {
	// prevent 'panic: runtime error: index out of range' error
	defer func() {
		if recover() != nil {
			err = mysql.NewDefaultError(mysql.ER_HANDSHAKE_ERROR)
		}
	}()

	// length encoded data
	if c.capability&mysql.CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA != 0 {
		authData, isNULL, readBytes, err := mysql.LengthEncodedString(data[pos:])
		if err != nil {
			return nil, 0, 0, err
		}
		if isNULL {
			// no auth length and no auth data, just \NUL, considered invalid auth data, and reject connection as MySQL does
			return nil, 0, 0, mysql.NewDefaultError(mysql.ER_ACCESS_DENIED_ERROR,
				c.user, c.RemoteAddr().String(), mysql.MySQLErrName[mysql.ER_NO])
		}
		auth = authData
		authLen = readBytes
	} else if c.capability&mysql.CLIENT_SECURE_CONNECTION != 0 {
		// auth length and auth
		authLen = int(data[pos])
		pos++
		// Check the length against the packet: slicing past its end, but not
		// past its capacity, would not panic.
		if pos+authLen > len(data) {
			return nil, 0, 0, mysql.NewDefaultError(mysql.ER_HANDSHAKE_ERROR)
		}
		auth = data[pos : pos+authLen]
	} else {
		authLen = bytes.IndexByte(data[pos:], 0x00)
		auth = data[pos : pos+authLen]
		// account for last NUL
		authLen++
	}
	return auth, authLen, pos, nil
}

// handlePublicKeyRetrieval answers a sha256_password client that asks for the
// RSA public key (a single 0x01 byte) and authenticates it with the encrypted
// password it sends next. It returns true if authData is not such a request.
//
// The key is sent as Protocol::AuthMoreData:
// https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol_connection_phase_packets_protocol_auth_more_data.html
// The exchange itself is only documented by the MySQL source:
// https://github.com/mysql/mysql-server/blob/mysql-8.4.8/sql/auth/sql_authentication.cc#L4777-L4787
func (c *Conn) handlePublicKeyRetrieval(authData []byte) (bool, error) {
	// if the client use 'sha256_password' auth method, and request for a public key
	// we send back a keyfile with Protocol::AuthMoreData
	if c.authPluginName == mysql.AUTH_SHA256_PASSWORD && len(authData) == 1 && authData[0] == 0x01 {
		if c.serverConf.capability&mysql.CLIENT_SSL == 0 {
			return false, errors.New("server does not support SSL: CLIENT_SSL not enabled")
		}
		if err := c.writeAuthMoreDataPubkey(); err != nil {
			return false, err
		}

		// The next packet must be the encrypted password, as in MySQL. Do not
		// dispatch it as a new auth response: a client that keeps requesting
		// the key would recurse here until the stack overflows, which ends the
		// process.
		authData, err := c.readAuthSwitchRequestResponse()
		if err != nil {
			return false, err
		}
		return false, c.compareSha256PasswordAuthData(authData, c.credential)
	}
	return true, nil
}

func (c *Conn) handleAuthMatch(authData []byte) (bool, error) {
	// if the client responds the handshake with a different auth method, the server will send the AuthSwitchRequest packet
	// to the client to ask the client to switch.
	if err := c.acquireCredential(); err != nil {
		if stderrors.Is(err, errUnknownUser) && isEmptyPassword(authData) {
			// MySQL reports "(using password: NO)" for an unknown user too.
			return false, errUnknownUserNoPassword
		}
		return false, err
	}

	if c.authPluginName != c.credential.AuthPluginName {
		if err := c.writeAuthSwitchRequest(c.credential.AuthPluginName); err != nil {
			return false, err
		}
		// handle AuthSwitchResponse
		return false, c.handleAuthSwitchResponse()
	}
	return true, nil
}

func (c *Conn) readAttributes(data []byte, pos int) (newPos int, err error) {
	// prevent 'panic: runtime error: index out of range' error on a truncated
	// length-encoded integer, as decodeFirstPart does
	defer func() {
		if recover() != nil {
			err = mysql.NewDefaultError(mysql.ER_HANDSHAKE_ERROR)
		}
	}()

	// read length of attribute data
	attrLen, isNull, skip := mysql.LengthEncodedInt(data[pos:])
	pos += skip
	if isNull {
		return pos, nil
	}

	if len(data) < pos+int(attrLen) {
		return pos, errors.New("corrupt attributes data")
	}

	i := 0
	attrs := make(map[string]string)
	var key string

	// read until end of data or NUL for atrribute key/values
	for {
		str, isNull, strLen, err := mysql.LengthEncodedString(data[pos:])
		if err != nil {
			return -1, mysql.NewDefaultError(mysql.ER_HANDSHAKE_ERROR)
		}

		// end of data
		if isNull {
			break
		}

		// reading keys or values
		if i%2 == 0 {
			key = string(str)
		} else {
			attrs[key] = string(str)
		}

		pos += strLen
		i++
	}

	c.attributes = attrs

	return pos, nil
}
