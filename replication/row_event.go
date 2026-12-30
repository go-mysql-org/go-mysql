package replication

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"math/bits"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/flate"
	"github.com/pingcap/errors"
	"github.com/shopspring/decimal"

	"github.com/go-mysql-org/go-mysql/compress"
	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/utils"
)

var errMissingTableMapEvent = errors.New("invalid table id, no corresponding table map event")

type TableMapEvent struct {
	flavor      string
	tableIDSize int

	TableID uint64

	Flags uint16

	Schema []byte
	Table  []byte

	ColumnCount uint64
	ColumnType  []byte
	ColumnMeta  []uint16

	// len = (ColumnCount + 7) / 8
	NullBitmap []byte

	/*
		The following are available only after MySQL-8.0.1 or MariaDB-10.5.0
		By default MySQL and MariaDB do not log the full row metadata.
		see:
			- https://dev.mysql.com/doc/refman/8.0/en/replication-options-binary-log.html#sysvar_binlog_row_metadata
			- https://mariadb.com/kb/en/replication-and-binary-log-system-variables/#binlog_row_metadata
	*/

	// SignednessBitmap stores signedness info for numeric columns.
	SignednessBitmap []byte

	// DefaultCharset/ColumnCharset stores collation info for character columns.

	// DefaultCharset[0] is the default collation of character columns.
	// For character columns that have different charset,
	// (character column index, column collation) pairs follows
	DefaultCharset []uint64
	// ColumnCharset contains collation sequence for all character columns
	ColumnCharset []uint64

	// SetStrValue stores values for set columns.
	SetStrValue       [][][]byte
	setStrValueString [][]string

	// EnumStrValue stores values for enum columns.
	EnumStrValue       [][][]byte
	enumStrValueString [][]string

	// ColumnName list all column names.
	ColumnName       [][]byte
	columnNameString []string // the same as ColumnName in string type, just for reuse

	// GeometryType stores real type for geometry columns.
	GeometryType []uint64

	// PrimaryKey is a sequence of column indexes of primary key.
	PrimaryKey []uint64

	// PrimaryKeyPrefix is the prefix length used for each column of primary key.
	// 0 means that the whole column length is used.
	PrimaryKeyPrefix []uint64

	// EnumSetDefaultCharset/EnumSetColumnCharset is similar to DefaultCharset/ColumnCharset but for enum/set columns.
	EnumSetDefaultCharset []uint64
	EnumSetColumnCharset  []uint64

	// VisibilityBitmap stores bits that are set if corresponding column is not invisible (MySQL 8.0.23+)
	VisibilityBitmap []byte

	optionalMetaDecodeFunc func(data []byte) (err error)
}

func (e *TableMapEvent) Decode(data []byte) error {
	pos := 0
	if len(data) < e.tableIDSize+2 {
		return errTableMapTruncated("table id and flags")
	}
	e.TableID = mysql.FixedLengthInt(data[0:e.tableIDSize])
	pos += e.tableIDSize

	e.Flags = binary.LittleEndian.Uint16(data[pos:])
	pos += 2

	if pos >= len(data) {
		return errTableMapTruncated("schema name")
	}
	schemaLength := data[pos]
	pos++

	// the name and its 0x00 terminator
	if len(data)-pos < int(schemaLength)+1 {
		return errTableMapTruncated("schema name")
	}
	e.Schema = data[pos : pos+int(schemaLength)]
	pos += int(schemaLength)

	// skip 0x00
	pos++

	if pos >= len(data) {
		return errTableMapTruncated("table name")
	}
	tableLength := data[pos]
	pos++

	if len(data)-pos < int(tableLength)+1 {
		return errTableMapTruncated("table name")
	}
	e.Table = data[pos : pos+int(tableLength)]
	pos += int(tableLength)

	// skip 0x00
	pos++

	var n int
	var ok bool
	if e.ColumnCount, n, ok = readLengthEncodedInt(data[pos:]); !ok {
		return errTableMapTruncated("column count")
	}
	pos += n

	if e.ColumnCount > uint64(len(data)-pos) {
		return errTableMapTruncated("column types")
	}
	e.ColumnType = data[pos : pos+int(e.ColumnCount)]
	pos += int(e.ColumnCount)

	var err error
	var metaData []byte
	if metaData, n, ok = readLengthEncodedString(data[pos:]); !ok {
		return errTableMapTruncated("column metadata")
	}

	if err = e.decodeMeta(metaData); err != nil {
		return errors.Trace(err)
	}

	pos += n

	nullBitmapSize := bitmapByteSize(int(e.ColumnCount))
	if len(data[pos:]) < nullBitmapSize {
		return errTableMapTruncated("NULL bitmap")
	}

	e.NullBitmap = data[pos : pos+nullBitmapSize]

	pos += nullBitmapSize

	if e.optionalMetaDecodeFunc != nil {
		if err = e.optionalMetaDecodeFunc(data[pos:]); err != nil {
			return err
		}
	} else {
		if err = e.decodeOptionalMeta(data[pos:]); err != nil {
			return err
		}
	}

	return nil
}

func bitmapByteSize(columnCount int) int {
	return (columnCount + 7) / 8
}

// errTableMapTruncated returns the error for a TABLE_MAP_EVENT that ends
// inside the named field, or whose field is longer than the rest of the event.
func errTableMapTruncated(field string) error {
	return fmt.Errorf("TableMapEvent: truncated %s: %w", field, io.ErrUnexpectedEOF)
}

// readLengthEncodedInt is mysql.LengthEncodedInt with a bounds check: ok is
// false when b is empty or ends inside the integer.
func readLengthEncodedInt(b []byte) (num uint64, n int, ok bool) {
	if len(b) == 0 {
		return 0, 0, false
	}
	switch b[0] {
	case 0xfc:
		n = 3
	case 0xfd:
		n = 4
	case 0xfe:
		n = 9
	default:
		n = 1
	}
	if len(b) < n {
		return 0, 0, false
	}
	num, _, n = mysql.LengthEncodedInt(b)
	return num, n, true
}

// readLengthEncodedString reads a length-encoded integer and that many bytes
// after it. n is the number of bytes consumed; ok is false when b is too short.
func readLengthEncodedString(b []byte) (v []byte, n int, ok bool) {
	l, n, ok := readLengthEncodedInt(b)
	if !ok || l > uint64(len(b)-n) {
		return nil, 0, false
	}
	end := n + int(l)
	return b[n:end:end], end, true
}

// see mysql sql/log_event.h
/*
	0 byte
	MYSQL_TYPE_DECIMAL
	MYSQL_TYPE_TINY
	MYSQL_TYPE_SHORT
	MYSQL_TYPE_LONG
	MYSQL_TYPE_NULL
	MYSQL_TYPE_TIMESTAMP
	MYSQL_TYPE_LONGLONG
	MYSQL_TYPE_INT24
	MYSQL_TYPE_DATE
	MYSQL_TYPE_TIME
	MYSQL_TYPE_DATETIME
	MYSQL_TYPE_YEAR

	1 byte
	MYSQL_TYPE_FLOAT
	MYSQL_TYPE_DOUBLE
	MYSQL_TYPE_BLOB
	MYSQL_TYPE_BLOB_COMPRESSED
	MYSQL_TYPE_GEOMETRY
	MYSQL_TYPE_VECTOR

	//maybe
	MYSQL_TYPE_TIME2
	MYSQL_TYPE_DATETIME2
	MYSQL_TYPE_TIMESTAMP2

	2 byte
	MYSQL_TYPE_VARCHAR
	MYSQL_TYPE_VARCHAR_COMPRESSED
	MYSQL_TYPE_BIT
	MYSQL_TYPE_NEWDECIMAL
	MYSQL_TYPE_VAR_STRING
	MYSQL_TYPE_STRING

	This enumeration value is only used internally and cannot exist in a binlog.
	MYSQL_TYPE_NEWDATE
	MYSQL_TYPE_ENUM
	MYSQL_TYPE_SET
	MYSQL_TYPE_TINY_BLOB
	MYSQL_TYPE_MEDIUM_BLOB
	MYSQL_TYPE_LONG_BLOB
*/
func (e *TableMapEvent) decodeMeta(data []byte) error {
	pos := 0
	e.ColumnMeta = make([]uint16, e.ColumnCount)
	for i, t := range e.ColumnType {
		switch t {
		case mysql.MYSQL_TYPE_STRING:
			if len(data)-pos < 2 {
				return errTableMapTruncated(fmt.Sprintf("metadata of column %d", i))
			}
			x := uint16(data[pos]) << 8 // real type
			x += uint16(data[pos+1])    // pack or field length
			e.ColumnMeta[i] = x
			pos += 2
		case mysql.MYSQL_TYPE_NEWDECIMAL:
			if len(data)-pos < 2 {
				return errTableMapTruncated(fmt.Sprintf("metadata of column %d", i))
			}
			x := uint16(data[pos]) << 8 // precision
			x += uint16(data[pos+1])    // decimals
			e.ColumnMeta[i] = x
			pos += 2
		case mysql.MYSQL_TYPE_VAR_STRING,
			mysql.MYSQL_TYPE_VARCHAR,
			mysql.MYSQL_TYPE_VARCHAR_COMPRESSED,
			mysql.MYSQL_TYPE_BIT:
			if len(data)-pos < 2 {
				return errTableMapTruncated(fmt.Sprintf("metadata of column %d", i))
			}
			e.ColumnMeta[i] = binary.LittleEndian.Uint16(data[pos:])
			pos += 2
		case mysql.MYSQL_TYPE_BLOB,
			mysql.MYSQL_TYPE_BLOB_COMPRESSED,
			mysql.MYSQL_TYPE_DOUBLE,
			mysql.MYSQL_TYPE_FLOAT,
			mysql.MYSQL_TYPE_GEOMETRY,
			mysql.MYSQL_TYPE_VECTOR,
			mysql.MYSQL_TYPE_JSON:
			if len(data)-pos < 1 {
				return errTableMapTruncated(fmt.Sprintf("metadata of column %d", i))
			}
			e.ColumnMeta[i] = uint16(data[pos])
			pos++
		case mysql.MYSQL_TYPE_TIME2,
			mysql.MYSQL_TYPE_DATETIME2,
			mysql.MYSQL_TYPE_TIMESTAMP2:
			if len(data)-pos < 1 {
				return errTableMapTruncated(fmt.Sprintf("metadata of column %d", i))
			}
			e.ColumnMeta[i] = uint16(data[pos])
			pos++
		case mysql.MYSQL_TYPE_NEWDATE,
			mysql.MYSQL_TYPE_ENUM,
			mysql.MYSQL_TYPE_SET,
			mysql.MYSQL_TYPE_TINY_BLOB,
			mysql.MYSQL_TYPE_MEDIUM_BLOB,
			mysql.MYSQL_TYPE_LONG_BLOB:
			return errors.Errorf("unsupport type in binlog %d", t)
		default:
			e.ColumnMeta[i] = 0
		}
	}

	return nil
}

func (e *TableMapEvent) decodeOptionalMeta(data []byte) (err error) {
	pos := 0
	for pos < len(data) {
		// optional metadata fields are stored in Type, Length, Value(TLV) format
		// Type takes 1 byte. Length is a packed integer value. Values takes Length bytes
		t := data[pos]
		pos++

		v, n, ok := readLengthEncodedString(data[pos:])
		if !ok {
			return errTableMapTruncated(fmt.Sprintf("optional metadata field %d", t))
		}
		pos += n

		switch t {
		case TABLE_MAP_OPT_META_SIGNEDNESS:
			e.SignednessBitmap = v

		case TABLE_MAP_OPT_META_DEFAULT_CHARSET:
			e.DefaultCharset, err = e.decodeDefaultCharset(v)
			if err != nil {
				return err
			}

		case TABLE_MAP_OPT_META_COLUMN_CHARSET:
			e.ColumnCharset, err = e.decodeIntSeq(v)
			if err != nil {
				return err
			}

		case TABLE_MAP_OPT_META_COLUMN_NAME:
			if err = e.decodeColumnNames(v); err != nil {
				return err
			}

		case TABLE_MAP_OPT_META_SET_STR_VALUE:
			e.SetStrValue, err = e.decodeStrValue(v)
			if err != nil {
				return err
			}

		case TABLE_MAP_OPT_META_ENUM_STR_VALUE:
			e.EnumStrValue, err = e.decodeStrValue(v)
			if err != nil {
				return err
			}

		case TABLE_MAP_OPT_META_GEOMETRY_TYPE:
			e.GeometryType, err = e.decodeIntSeq(v)
			if err != nil {
				return err
			}

		case TABLE_MAP_OPT_META_SIMPLE_PRIMARY_KEY:
			if err = e.decodeSimplePrimaryKey(v); err != nil {
				return err
			}

		case TABLE_MAP_OPT_META_PRIMARY_KEY_WITH_PREFIX:
			if err = e.decodePrimaryKeyWithPrefix(v); err != nil {
				return err
			}

		case TABLE_MAP_OPT_META_ENUM_AND_SET_DEFAULT_CHARSET:
			e.EnumSetDefaultCharset, err = e.decodeDefaultCharset(v)
			if err != nil {
				return err
			}

		case TABLE_MAP_OPT_META_ENUM_AND_SET_COLUMN_CHARSET:
			e.EnumSetColumnCharset, err = e.decodeIntSeq(v)
			if err != nil {
				return err
			}

		case TABLE_MAP_OPT_META_COLUMN_VISIBILITY:
			e.VisibilityBitmap = v

		default:
			// Ignore for future extension
		}
	}

	return nil
}

func (e *TableMapEvent) decodeIntSeq(v []byte) (ret []uint64, err error) {
	p := 0
	for p < len(v) {
		i, n, ok := readLengthEncodedInt(v[p:])
		if !ok {
			return nil, errTableMapTruncated("integer in optional metadata")
		}
		p += n
		ret = append(ret, i)
	}
	return ret, err
}

func (e *TableMapEvent) decodeDefaultCharset(v []byte) (ret []uint64, err error) {
	ret, err = e.decodeIntSeq(v)
	if err != nil {
		return ret, err
	}
	if len(ret)%2 != 1 {
		return nil, errors.Errorf("Expect odd item in DefaultCharset but got %d", len(ret))
	}
	return ret, err
}

func (e *TableMapEvent) decodeColumnNames(v []byte) error {
	p := 0
	e.ColumnName = make([][]byte, 0, e.ColumnCount)
	for p < len(v) {
		n := int(v[p])
		p++
		if len(v)-p < n {
			return errTableMapTruncated("column name")
		}
		e.ColumnName = append(e.ColumnName, v[p:p+n])
		p += n
	}

	if len(e.ColumnName) != int(e.ColumnCount) {
		return errors.Errorf("Expect %d column names but got %d", e.ColumnCount, len(e.ColumnName))
	}
	return nil
}

func (e *TableMapEvent) decodeStrValue(v []byte) (ret [][][]byte, err error) {
	p := 0
	for p < len(v) {
		nVal, n, ok := readLengthEncodedInt(v[p:])
		if !ok {
			return nil, errTableMapTruncated("ENUM or SET value count")
		}
		p += n
		// every value takes at least one byte, its length
		if nVal > uint64(len(v)-p) {
			return nil, errTableMapTruncated("ENUM or SET values")
		}
		vals := make([][]byte, 0, int(nVal))
		for i := 0; i < int(nVal); i++ {
			val, n, ok := readLengthEncodedString(v[p:])
			if !ok {
				return nil, errTableMapTruncated("ENUM or SET value")
			}
			p += n
			vals = append(vals, val)
		}
		ret = append(ret, vals)
	}
	return ret, err
}

func (e *TableMapEvent) decodeSimplePrimaryKey(v []byte) error {
	p := 0
	for p < len(v) {
		i, n, ok := readLengthEncodedInt(v[p:])
		if !ok {
			return errTableMapTruncated("primary key")
		}
		e.PrimaryKey = append(e.PrimaryKey, i)
		e.PrimaryKeyPrefix = append(e.PrimaryKeyPrefix, 0)
		p += n
	}
	return nil
}

func (e *TableMapEvent) decodePrimaryKeyWithPrefix(v []byte) error {
	p := 0
	for p < len(v) {
		i, n, ok := readLengthEncodedInt(v[p:])
		if !ok {
			return errTableMapTruncated("primary key")
		}
		e.PrimaryKey = append(e.PrimaryKey, i)
		p += n
		i, n, ok = readLengthEncodedInt(v[p:])
		if !ok {
			return errTableMapTruncated("primary key prefix")
		}
		e.PrimaryKeyPrefix = append(e.PrimaryKeyPrefix, i)
		p += n
	}
	return nil
}

func (e *TableMapEvent) Dump(w io.Writer) {
	fmt.Fprintf(w, "TableID: %d\n", e.TableID)
	fmt.Fprintf(w, "TableID size: %d\n", e.tableIDSize)
	fmt.Fprintf(w, "Flags: %d\n", e.Flags)
	fmt.Fprintf(w, "Schema: %s\n", e.Schema)
	fmt.Fprintf(w, "Table: %s\n", e.Table)
	fmt.Fprintf(w, "Column count: %d\n", e.ColumnCount)
	fmt.Fprintf(w, "Column type: \n%s", hex.Dump(e.ColumnType))
	fmt.Fprintf(w, "NULL bitmap: \n%s", hex.Dump(e.NullBitmap))

	fmt.Fprintf(w, "Signedness bitmap: \n%s", hex.Dump(e.SignednessBitmap))
	fmt.Fprintf(w, "Default charset: %v\n", e.DefaultCharset)
	fmt.Fprintf(w, "Column charset: %v\n", e.ColumnCharset)
	fmt.Fprintf(w, "Set str value: %v\n", e.SetStrValueString())
	fmt.Fprintf(w, "Enum str value: %v\n", e.EnumStrValueString())
	fmt.Fprintf(w, "Column name: %v\n", e.ColumnNameString())
	fmt.Fprintf(w, "Geometry type: %v\n", e.GeometryType)
	fmt.Fprintf(w, "Primary key: %v\n", e.PrimaryKey)
	fmt.Fprintf(w, "Primary key prefix: %v\n", e.PrimaryKeyPrefix)
	fmt.Fprintf(w, "Enum/set default charset: %v\n", e.EnumSetDefaultCharset)
	fmt.Fprintf(w, "Enum/set column charset: %v\n", e.EnumSetColumnCharset)
	fmt.Fprintf(w, "Invisible Column bitmap: \n%s", hex.Dump(e.VisibilityBitmap))

	unsignedMap := e.UnsignedMap()
	fmt.Fprintf(w, "UnsignedMap: %#v\n", unsignedMap)

	collationMap := e.CollationMap()
	fmt.Fprintf(w, "CollationMap: %#v\n", collationMap)

	enumSetCollationMap := e.EnumSetCollationMap()
	fmt.Fprintf(w, "EnumSetCollationMap: %#v\n", enumSetCollationMap)

	enumStrValueMap := e.EnumStrValueMap()
	fmt.Fprintf(w, "EnumStrValueMap: %#v\n", enumStrValueMap)

	setStrValueMap := e.SetStrValueMap()
	fmt.Fprintf(w, "SetStrValueMap: %#v\n", setStrValueMap)

	geometryTypeMap := e.GeometryTypeMap()
	fmt.Fprintf(w, "GeometryTypeMap: %#v\n", geometryTypeMap)

	visibilityMap := e.VisibilityMap()
	fmt.Fprintf(w, "VisibilityMap: %#v\n", visibilityMap)

	nameMaxLen := 0
	for _, name := range e.ColumnName {
		if len(name) > nameMaxLen {
			nameMaxLen = len(name)
		}
	}
	nameFmt := "  %s"
	if nameMaxLen > 0 {
		nameFmt = fmt.Sprintf("  %%-%ds", nameMaxLen)
	}

	primaryKey := map[int]struct{}{}
	for _, pk := range e.PrimaryKey {
		primaryKey[int(pk)] = struct{}{}
	}

	fmt.Fprintf(w, "Columns: \n")
	for i := 0; i < int(e.ColumnCount); i++ {
		if len(e.ColumnName) == 0 {
			fmt.Fprintf(w, nameFmt, "<n/a>")
		} else {
			fmt.Fprintf(w, nameFmt, e.ColumnName[i])
		}

		fmt.Fprintf(w, "  type=%-3d", e.realType(i))

		if e.IsNumericColumn(i) {
			if len(unsignedMap) == 0 {
				fmt.Fprintf(w, "  unsigned=<n/a>")
			} else if unsignedMap[i] {
				fmt.Fprintf(w, "  unsigned=yes")
			} else {
				fmt.Fprintf(w, "  unsigned=no ")
			}
		}
		if e.IsCharacterColumn(i) {
			if len(collationMap) == 0 {
				fmt.Fprintf(w, "  collation=<n/a>")
			} else {
				fmt.Fprintf(w, "  collation=%d ", collationMap[i])
			}
		}
		if e.IsEnumColumn(i) {
			if len(enumSetCollationMap) == 0 {
				fmt.Fprintf(w, "  enum_collation=<n/a>")
			} else {
				fmt.Fprintf(w, "  enum_collation=%d", enumSetCollationMap[i])
			}

			if len(enumStrValueMap) == 0 {
				fmt.Fprintf(w, "  enum=<n/a>")
			} else {
				fmt.Fprintf(w, "  enum=%v", enumStrValueMap[i])
			}
		}
		if e.IsSetColumn(i) {
			if len(enumSetCollationMap) == 0 {
				fmt.Fprintf(w, "  set_collation=<n/a>")
			} else {
				fmt.Fprintf(w, "  set_collation=%d", enumSetCollationMap[i])
			}

			if len(setStrValueMap) == 0 {
				fmt.Fprintf(w, "  set=<n/a>")
			} else {
				fmt.Fprintf(w, "  set=%v", setStrValueMap[i])
			}
		}
		if e.IsGeometryColumn(i) {
			if len(geometryTypeMap) == 0 {
				fmt.Fprintf(w, "  geometry_type=<n/a>")
			} else {
				fmt.Fprintf(w, "  geometry_type=%v", geometryTypeMap[i])
			}
		}

		available, nullable := e.Nullable(i)
		if !available {
			fmt.Fprintf(w, "  null=<n/a>")
		} else if nullable {
			fmt.Fprintf(w, "  null=yes")
		} else {
			fmt.Fprintf(w, "  null=no ")
		}

		if _, ok := primaryKey[i]; ok {
			fmt.Fprintf(w, "  pri")
		}

		fmt.Fprintf(w, "\n")
	}

	fmt.Fprintln(w)
}

// Nullable returns the nullablity of the i-th column.
// If null bits are not available, available is false.
// i must be in range [0, ColumnCount).
func (e *TableMapEvent) Nullable(i int) (available, nullable bool) {
	if len(e.NullBitmap) == 0 {
		return available, nullable
	}
	return true, e.NullBitmap[i/8]&(1<<uint(i%8)) != 0
}

// SetStrValueString returns values for set columns as string slices.
// nil is returned if not available or no set columns at all.
func (e *TableMapEvent) SetStrValueString() [][]string {
	if e.setStrValueString == nil {
		if len(e.SetStrValue) == 0 {
			return nil
		}
		e.setStrValueString = make([][]string, len(e.SetStrValue))
		for i, vals := range e.SetStrValue {
			e.setStrValueString[i] = e.bytesSlice2StrSlice(vals)
		}
	}
	return e.setStrValueString
}

// EnumStrValueString returns values for enum columns as string slices.
// nil is returned if not available or no enum columns at all.
func (e *TableMapEvent) EnumStrValueString() [][]string {
	if e.enumStrValueString == nil {
		if len(e.EnumStrValue) == 0 {
			return nil
		}
		e.enumStrValueString = make([][]string, len(e.EnumStrValue))
		for i, vals := range e.EnumStrValue {
			e.enumStrValueString[i] = e.bytesSlice2StrSlice(vals)
		}
	}
	return e.enumStrValueString
}

// ColumnNameString returns column names as string slice.
// nil is returned if not available.
func (e *TableMapEvent) ColumnNameString() []string {
	if e.columnNameString == nil {
		e.columnNameString = e.bytesSlice2StrSlice(e.ColumnName)
	}
	return e.columnNameString
}

func (e *TableMapEvent) bytesSlice2StrSlice(src [][]byte) []string {
	if src == nil {
		return nil
	}
	ret := make([]string, len(src))
	for i, item := range src {
		ret[i] = string(item)
	}
	return ret
}

// UnsignedMap returns a map: column index -> unsigned.
// Note that only numeric columns will be returned.
// nil is returned if not available or no numeric columns at all.
func (e *TableMapEvent) UnsignedMap() map[int]bool {
	if len(e.SignednessBitmap) == 0 {
		return nil
	}
	ret := make(map[int]bool)
	i := 0
	for _, field := range e.SignednessBitmap {
		for c := 0x80; c != 0; {
			if e.IsNumericColumn(i) {
				ret[i] = field&byte(c) != 0
				c >>= 1
			}
			i++
			if i >= int(e.ColumnCount) {
				return ret
			}
		}
	}
	return ret
}

// CollationMap returns a map: column index -> collation id.
// Note that only character columns will be returned.
// nil is returned if not available or no character columns at all.
func (e *TableMapEvent) CollationMap() map[int]uint64 {
	return e.collationMap(e.IsCharacterColumn, e.DefaultCharset, e.ColumnCharset)
}

// EnumSetCollationMap returns a map: column index -> collation id.
// Note that only enum or set columns will be returned.
// nil is returned if not available or no enum/set columns at all.
func (e *TableMapEvent) EnumSetCollationMap() map[int]uint64 {
	return e.collationMap(e.IsEnumOrSetColumn, e.EnumSetDefaultCharset, e.EnumSetColumnCharset)
}

func (e *TableMapEvent) collationMap(includeType func(int) bool, defaultCharset, columnCharset []uint64) map[int]uint64 {
	if len(defaultCharset) != 0 {
		defaultCollation := defaultCharset[0]

		// character column index -> collation
		collations := make(map[int]uint64)
		for i := 1; i < len(defaultCharset); i += 2 {
			collations[int(defaultCharset[i])] = defaultCharset[i+1]
		}

		p := 0
		ret := make(map[int]uint64)
		for i := 0; i < int(e.ColumnCount); i++ {
			if !includeType(i) {
				continue
			}

			if collation, ok := collations[p]; ok {
				ret[i] = collation
			} else {
				ret[i] = defaultCollation
			}
			p++
		}

		return ret
	}

	if len(columnCharset) != 0 {
		p := 0
		ret := make(map[int]uint64)
		for i := 0; i < int(e.ColumnCount); i++ {
			if !includeType(i) {
				continue
			}

			ret[i] = columnCharset[p]
			p++
		}

		return ret
	}

	return nil
}

// EnumStrValueMap returns a map: column index -> enum string value.
// Note that only enum columns will be returned.
// nil is returned if not available or no enum columns at all.
func (e *TableMapEvent) EnumStrValueMap() map[int][]string {
	return e.strValueMap(e.IsEnumColumn, e.EnumStrValueString())
}

// SetStrValueMap returns a map: column index -> set string value.
// Note that only set columns will be returned.
// nil is returned if not available or no set columns at all.
func (e *TableMapEvent) SetStrValueMap() map[int][]string {
	return e.strValueMap(e.IsSetColumn, e.SetStrValueString())
}

func (e *TableMapEvent) strValueMap(includeType func(int) bool, strValue [][]string) map[int][]string {
	if len(strValue) == 0 {
		return nil
	}
	p := 0
	ret := make(map[int][]string)
	for i := 0; i < int(e.ColumnCount); i++ {
		if !includeType(i) {
			continue
		}
		ret[i] = strValue[p]
		p++
	}
	return ret
}

// GeometryTypeMap returns a map: column index -> geometry type.
// Note that only geometry columns will be returned.
// nil is returned if not available or no geometry columns at all.
func (e *TableMapEvent) GeometryTypeMap() map[int]uint64 {
	if len(e.GeometryType) == 0 {
		return nil
	}
	p := 0
	ret := make(map[int]uint64)
	for i := 0; i < int(e.ColumnCount); i++ {
		if !e.IsGeometryColumn(i) {
			continue
		}

		ret[i] = e.GeometryType[p]
		p++
	}
	return ret
}

// VisibilityMap returns a map: column index -> visiblity.
// Invisible column was introduced in MySQL 8.0.23
// nil is returned if not available.
func (e *TableMapEvent) VisibilityMap() map[int]bool {
	if len(e.VisibilityBitmap) == 0 {
		return nil
	}
	ret := make(map[int]bool, len(e.VisibilityBitmap)*8)
	i := 0
	for _, field := range e.VisibilityBitmap {
		for c := 0x80; c != 0; c >>= 1 {
			ret[i] = field&byte(c) != 0
			i++
			if uint64(i) >= e.ColumnCount {
				return ret
			}
		}
	}
	return ret
}

// Below realType and IsXXXColumn are base from:
//   table_def::type in sql/rpl_utility.h
//   Table_map_log_event::print_columns in mysql-8.0/sql/log_event.cc and mariadb-10.5/sql/log_event_client.cc

func (e *TableMapEvent) realType(i int) byte {
	typ := e.ColumnType[i]

	switch typ {
	case mysql.MYSQL_TYPE_STRING:
		rtyp := byte(e.ColumnMeta[i] >> 8)
		if rtyp == mysql.MYSQL_TYPE_ENUM || rtyp == mysql.MYSQL_TYPE_SET {
			return rtyp
		}

	case mysql.MYSQL_TYPE_DATE:
		return mysql.MYSQL_TYPE_NEWDATE
	}

	return typ
}

func (e *TableMapEvent) IsNumericColumn(i int) bool {
	switch e.realType(i) {
	case mysql.MYSQL_TYPE_TINY,
		mysql.MYSQL_TYPE_SHORT,
		mysql.MYSQL_TYPE_INT24,
		mysql.MYSQL_TYPE_LONG,
		mysql.MYSQL_TYPE_LONGLONG,
		mysql.MYSQL_TYPE_DECIMAL,
		mysql.MYSQL_TYPE_NEWDECIMAL,
		mysql.MYSQL_TYPE_FLOAT,
		mysql.MYSQL_TYPE_DOUBLE,
		mysql.MYSQL_TYPE_YEAR:
		return true

	default:
		return false
	}
}

// IsCharacterColumn returns true if the column type is considered as character type.
// Note that JSON/GEOMETRY types are treated as character type in mariadb.
// (JSON is an alias for LONGTEXT in mariadb: https://mariadb.com/kb/en/json-data-type/)
func (e *TableMapEvent) IsCharacterColumn(i int) bool {
	switch e.realType(i) {
	case mysql.MYSQL_TYPE_STRING,
		mysql.MYSQL_TYPE_VAR_STRING,
		mysql.MYSQL_TYPE_VARCHAR,
		mysql.MYSQL_TYPE_VARCHAR_COMPRESSED,
		mysql.MYSQL_TYPE_BLOB,
		mysql.MYSQL_TYPE_BLOB_COMPRESSED:
		return true

	case mysql.MYSQL_TYPE_GEOMETRY:
		if e.flavor == "mariadb" {
			return true
		}
		return false

	default:
		return false
	}
}

func (e *TableMapEvent) IsEnumColumn(i int) bool {
	return e.realType(i) == mysql.MYSQL_TYPE_ENUM
}

func (e *TableMapEvent) IsSetColumn(i int) bool {
	return e.realType(i) == mysql.MYSQL_TYPE_SET
}

func (e *TableMapEvent) IsGeometryColumn(i int) bool {
	return e.realType(i) == mysql.MYSQL_TYPE_GEOMETRY
}

func (e *TableMapEvent) IsEnumOrSetColumn(i int) bool {
	rtyp := e.realType(i)
	return rtyp == mysql.MYSQL_TYPE_ENUM || rtyp == mysql.MYSQL_TYPE_SET
}

// JsonColumnCount returns the number of JSON columns in this table
//
//nolint:revive // exported method renamed would be a breaking API change
func (e *TableMapEvent) JsonColumnCount() uint64 {
	count := uint64(0)
	for _, t := range e.ColumnType {
		if t == mysql.MYSQL_TYPE_JSON {
			count++
		}
	}

	return count
}

// RowsEventStmtEndFlag is set in the end of the statement.
const RowsEventStmtEndFlag = 0x01

// RowsEvent represents a MySQL rows event like DELETE_ROWS_EVENT,
// UPDATE_ROWS_EVENT, etc.
// RowsEvent.Rows holds the decoded rows. The Go types of the column values
// are:
//   - mysql.MYSQL_TYPE_NULL: nil
//   - mysql.MYSQL_TYPE_LONG: int32 / uint32
//   - mysql.MYSQL_TYPE_TINY: int8 / uint8
//   - mysql.MYSQL_TYPE_SHORT: int16 / uint16
//   - mysql.MYSQL_TYPE_INT24: int32 / uint32
//   - mysql.MYSQL_TYPE_LONGLONG: int64 / uint64
//   - mysql.MYSQL_TYPE_NEWDECIMAL: string / "github.com/shopspring/decimal".Decimal
//   - mysql.MYSQL_TYPE_FLOAT: float32
//   - mysql.MYSQL_TYPE_DOUBLE: float64
//   - mysql.MYSQL_TYPE_BIT: int64
//   - mysql.MYSQL_TYPE_TIMESTAMP: string / time.Time
//   - mysql.MYSQL_TYPE_TIMESTAMP2: string / time.Time
//   - mysql.MYSQL_TYPE_DATETIME: string / time.Time
//   - mysql.MYSQL_TYPE_DATETIME2: string / time.Time
//   - mysql.MYSQL_TYPE_TIME: string
//   - mysql.MYSQL_TYPE_TIME2: string
//   - mysql.MYSQL_TYPE_DATE: string
//   - mysql.MYSQL_TYPE_YEAR: int
//   - mysql.MYSQL_TYPE_ENUM: int64
//   - mysql.MYSQL_TYPE_SET: int64
//   - mysql.MYSQL_TYPE_BLOB: []byte
//   - mysql.MYSQL_TYPE_VARCHAR: string
//   - mysql.MYSQL_TYPE_VAR_STRING: string
//   - mysql.MYSQL_TYPE_STRING: string
//   - mysql.MYSQL_TYPE_JSON: string / replication.JSONBinary / []byte / replication.JsonDiffs
//   - mysql.MYSQL_TYPE_GEOMETRY: []byte
//   - mysql.MYSQL_TYPE_VECTOR: []byte
//   - mysql.MYSQL_TYPE_VARCHAR_COMPRESSED: string, decompressed
//   - mysql.MYSQL_TYPE_BLOB_COMPRESSED: []byte, decompressed
//
// The integer types are unsigned for an UNSIGNED column. That needs the
// column signedness from the table map event ([TableMapEvent.SignednessBitmap],
// logged with binlog_row_metadata MINIMAL or FULL). Without it, for example
// on MySQL 5.7, on MariaDB with the default binlog_row_metadata, or when
// TableMapOptionalMetaDecodeFunc is set, which replaces the default decoding,
// every integer column is decoded as signed: an UNSIGNED value above the
// signed maximum of its column type comes back as a negative number.
//
// The string and []byte values of CHAR, VARCHAR, BINARY, VARBINARY, TEXT,
// BLOB, GEOMETRY and VECTOR columns, and [JSONBinary] values, are not copies:
// they share memory with the buffer the rows were decoded from, which is
// [BinlogEvent.RawData] except for a MariaDB compressed rows event. Treat that
// buffer and these values as read-only. Keeping one value keeps the whole
// buffer in memory, and for an event inside a [TransactionPayloadEvent] the
// whole decompressed payload; copy the value with [strings.Clone] or
// [bytes.Clone] to avoid that.
type RowsEvent struct {
	// 0, 1, 2
	Version int

	tableIDSize int
	tables      map[uint64]*TableMapEvent
	needBitmap2 bool

	// for mariadb *_COMPRESSED_EVENT_V1
	compressed       bool
	decompressedSize int

	// raw event type associated with a RowsEvent
	eventType EventType

	Table *TableMapEvent

	TableID uint64

	Flags uint16

	// if version == 2
	// Use when DataLen value is greater than 2
	NdbFormat byte
	NdbData   []byte

	PartitionId       uint16 //nolint:revive // exported field renamed would be a breaking API change
	SourcePartitionId uint16 //nolint:revive // exported field renamed would be a breaking API change

	// lenenc_int
	ColumnCount uint64

	/*
		By default MySQL and MariaDB log the full row image.
		see
			- https://dev.mysql.com/doc/refman/8.0/en/replication-options-binary-log.html#sysvar_binlog_row_image
			- https://mariadb.com/kb/en/replication-and-binary-log-system-variables/#binlog_row_image

		ColumnBitmap1, ColumnBitmap2 and SkippedColumns are not set on the full row image.
	*/

	// len = (ColumnCount + 7) / 8
	ColumnBitmap1 []byte

	// if UPDATE_ROWS_EVENTv1 or v2, or PARTIAL_UPDATE_ROWS_EVENT
	// len = (ColumnCount + 7) / 8
	ColumnBitmap2 []byte

	// rows: all return types from RowsEvent.decodeValue()
	Rows           [][]any
	SkippedColumns [][]int

	parseTime                bool
	timestampStringLocation  *time.Location
	useDecimal               bool
	useFloatWithTrailingZero bool
	renderJSONAsMySQLText    bool
	jsonAsBinary             bool
	ignoreJSONDecodeErr      bool
}

// EnumRowsEventType is an abridged type describing the operation which triggered the given RowsEvent.
type EnumRowsEventType byte

const (
	EnumRowsEventTypeUnknown = EnumRowsEventType(iota)
	EnumRowsEventTypeInsert
	EnumRowsEventTypeUpdate
	EnumRowsEventTypeDelete
	// EnumRowsEventTypePartialUpdate is a PARTIAL_UPDATE_ROWS_EVENT. MySQL
	// writes it instead of UPDATE_ROWS_EVENT for every row-based UPDATE
	// while binlog_row_value_options=PARTIAL_JSON is set, also for an UPDATE
	// that changes no JSON column. A JSON column in its after images can
	// hold a JSON diff instead of the full document.
	EnumRowsEventTypePartialUpdate
)

func (t EnumRowsEventType) String() string {
	switch t {
	case EnumRowsEventTypeInsert:
		return "insert"
	case EnumRowsEventTypeUpdate:
		return "update"
	case EnumRowsEventTypeDelete:
		return "delete"
	case EnumRowsEventTypePartialUpdate:
		return "partial update"
	default:
		return fmt.Sprintf("unknown (%d)", t)
	}
}

// EnumRowImageType is allowed types for every row in mysql binlog.
// See https://github.com/mysql/mysql-server/blob/1bfe02bdad6604d54913c62614bde57a055c8332/sql/rpl_record.h#L39
// enum class enum_row_image_type { WRITE_AI, UPDATE_BI, UPDATE_AI, DELETE_BI };
type EnumRowImageType byte

const (
	EnumRowImageTypeWriteAI = EnumRowImageType(iota)
	EnumRowImageTypeUpdateBI
	EnumRowImageTypeUpdateAI
	EnumRowImageTypeDeleteBI
)

func (t EnumRowImageType) String() string {
	switch t {
	case EnumRowImageTypeWriteAI:
		return "WriteAI"
	case EnumRowImageTypeUpdateBI:
		return "UpdateBI"
	case EnumRowImageTypeUpdateAI:
		return "UpdateAI"
	case EnumRowImageTypeDeleteBI:
		return "DeleteBI"
	default:
		return fmt.Sprintf("(%d)", t)
	}
}

// Bits for binlog_row_value_options sysvar
type EnumBinlogRowValueOptions byte

//nolint:revive // exported constant renamed would be a breaking API change
const (
	// Store JSON updates in partial form
	EnumBinlogRowValueOptionsPartialJsonUpdates = EnumBinlogRowValueOptions(iota + 1)
)

// errRowsEventTruncated returns the error for a rows event whose header ends
// inside the named field, or whose field is longer than the rest of the event.
func errRowsEventTruncated(field string) error {
	return fmt.Errorf("RowsEvent: truncated %s: %w", field, io.ErrUnexpectedEOF)
}

func (e *RowsEvent) DecodeHeader(data []byte) (int, error) {
	pos := 0
	if len(data) < e.tableIDSize+2 {
		return 0, errRowsEventTruncated("table id and flags")
	}
	e.TableID = mysql.FixedLengthInt(data[0:e.tableIDSize])
	pos += e.tableIDSize

	e.Flags = binary.LittleEndian.Uint16(data[pos:])
	pos += 2

	if e.Version == 2 {
		if len(data) < pos+2 {
			return 0, errRowsEventTruncated("extra data length")
		}
		// The length counts its own 2 bytes.
		dataLen := int(binary.LittleEndian.Uint16(data[pos:]))
		pos += 2
		if dataLen < 2 {
			return 0, errors.Errorf("RowsEvent: invalid extra data length %d", dataLen)
		}
		if len(data) < pos+dataLen-2 {
			return 0, errRowsEventTruncated("extra data")
		}
		if dataLen > 2 {
			err := e.decodeExtraData(data[pos : pos+dataLen-2])
			if err != nil {
				return 0, err
			}
		}
		pos += dataLen - 2
	}

	var n int
	var ok bool
	e.ColumnCount, n, ok = readLengthEncodedInt(data[pos:])
	if !ok {
		return 0, errRowsEventTruncated("column count")
	}
	pos += n

	// Compare and divide in uint64: a large column count overflows int.
	if e.ColumnCount > uint64(len(data)-pos)*8 {
		return 0, errRowsEventTruncated("column bitmap")
	}
	bitCount := int((e.ColumnCount + 7) / 8)
	e.ColumnBitmap1 = data[pos : pos+bitCount]
	pos += bitCount

	if e.needBitmap2 {
		if len(data)-pos < bitCount {
			return 0, errRowsEventTruncated("after image column bitmap")
		}
		e.ColumnBitmap2 = data[pos : pos+bitCount]
		pos += bitCount
	}

	e.Table, ok = e.tables[e.TableID]
	if !ok {
		if len(e.tables) > 0 {
			return 0, errors.Errorf("invalid table id %d, no corresponding table map event", e.TableID)
		}
		return 0, errors.Annotatef(errMissingTableMapEvent, "table id %d", e.TableID)
	}
	return pos, nil
}

// decodeExtraData decodes the extra data of a version 2 rows event, without
// its length: a type code and the info of that type. data is not empty.
func (e *RowsEvent) decodeExtraData(data []byte) error {
	switch data[0] {
	case ENUM_EXTRA_ROW_INFO_TYPECODE_NDB:
		// A length that counts itself and the format byte, the format, and
		// the NDB data.
		if len(data) < 2 {
			return errRowsEventTruncated("NDB extra row info")
		}
		ndbLength := int(data[1])
		if ndbLength < 2 {
			return errors.Errorf("RowsEvent: invalid NDB extra row info length %d", ndbLength)
		}
		if len(data) < 1+ndbLength {
			return errRowsEventTruncated("NDB extra row info")
		}
		e.NdbFormat = data[2]
		e.NdbData = data[3 : 1+ndbLength]
	case ENUM_EXTRA_ROW_INFO_TYPECODE_PARTITION:
		if e.eventType == UPDATE_ROWS_EVENTv1 || e.eventType == UPDATE_ROWS_EVENTv2 || e.eventType == PARTIAL_UPDATE_ROWS_EVENT {
			if len(data) < 5 {
				return errRowsEventTruncated("partition ids")
			}
			e.PartitionId = binary.LittleEndian.Uint16(data[1:])
			e.SourcePartitionId = binary.LittleEndian.Uint16(data[3:])
		} else {
			if len(data) < 3 {
				return errRowsEventTruncated("partition id")
			}
			e.PartitionId = binary.LittleEndian.Uint16(data[1:])
		}
	}
	return nil
}

func (e *RowsEvent) DecodeData(pos int, data []byte) (err2 error) {
	// Recover before anything reads data, the decompression included.
	defer func() {
		if r := recover(); r != nil {
			err2 = e.decodePanicError(r, pos, len(data))
		}
	}()

	if e.compressed {
		data, err2 = mysql.DecompressMariadbData(data[pos:])
		if err2 != nil {
			return err2
		}
		e.decompressedSize = cap(data)
		pos = 0
	}
	// Without spare capacity, a length in the data that is too long cannot
	// read what follows the event in its buffer.
	data = slices.Clip(data)

	// Rows_log_event::print_verbose()

	// Pre-allocate memory for rows: before image + (optional) after image
	rowsLen := 1
	if e.needBitmap2 {
		rowsLen++
	}
	e.SkippedColumns = make([][]int, 0, rowsLen)
	e.Rows = make([][]any, 0, rowsLen)

	var rowImageType EnumRowImageType
	switch e.eventType {
	case WRITE_ROWS_EVENTv0, WRITE_ROWS_EVENTv1, WRITE_ROWS_EVENTv2, MARIADB_WRITE_ROWS_COMPRESSED_EVENT_V1:
		rowImageType = EnumRowImageTypeWriteAI
	case DELETE_ROWS_EVENTv0, DELETE_ROWS_EVENTv1, DELETE_ROWS_EVENTv2, MARIADB_DELETE_ROWS_COMPRESSED_EVENT_V1:
		rowImageType = EnumRowImageTypeDeleteBI
	default:
		rowImageType = EnumRowImageTypeUpdateBI
	}

	// ... repeat rows until event-end
	for pos < len(data) {
		n, err := e.decodeRow(data[pos:], rowImageType)
		if err != nil {
			return errors.Trace(err)
		}
		// One image can take no bytes (an after image with no columns), but a
		// whole row cannot, or the loop would never advance.
		if n == 0 {
			return errors.Errorf("rows event has data after a row that takes no bytes (%s, column count %d, row offset %d, data length %d)",
				e.eventType, e.ColumnCount, pos, len(data))
		}
		pos += n
	}

	return nil
}

// decodeRow decodes one row: the before image, plus the after image for
// UPDATE events. It returns the number of bytes the row used.
func (e *RowsEvent) decodeRow(data []byte, rowImageType EnumRowImageType) (int, error) {
	n, err := e.decodeImage(data, e.ColumnBitmap1, rowImageType)
	if err != nil || !e.needBitmap2 {
		return n, err
	}
	m, err := e.decodeImage(data[n:], e.ColumnBitmap2, EnumRowImageTypeUpdateAI)
	return n + m, err
}

// decodePanicError returns the error for a panic recovered in DecodeData. pos
// is where the current row starts in the buffer being decoded: data as
// passed to DecodeData, or the decompressed row data of a MariaDB compressed
// event. The message leaves out the event data, the decoded rows and the
// table map, because they hold row values and errors often end up in logs.
// A panic value that is an error is wrapped, so it stays in the error chain.
func (e *RowsEvent) decodePanicError(r any, pos, dataLen int) error {
	cause, ok := r.(error)
	if !ok {
		cause = errors.Errorf("%v", r)
	}
	table := "<nil>"
	if e.Table != nil {
		table = fmt.Sprintf("%q.%q", e.Table.Schema, e.Table.Table)
	}
	return errors.Annotatef(cause, "parse rows event panic (%s, table %s, table id %d, column count %d, row images decoded %d, row offset %d, data length %d)",
		e.eventType, table, e.TableID, e.ColumnCount, len(e.Rows), pos, dataLen)
}

func (e *RowsEvent) Decode(data []byte) error {
	pos, err := e.DecodeHeader(data)
	if err != nil {
		return err
	}
	return e.DecodeData(pos, data)
}

// Type returns the operation that triggered the event. A
// PARTIAL_UPDATE_ROWS_EVENT returns EnumRowsEventTypePartialUpdate, not
// EnumRowsEventTypeUpdate.
func (e *RowsEvent) Type() EnumRowsEventType {
	switch e.eventType {
	case WRITE_ROWS_EVENTv0, WRITE_ROWS_EVENTv1, WRITE_ROWS_EVENTv2, MARIADB_WRITE_ROWS_COMPRESSED_EVENT_V1:
		return EnumRowsEventTypeInsert
	case UPDATE_ROWS_EVENTv0, UPDATE_ROWS_EVENTv1, UPDATE_ROWS_EVENTv2, MARIADB_UPDATE_ROWS_COMPRESSED_EVENT_V1:
		return EnumRowsEventTypeUpdate
	case DELETE_ROWS_EVENTv0, DELETE_ROWS_EVENTv1, DELETE_ROWS_EVENTv2, MARIADB_DELETE_ROWS_COMPRESSED_EVENT_V1:
		return EnumRowsEventTypeDelete
	case PARTIAL_UPDATE_ROWS_EVENT:
		return EnumRowsEventTypePartialUpdate
	default:
		return EnumRowsEventTypeUnknown
	}
}

func isBitSet(bitmap []byte, i int) bool {
	return bitmap[i>>3]&(1<<(uint(i)&7)) > 0
}

func isBitSetIncr(bitmap []byte, i *int) bool {
	v := isBitSet(bitmap, *i)
	*i++
	return v
}

func (e *RowsEvent) decodeImage(data []byte, bitmap []byte, rowImageType EnumRowImageType) (int, error) {
	// Rows_log_event::print_verbose_one_row()

	pos := 0

	var isPartialJSONUpdate bool

	var partialBitmap []byte
	if e.eventType == PARTIAL_UPDATE_ROWS_EVENT && rowImageType == EnumRowImageTypeUpdateAI {
		binlogRowValueOptions, _, n := mysql.LengthEncodedInt(data[pos:]) // binlog_row_value_options
		pos += n
		isPartialJSONUpdate = EnumBinlogRowValueOptions(binlogRowValueOptions)&EnumBinlogRowValueOptionsPartialJsonUpdates != 0
		if isPartialJSONUpdate {
			byteCount := bitmapByteSize(int(e.Table.JsonColumnCount()))
			partialBitmap = data[pos : pos+byteCount]
			pos += byteCount
		}
	}

	row := make([]any, e.ColumnCount)

	// refer: https://github.com/alibaba/canal/blob/c3e38e50e269adafdd38a48c63a1740cde304c67/dbsync/src/main/java/com/taobao/tddl/dbsync/binlog/event/RowsLogBuffer.java#L63
	count := 0
	col := 0
	for ; col+8 <= int(e.ColumnCount); col += 8 {
		count += bits.OnesCount8(bitmap[col>>3])
	}
	if col < int(e.ColumnCount) {
		count += bits.OnesCount8(bitmap[col>>3] & byte((1<<(int(e.ColumnCount)-col))-1))
	}
	skips := make([]int, 0, int(e.ColumnCount)-count)
	count = bitmapByteSize(count)

	nullBitmap := data[pos : pos+count]
	pos += count

	partialBitmapIndex := 0
	nullBitmapIndex := 0
	numericIndex := 0

	for i := 0; i < int(e.ColumnCount); i++ {
		/*
		   Note: need to read partial bit before reading cols_bitmap, since
		   the partial_bits bitmap has a bit for every JSON column
		   regardless of whether it is included in the bitmap or not.
		*/
		isPartial := isPartialJSONUpdate &&
			(rowImageType == EnumRowImageTypeUpdateAI) &&
			(e.Table.ColumnType[i] == mysql.MYSQL_TYPE_JSON) &&
			isBitSetIncr(partialBitmap, &partialBitmapIndex)

		// Likewise, the signedness bitmap has a bit for every numeric
		// column, whether or not the column is in this image, most
		// significant bit first. Reading the bit here gives the same
		// result as UnsignedMap without building a map for every row
		// image. As there, a column after the last bit is signed, and so
		// is a column past the table map's column count, which
		// UnsignedMap checks only after column 0.
		isUnsigned := false
		if numericIndex/8 < len(e.Table.SignednessBitmap) &&
			(i == 0 || i < int(e.Table.ColumnCount)) && e.Table.IsNumericColumn(i) {
			isUnsigned = e.Table.SignednessBitmap[numericIndex/8]&(0x80>>(numericIndex%8)) != 0
			numericIndex++
		}

		if !isBitSet(bitmap, i) {
			skips = append(skips, i)
			continue
		}

		if isBitSetIncr(nullBitmap, &nullBitmapIndex) {
			row[i] = nil
			continue
		}

		var n int
		var err error
		row[i], n, err = e.decodeValue(data[pos:], e.Table.ColumnType[i], e.Table.ColumnMeta[i], isPartial, isUnsigned)
		if err != nil {
			return 0, err
		}
		pos += n
	}

	e.Rows = append(e.Rows, row)
	e.SkippedColumns = append(e.SkippedColumns, skips)
	return pos, nil
}

func (e *RowsEvent) parseFracTime(t any) any {
	v, ok := t.(fracTime)
	if !ok {
		return t
	}

	if !e.parseTime {
		// Don't parse time, return string directly
		return v.String()
	}

	// return Golang time directly
	return v.Time
}

// see mysql sql/log_event.cc log_event_print_value
func (e *RowsEvent) decodeValue(data []byte, tp byte, meta uint16, isPartial bool, isUnsigned bool) (v any, n int, err error) {
	length := 0

	if tp == mysql.MYSQL_TYPE_STRING {
		if meta >= 256 {
			b0 := uint8(meta >> 8)
			b1 := uint8(meta & 0xFF)

			if b0&0x30 != 0x30 {
				length = int(uint16(b1) | (uint16((b0&0x30)^0x30) << 4))
				tp = b0 | 0x30
			} else {
				length = int(meta & 0xFF)
				tp = b0
			}
		} else {
			length = int(meta)
		}
	}

	switch tp {
	case mysql.MYSQL_TYPE_NULL:
		return nil, 0, nil
	case mysql.MYSQL_TYPE_LONG:
		n = 4
		if isUnsigned {
			v = mysql.ParseBinaryUint32(data)
		} else {
			v = mysql.ParseBinaryInt32(data)
		}
	case mysql.MYSQL_TYPE_TINY:
		n = 1
		if isUnsigned {
			v = mysql.ParseBinaryUint8(data)
		} else {
			v = mysql.ParseBinaryInt8(data)
		}
	case mysql.MYSQL_TYPE_SHORT:
		n = 2
		if isUnsigned {
			v = mysql.ParseBinaryUint16(data)
		} else {
			v = mysql.ParseBinaryInt16(data)
		}
	case mysql.MYSQL_TYPE_INT24:
		n = 3
		if isUnsigned {
			v = mysql.ParseBinaryUint24(data)
		} else {
			v = mysql.ParseBinaryInt24(data)
		}
	case mysql.MYSQL_TYPE_LONGLONG:
		n = 8
		if isUnsigned {
			v = mysql.ParseBinaryUint64(data)
		} else {
			v = mysql.ParseBinaryInt64(data)
		}
	case mysql.MYSQL_TYPE_NEWDECIMAL:
		prec := uint8(meta >> 8)
		scale := uint8(meta & 0xFF)
		v, n, err = decodeDecimal(data, int(prec), int(scale), e.useDecimal)
	case mysql.MYSQL_TYPE_FLOAT:
		n = 4
		v = mysql.ParseBinaryFloat32(data)
	case mysql.MYSQL_TYPE_DOUBLE:
		n = 8
		v = mysql.ParseBinaryFloat64(data)
	case mysql.MYSQL_TYPE_BIT:
		nbits := ((meta >> 8) * 8) + (meta & 0xFF)
		n = int(nbits+7) / 8

		// use int64 for bit
		v, err = decodeBit(data, int(nbits), n)
	case mysql.MYSQL_TYPE_TIMESTAMP:
		n = 4
		t := binary.LittleEndian.Uint32(data)
		if t == 0 {
			v = "0000-00-00 00:00:00"
		} else {
			v = e.parseFracTime(fracTime{
				Time:                    time.Unix(int64(t), 0),
				Dec:                     0,
				timestampStringLocation: e.timestampStringLocation,
			})
		}
	case mysql.MYSQL_TYPE_TIMESTAMP2:
		v, n, err = decodeTimestamp2(data, meta, e.timestampStringLocation)
		v = e.parseFracTime(v)
	case mysql.MYSQL_TYPE_DATETIME:
		n = 8
		i64 := binary.LittleEndian.Uint64(data)
		if i64 == 0 {
			v = "0000-00-00 00:00:00"
		} else {
			d := i64 / 1000000
			t := i64 % 1000000
			years := int(d / 10000)
			months := int(d%10000) / 100
			days := int(d % 100)
			hours := int(t / 10000)
			minutes := int(t%10000) / 100
			seconds := int(t % 100)
			if !e.parseTime || !validDate(years, months, days) {
				v = fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d",
					years, months, days, hours, minutes, seconds)
			} else {
				v = e.parseFracTime(fracTime{
					Time: time.Date(
						years,
						time.Month(months),
						days,
						hours,
						minutes,
						seconds,
						0,
						time.UTC,
					),
					Dec: 0,
				})
			}
		}
	case mysql.MYSQL_TYPE_DATETIME2:
		v, n, err = decodeDatetime2(data, meta, e.parseTime)
		v = e.parseFracTime(v)
	case mysql.MYSQL_TYPE_TIME:
		n = 3
		// The legacy TIME format is a signed 3-byte integer (hh*10000 + mm*100 + ss).
		i32 := mysql.ParseBinaryInt24(data)
		sign := ""
		if i32 < 0 {
			sign, i32 = "-", -i32
		}
		v = fmt.Sprintf("%s%02d:%02d:%02d", sign, i32/10000, (i32%10000)/100, i32%100)
	case mysql.MYSQL_TYPE_TIME2:
		v, n, err = decodeTime2(data, meta)
	case mysql.MYSQL_TYPE_DATE:
		n = 3
		i32 := uint32(mysql.FixedLengthInt(data[0:3]))
		if i32 == 0 {
			v = "0000-00-00"
		} else {
			v = fmt.Sprintf("%04d-%02d-%02d", i32/(16*32), i32/32%16, i32%32)
		}

	case mysql.MYSQL_TYPE_YEAR:
		n = 1
		year := int(data[0])
		if year == 0 {
			v = year
		} else {
			v = year + 1900
		}
	case mysql.MYSQL_TYPE_ENUM:
		l := meta & 0xFF
		switch l {
		case 1:
			v = int64(data[0])
			n = 1
		case 2:
			v = int64(binary.LittleEndian.Uint16(data))
			n = 2
		default:
			err = fmt.Errorf("unknown ENUM packlen=%d", l)
		}
	case mysql.MYSQL_TYPE_SET:
		n = int(meta & 0xFF)
		nbits := n * 8

		v, err = littleDecodeBit(data, nbits, n)
	case mysql.MYSQL_TYPE_BLOB:
		v, n, err = decodeBlob(data, meta)
	case mysql.MYSQL_TYPE_VARCHAR,
		mysql.MYSQL_TYPE_VAR_STRING:
		length = int(meta)
		v, n = decodeString(data, length)
	case mysql.MYSQL_TYPE_STRING:
		v, n = decodeString(data, length)
	case mysql.MYSQL_TYPE_VARCHAR_COMPRESSED:
		var s string
		s, n = decodeString(data, int(meta))
		var b []byte
		b, err = uncompressMariadbColumn(utils.StringToByteSlice(s), uint64(meta))
		v = utils.ByteSliceToString(b)
	case mysql.MYSQL_TYPE_BLOB_COMPRESSED:
		var b []byte
		b, n, err = decodeBlob(data, meta)
		if err == nil {
			// meta is the size of the length prefix, which limits the value.
			v, err = uncompressMariadbColumn(b, 1<<(8*meta)-1)
		}
	case mysql.MYSQL_TYPE_JSON:
		// Refer: https://github.com/shyiko/mysql-binlog-connector-java/blob/master/src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/AbstractRowsEventDataDeserializer.java#L404
		length = int(mysql.FixedLengthInt(data[0:meta]))
		n = length + int(meta)

		// A partial value is a diff vector, including one with no diffs.
		// Check it before the empty-document branch, which returns []byte{}.
		if isPartial {
			var diffs JsonDiffs
			diffs, err = decodeJSONPartialBinary(data[meta:n])
			if err == nil {
				v = diffs
			}
		} else if length == 0 {
			/*
			   See https://github.com/mysql/mysql-server/blob/7b6fb0753b428537410f5b1b8dc60e5ccabc9f70/sql-common/json_binary.cc#L1077

			   Each document should start with a one-byte type specifier, so an
			   empty document is invalid according to the format specification.
			   Empty documents may appear due to inserts using the IGNORE keyword
			   or with non-strict SQL mode, which will insert an empty string if
			   the value NULL is inserted into a NOT NULL column. We choose to
			   interpret empty values as the JSON null literal.

			   In our implementation (go-mysql) for backward compatibility we prefer return empty slice.
			*/
			v = []byte{}
		} else if e.jsonAsBinary {
			v = JSONBinary(data[meta:n:n])
		} else {
			var d []byte
			d, err = e.decodeJSONBinary(data[meta:n])
			if err == nil {
				v = utils.ByteSliceToString(d)
			}
		}
	case mysql.MYSQL_TYPE_GEOMETRY:
		// MySQL saves Geometry as Blob in binlog
		// Seem that the binary format is SRID (4 bytes) + WKB, outer can use
		// MySQL GeoFromWKB or others to create the geometry data.
		// Refer https://dev.mysql.com/doc/refman/5.7/en/gis-wkb-functions.html
		// I also find some go libs to handle WKB if possible
		// see https://github.com/twpayne/go-geom or https://github.com/paulmach/go.geo
		v, n, err = decodeBlob(data, meta)
	case mysql.MYSQL_TYPE_VECTOR:
		v, n, err = decodeBlob(data, meta)
	default:
		err = fmt.Errorf("unsupport type %d in binlog and don't know how to handle", tp)
	}

	return v, n, err
}

func decodeString(data []byte, length int) (v string, n int) {
	if length < 256 {
		length = int(data[0])

		n = length + 1
		v = utils.ByteSliceToString(data[1:n])
	} else {
		length = int(binary.LittleEndian.Uint16(data[0:]))
		n = length + 2
		v = utils.ByteSliceToString(data[2:n])
	}

	return v, n
}

var mariadbFlateReaderPool = sync.Pool{
	New: func() any { return flate.NewReader(nil) },
}

// uncompressMariadbColumn returns the value of a MariaDB COMPRESSED column as
// stored in a rows event, for a column of at most fieldLen bytes. An empty value
// takes no bytes. Otherwise bits 4-7 of the first byte are the compression
// method. For zlib, bits 0-2 are the number of bytes of the big-endian
// uncompressed length that follows, and bit 3 is set when the compressed data
// has no zlib wrapper, the server default.
//
// See Field_longstr::uncompress and uncompress_zlib in MariaDB, and its column
// compression documentation:
// https://github.com/MariaDB/server/blob/mariadb-11.4.14/sql/field.cc#L8634-L8667
// https://github.com/MariaDB/server/blob/mariadb-11.4.14/sql/field_comp.cc#L81-L133
// https://mariadb.com/docs/server/ha-and-performance/optimization-and-tuning/optimization-and-tuning-compression/storage-engine-independent-column-compression
func uncompressMariadbColumn(data []byte, fieldLen uint64) ([]byte, error) {
	if len(data) == 0 {
		return data, nil
	}

	switch method := data[0] >> 4; method {
	case mysql.MARIADB_COMPRESSED_AS_IS:
		return data[1:], nil
	case mysql.MARIADB_COMPRESSED_ZLIB:
	default:
		return nil, errors.Errorf("MariaDB compressed column: unknown compression method %d", method)
	}

	lenSize := int(data[0] & 0x07)
	if lenSize < 1 || lenSize > 4 || len(data) < 1+lenSize {
		return nil, errors.Errorf("MariaDB compressed column: invalid header %#02x of a %d-byte value", data[0], len(data))
	}
	size := mysql.BFixedLengthInt(data[1 : 1+lenSize])
	if size > fieldLen {
		return nil, errors.Errorf("MariaDB compressed column: declared length %d exceeds the field length %d", size, fieldLen)
	}

	var r io.ReadCloser
	var err error
	src := bytes.NewReader(data[1+lenSize:])
	if data[0]&0x08 != 0 { // raw deflate
		r = mariadbFlateReaderPool.Get().(io.ReadCloser)
		defer mariadbFlateReaderPool.Put(r)
		err = r.(flate.Resetter).Reset(src, nil)
	} else if r, err = compress.GetPooledZlibReader(src); err == nil {
		defer r.Close() // returns it to the pool
	}
	if err != nil {
		return nil, errors.Annotate(err, "MariaDB compressed column")
	}

	// ReadAll grows the buffer with the data that really decompresses, so a
	// wrong length does not make it allocate that much up front. Asking for one
	// byte more than declared catches a longer stream and reads to its end.
	v, err := io.ReadAll(io.LimitReader(r, int64(size)+1))
	if err != nil {
		return nil, errors.Annotate(err, "MariaDB compressed column")
	}
	if uint64(len(v)) != size {
		return nil, errors.Errorf("MariaDB compressed column: declared length %d does not match the data", size)
	}
	return v, nil
}

// ref: https://github.com/mysql/mysql-server/blob/a9b0c712de3509d8d08d3ba385d41a4df6348775/strings/decimal.c#L137
const digitsPerInteger int = 9

var compressedBytes = []int{0, 1, 1, 2, 2, 3, 3, 4, 4, 4}

func decodeDecimalDecompressValue(compIndx int, data []byte, mask uint8) (size int, value uint32) {
	size = compressedBytes[compIndx]
	switch size {
	case 0:
	case 1:
		value = uint32(data[0] ^ mask)
	case 2:
		value = uint32(data[1]^mask) | uint32(data[0]^mask)<<8
	case 3:
		value = uint32(data[2]^mask) | uint32(data[1]^mask)<<8 | uint32(data[0]^mask)<<16
	case 4:
		value = uint32(data[3]^mask) | uint32(data[2]^mask)<<8 | uint32(data[1]^mask)<<16 | uint32(data[0]^mask)<<24
	}
	return size, value
}

// maxDecimalGroup is the largest value of the 4 bytes that hold
// digitsPerInteger digits.
const maxDecimalGroup = 999999999

var zeros = [digitsPerInteger]byte{48, 48, 48, 48, 48, 48, 48, 48, 48}

func decodeDecimal(data []byte, precision int, decimals int, useDecimal bool) (any, int, error) {
	// see python mysql replication and https://github.com/jeremycole/mysql_binlog
	integral := precision - decimals
	uncompIntegral := integral / digitsPerInteger
	uncompFractional := decimals / digitsPerInteger
	compIntegral := integral - (uncompIntegral * digitsPerInteger)
	compFractional := decimals - (uncompFractional * digitsPerInteger)

	binSize := uncompIntegral*4 + compressedBytes[compIntegral] +
		uncompFractional*4 + compressedBytes[compFractional]

	buf := make([]byte, binSize)
	copy(buf, data[:binSize])

	// must copy the data for later change
	data = buf

	// Support negative
	// The sign is encoded in the high bit of the the byte
	// But this bit can also be used in the value
	value := uint32(data[0])
	var res strings.Builder
	res.Grow(precision + 2)
	var mask uint32
	if value&0x80 == 0 {
		mask = uint32((1 << 32) - 1)
		res.WriteString("-")
	}

	// clear sign
	data[0] ^= 0x80

	zeroLeading := true

	pos, value := decodeDecimalDecompressValue(compIntegral, data, uint8(mask))
	if value != 0 {
		zeroLeading = false
		res.WriteString(strconv.FormatUint(uint64(value), 10))
	}

	for range uncompIntegral {
		value = binary.BigEndian.Uint32(data[pos:]) ^ mask
		if value > maxDecimalGroup {
			return nil, 0, errors.New("invalid decimal: 4 bytes with more than 9 digits")
		}
		pos += 4
		if zeroLeading {
			if value != 0 {
				zeroLeading = false
				res.WriteString(strconv.FormatUint(uint64(value), 10))
			}
		} else {
			toWrite := strconv.FormatUint(uint64(value), 10)
			res.Write(zeros[:digitsPerInteger-len(toWrite)])
			res.WriteString(toWrite)
		}
	}

	if zeroLeading {
		res.WriteString("0")
	}

	if pos < len(data) {
		res.WriteString(".")

		for range uncompFractional {
			value = binary.BigEndian.Uint32(data[pos:]) ^ mask
			if value > maxDecimalGroup {
				return nil, 0, errors.New("invalid decimal: 4 bytes with more than 9 digits")
			}
			pos += 4
			toWrite := strconv.FormatUint(uint64(value), 10)
			res.Write(zeros[:digitsPerInteger-len(toWrite)])
			res.WriteString(toWrite)
		}

		if size, value := decodeDecimalDecompressValue(compFractional, data[pos:], uint8(mask)); size > 0 {
			toWrite := strconv.FormatUint(uint64(value), 10)
			padding := compFractional - len(toWrite)
			if padding > 0 {
				res.Write(zeros[:padding])
			}
			res.WriteString(toWrite)
			pos += size
		}
	}

	if useDecimal {
		f, err := decimal.NewFromString(res.String())
		return f, pos, err
	}

	return res.String(), pos, nil
}

func decodeBit(data []byte, nbits int, length int) (value int64, err error) {
	if nbits > 1 {
		switch length {
		case 1:
			value = int64(data[0])
		case 2:
			value = int64(binary.BigEndian.Uint16(data))
		case 3:
			value = int64(mysql.BFixedLengthInt(data[0:3]))
		case 4:
			value = int64(binary.BigEndian.Uint32(data))
		case 5:
			value = int64(mysql.BFixedLengthInt(data[0:5]))
		case 6:
			value = int64(mysql.BFixedLengthInt(data[0:6]))
		case 7:
			value = int64(mysql.BFixedLengthInt(data[0:7]))
		case 8:
			value = int64(binary.BigEndian.Uint64(data))
		default:
			err = fmt.Errorf("invalid bit length %d", length)
		}
	} else {
		if length != 1 {
			err = fmt.Errorf("invalid bit length %d", length)
		} else {
			value = int64(data[0])
		}
	}
	return value, err
}

func littleDecodeBit(data []byte, nbits int, length int) (value int64, err error) {
	if nbits > 1 {
		switch length {
		case 1:
			value = int64(data[0])
		case 2:
			value = int64(binary.LittleEndian.Uint16(data))
		case 3:
			value = int64(mysql.FixedLengthInt(data[0:3]))
		case 4:
			value = int64(binary.LittleEndian.Uint32(data))
		case 5:
			value = int64(mysql.FixedLengthInt(data[0:5]))
		case 6:
			value = int64(mysql.FixedLengthInt(data[0:6]))
		case 7:
			value = int64(mysql.FixedLengthInt(data[0:7]))
		case 8:
			value = int64(binary.LittleEndian.Uint64(data))
		default:
			err = fmt.Errorf("invalid bit length %d", length)
		}
	} else {
		if length != 1 {
			err = fmt.Errorf("invalid bit length %d", length)
		} else {
			value = int64(data[0])
		}
	}
	return value, err
}

func decodeTimestamp2(data []byte, dec uint16, timestampStringLocation *time.Location) (any, int, error) {
	// get timestamp binary length
	n := int(4 + (dec+1)/2)
	sec := int64(binary.BigEndian.Uint32(data[0:4]))
	usec := int64(0)
	switch dec {
	case 1, 2:
		usec = int64(data[4]) * 10000
	case 3, 4:
		usec = int64(binary.BigEndian.Uint16(data[4:])) * 100
	case 5, 6:
		usec = int64(mysql.BFixedLengthInt(data[4:7]))
	}

	if sec == 0 {
		return formatZeroTime(int(usec), int(dec)), n, nil
	}

	return fracTime{
		Time:                    time.Unix(sec, usec*1000),
		Dec:                     int(dec),
		timestampStringLocation: timestampStringLocation,
	}, n, nil
}

//nolint:revive // DATETIMEF_INT_OFS mirrors the upstream MySQL temporal-encoding constant
const DATETIMEF_INT_OFS int64 = 0x8000000000

func decodeDatetime2(data []byte, dec uint16, parseTime bool) (any, int, error) {
	// get datetime binary length
	n := int(5 + (dec+1)/2)

	intPart := int64(mysql.BFixedLengthInt(data[0:5])) - DATETIMEF_INT_OFS
	var frac int64

	switch dec {
	case 1, 2:
		frac = int64(data[5]) * 10000
	case 3, 4:
		frac = int64(binary.BigEndian.Uint16(data[5:7])) * 100
	case 5, 6:
		frac = int64(mysql.BFixedLengthInt(data[5:8]))
	}

	if intPart == 0 {
		return formatZeroTime(int(frac), int(dec)), n, nil
	}

	tmp := intPart<<24 + frac
	// handle sign???
	if tmp < 0 {
		tmp = -tmp
	}

	// var secPart int64 = tmp % (1 << 24)
	ymdhms := tmp >> 24

	ymd := ymdhms >> 17
	ym := ymd >> 5
	hms := ymdhms % (1 << 17)

	day := int(ymd % (1 << 5))
	month := int(ym % 13)
	year := int(ym / 13)

	second := int(hms % (1 << 6))
	minute := int((hms >> 6) % (1 << 6))
	hour := int(hms >> 12)

	// DATETIME encoding for nonfractional part after MySQL 5.6.4
	// https://dev.mysql.com/doc/internals/en/date-and-time-data-type-representation.html
	// integer value for 1970-01-01 00:00:00 is
	// year*13+month = 25611 = 0b110010000001011
	// day = 1 = 0b00001
	// hour = 0 = 0b00000
	// minute = 0 = 0b000000
	// second = 0 = 0b000000
	// integer value = 0b1100100000010110000100000000000000000 = 107420450816
	if !parseTime || intPart < 107420450816 || !validDate(year, month, day) {
		return formatDatetime(year, month, day, hour, minute, second, int(frac), int(dec)), n, nil
	}

	return fracTime{
		Time: time.Date(year, time.Month(month), day, hour, minute, second, int(frac*1000), time.UTC),
		Dec:  int(dec),
	}, n, nil
}

//nolint:revive // TIMEF_* mirror the upstream MySQL temporal-encoding constants
const (
	TIMEF_OFS     int64 = 0x800000000000
	TIMEF_INT_OFS int64 = 0x800000
)

func decodeTime2(data []byte, dec uint16) (string, int, error) {
	// time  binary length
	n := int(3 + (dec+1)/2)

	tmp := int64(0)
	intPart := int64(0)
	frac := int64(0)
	switch dec {
	case 1, 2:
		intPart = int64(mysql.BFixedLengthInt(data[0:3])) - TIMEF_INT_OFS
		frac = int64(data[3])
		if intPart < 0 && frac != 0 {
			/*
			   Negative values are stored with reverse fractional part order,
			   for binary sort compatibility.

			     Disk value  intpart frac   Time value   Memory value
			     800000.00    0      0      00:00:00.00  0000000000.000000
			     7FFFFF.FF   -1      255   -00:00:00.01  FFFFFFFFFF.FFD8F0
			     7FFFFF.9D   -1      99    -00:00:00.99  FFFFFFFFFF.F0E4D0
			     7FFFFF.00   -1      0     -00:00:01.00  FFFFFFFFFF.000000
			     7FFFFE.FF   -1      255   -00:00:01.01  FFFFFFFFFE.FFD8F0
			     7FFFFE.F6   -2      246   -00:00:01.10  FFFFFFFFFE.FE7960

			     Formula to convert fractional part from disk format
			     (now stored in "frac" variable) to absolute value: "0x100 - frac".
			     To reconstruct in-memory value, we shift
			     to the next integer value and then substruct fractional part.
			*/
			intPart++     /* Shift to the next integer value */
			frac -= 0x100 /* -(0x100 - frac) */
		}
		tmp = intPart<<24 + frac*10000
	case 3, 4:
		intPart = int64(mysql.BFixedLengthInt(data[0:3])) - TIMEF_INT_OFS
		frac = int64(binary.BigEndian.Uint16(data[3:5]))
		if intPart < 0 && frac != 0 {
			/*
			   Fix reverse fractional part order: "0x10000 - frac".
			   See comments for FSP=1 and FSP=2 above.
			*/
			intPart++       /* Shift to the next integer value */
			frac -= 0x10000 /* -(0x10000-frac) */
		}
		tmp = intPart<<24 + frac*100

	case 5, 6:
		tmp = int64(mysql.BFixedLengthInt(data[0:6])) - TIMEF_OFS
		return timeFormat(tmp, dec, n)
	default:
		intPart = int64(mysql.BFixedLengthInt(data[0:3])) - TIMEF_INT_OFS
		tmp = intPart << 24
	}

	if intPart == 0 && frac == 0 {
		if dec > 0 {
			return timeFormat(0, dec, n)
		}
		return "00:00:00", n, nil
	}

	return timeFormat(tmp, dec, n)
}

func timeFormat(tmp int64, dec uint16, n int) (string, int, error) {
	hms := int64(0)
	sign := ""
	if tmp < 0 {
		tmp = -tmp
		sign = "-"
	}

	hms = tmp >> 24

	hour := (hms >> 12) % (1 << 10) /* 10 bits starting at 12th */
	minute := (hms >> 6) % (1 << 6) /* 6 bits starting at 6th   */
	second := hms % (1 << 6)        /* 6 bits starting at 0th   */
	secPart := tmp % (1 << 24)

	if dec > 0 {
		s := fmt.Sprintf("%s%02d:%02d:%02d.%06d", sign, hour, minute, second, secPart)
		return s[0 : len(s)-(6-int(dec))], n, nil
	}

	return fmt.Sprintf("%s%02d:%02d:%02d", sign, hour, minute, second), n, nil
}

func decodeBlob(data []byte, meta uint16) (v []byte, n int, err error) {
	var length int
	switch meta {
	case 1:
		length = int(data[0])
		v = data[1 : 1+length]
		n = length + 1
	case 2:
		length = int(binary.LittleEndian.Uint16(data))
		v = data[2 : 2+length]
		n = length + 2
	case 3:
		length = int(mysql.FixedLengthInt(data[0:3]))
		v = data[3 : 3+length]
		n = length + 3
	case 4:
		length = int(binary.LittleEndian.Uint32(data))
		v = data[4 : 4+length]
		n = length + 4
	default:
		err = fmt.Errorf("invalid blob packlen = %d", meta)
	}

	return v, n, err
}

func (e *RowsEvent) Dump(w io.Writer) {
	fmt.Fprintf(w, "TableID: %d\n", e.TableID)
	fmt.Fprintf(w, "Flags: %d\n", e.Flags)
	fmt.Fprintf(w, "Column count: %d\n", e.ColumnCount)
	fmt.Fprintf(w, "NDB data: %s\n", e.NdbData)
	fmt.Fprintf(w, "Event type: %s (%s)", e.Type(), e.eventType)

	fmt.Fprintf(w, "Values:\n")
	for _, rows := range e.Rows {
		fmt.Fprintf(w, "--\n")
		for j, d := range rows {
			switch dt := d.(type) {
			case []byte, JSONBinary: // %q quotes the text of a JSONBinary
				fmt.Fprintf(w, "%d:%q\n", j, dt)
			case JsonDiffs:
				fmt.Fprintf(w, "%d:%s\n", j, dt)
			default:
				fmt.Fprintf(w, "%d:%#v\n", j, d)
			}
		}
	}
	fmt.Fprintln(w)
}

type RowsQueryEvent struct {
	Query []byte
}

func (e *RowsQueryEvent) Decode(data []byte) error {
	if len(data) < 1 {
		return errEventTruncated("RowsQueryEvent", "length")
	}
	// ignore length byte 1
	e.Query = data[1:]
	return nil
}

func (e *RowsQueryEvent) Dump(w io.Writer) {
	fmt.Fprintf(w, "Query: %s\n", e.Query)
	fmt.Fprintln(w)
}
