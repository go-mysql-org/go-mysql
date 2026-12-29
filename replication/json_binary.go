package replication

import (
	"bytes"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/utils"
	"github.com/goccy/go-json"
	"github.com/pingcap/errors"
)

//nolint:revive // JSONB type tags mirror the upstream MySQL JSON binary format
const (
	JSONB_SMALL_OBJECT byte = iota // small JSON object
	JSONB_LARGE_OBJECT             // large JSON object
	JSONB_SMALL_ARRAY              // small JSON array
	JSONB_LARGE_ARRAY              // large JSON array
	JSONB_LITERAL                  // literal (true/false/null)
	JSONB_INT16                    // int16
	JSONB_UINT16                   // uint16
	JSONB_INT32                    // int32
	JSONB_UINT32                   // uint32
	JSONB_INT64                    // int64
	JSONB_UINT64                   // uint64
	JSONB_DOUBLE                   // double
	JSONB_STRING                   // string
	JSONB_OPAQUE       byte = 0x0f // custom data (any MySQL data type)
)

//nolint:revive // JSONB literal tags mirror the upstream MySQL JSON binary format
const (
	JSONB_NULL_LITERAL  byte = 0x00
	JSONB_TRUE_LITERAL  byte = 0x01
	JSONB_FALSE_LITERAL byte = 0x02
)

const (
	jsonbSmallOffsetSize = 2
	jsonbLargeOffsetSize = 4

	jsonbKeyEntrySizeSmall = 2 + jsonbSmallOffsetSize
	jsonbKeyEntrySizeLarge = 2 + jsonbLargeOffsetSize

	jsonbValueEntrySizeSmall = 1 + jsonbSmallOffsetSize
	jsonbValueEntrySizeLarge = 1 + jsonbLargeOffsetSize

	// jsonbMaxDepth is the deepest nesting of arrays and objects that the
	// decoder follows. It keeps a document from overflowing the goroutine
	// stack, and it limits the cost of marshaling nested objects, which
	// grows with the depth times the size of what they contain. It is not
	// a MySQL limit: in-place updates with JSON_SET or JSON_REPLACE do not
	// apply JSON_DOCUMENT_MAX_DEPTH (100) to the whole document, so MySQL
	// can store deeper documents, and copies keep them. The decoder rejects
	// those that go past this limit.
	jsonbMaxDepth = 1000
)

var ErrCorruptedJSONDiff = fmt.Errorf("corrupted JSON diff") // ER_CORRUPTED_JSON_DIFF

//nolint:revive // exported type renamed would be a breaking API change
type (
	// JsonDiffOperation is an enum that describes what kind of operation a JsonDiff object represents.
	// https://github.com/mysql/mysql-server/blob/8.0/sql/json_diff.h
	JsonDiffOperation byte
)

type FloatWithTrailingZero float64

//nolint:revive // exported constants renamed would be a breaking API change
const (
	// The JSON value in the given path is replaced with a new value.
	//
	// It has the same effect as `JSON_REPLACE(col, path, value)`.
	JsonDiffOperationReplace = JsonDiffOperation(iota)

	// Add a new element at the given path.
	//
	//  If the path specifies an array element, it has the same effect as `JSON_ARRAY_INSERT(col, path, value)`.
	//
	//  If the path specifies an object member, it has the same effect as `JSON_INSERT(col, path, value)`.
	JsonDiffOperationInsert

	// The JSON value at the given path is removed from an array or object.
	//
	// It has the same effect as `JSON_REMOVE(col, path)`.
	JsonDiffOperationRemove
)

//nolint:revive // exported type renamed would be a breaking API change
type (
	JsonDiff struct {
		Op    JsonDiffOperation
		Path  string
		Value string
	}
)

// JsonDiffs is the ordered list of changes in one partial JSON column.
// A partial column is always a JsonDiffs: one diff, several, or none.
type JsonDiffs []*JsonDiff //nolint:revive // spelled like JsonDiff, not JSONDiffs

func (op JsonDiffOperation) String() string {
	switch op {
	case JsonDiffOperationReplace:
		return "Replace"
	case JsonDiffOperationInsert:
		return "Insert"
	case JsonDiffOperationRemove:
		return "Remove"
	default:
		return fmt.Sprintf("Unknown(%d)", op)
	}
}

func (jd *JsonDiff) String() string {
	return fmt.Sprintf("json_diff(op:%s path:%s value:%s)", jd.Op, jd.Path, jd.Value)
}

func (ds JsonDiffs) String() string {
	var b strings.Builder
	for i, d := range ds {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(d.String())
	}
	return b.String()
}

// JSONBinary is a JSON document in MySQL's binary format, byte for byte as
// in the binlog. It keeps the types that JSON text cannot carry, such as
// DECIMAL and DATETIME. See [BinlogSyncerConfig.JSONAsBinary].
//
// It shares memory with the event, see [RowsEvent]. fmt prints the text of
// the document, and %x that text in hex; use []byte(b) for the raw bytes.
// encoding/json writes the raw bytes as a base64 string; use
// json.RawMessage(b.String()) to write the document.
type JSONBinary []byte

// String returns the document as the text that MySQL 8.0.17 and later show
// for it, for example in SELECT. The decode options of the parser have no
// effect on it. If b is empty or cannot be decoded, it returns "", which is
// never the text of a document. It does not find every corrupted value.
func (b JSONBinary) String() string {
	d := jsonBinaryDecoder{mysqlTextMode: true, budget: len(b)}
	if d.isDataShort(b, 1) {
		return ""
	}
	v := d.decodeValue(b[0], b[1:])
	if d.err != nil {
		return ""
	}

	var buf bytes.Buffer
	writeMySQLJSON(&buf, v)
	return buf.String()
}

// MarshalJSON writes f in fixed-point notation and adds ".0" to integral
// values, so MySQL reads the text back as a JSON DOUBLE, not an integer.
// For finite values with |f| >= 2^63 it writes the exponent form MySQL
// itself uses ("1e19", "1e300") instead of 19 to 309 digits. Matching
// MySQL's text does not make the round trip lossless; see jsonMySQLDouble.
func (f FloatWithTrailingZero) MarshalJSON() ([]byte, error) {
	v := float64(f)
	// ±Inf stays invalid JSON, as for float64, rather than becoming the
	// null that formatMySQLDouble writes for it.
	if math.Abs(v) >= 0x1p63 && !math.IsInf(v, 0) {
		return []byte(formatMySQLDouble(v)), nil
	}

	if math.Trunc(v) == v {
		return []byte(strconv.FormatFloat(v, 'f', 1, 64)), nil
	}

	return []byte(strconv.FormatFloat(v, 'f', -1, 64)), nil
}

func jsonbGetOffsetSize(isSmall bool) int {
	if isSmall {
		return jsonbSmallOffsetSize
	}

	return jsonbLargeOffsetSize
}

func jsonbGetKeyEntrySize(isSmall bool) int {
	if isSmall {
		return jsonbKeyEntrySizeSmall
	}

	return jsonbKeyEntrySizeLarge
}

func jsonbGetValueEntrySize(isSmall bool) int {
	if isSmall {
		return jsonbValueEntrySizeSmall
	}

	return jsonbValueEntrySizeLarge
}

// decodeJSONBinary decodes the JSON binary encoding data and returns the
// common JSON encoding data. When RenderJSONAsMySQLText is set on the
// parent RowsEvent the decoder wraps leaf values in MySQL-text marshalers
// (see json_mysql_text.go) so json.Marshal produces MySQL's textual JSON
// form, faithful to each JSONB value's original type tag where the JSON
// text grammar can express it. Not every tag survives a text round trip;
// see BinlogSyncerConfig.RenderJSONAsMySQLText for the list.
func (e *RowsEvent) decodeJSONBinary(data []byte) ([]byte, error) {
	d := jsonBinaryDecoder{
		useDecimal:               e.useDecimal,
		useFloatWithTrailingZero: e.useFloatWithTrailingZero,
		ignoreDecodeErr:          e.ignoreJSONDecodeErr,
		mysqlTextMode:            e.renderJSONAsMySQLText,
		budget:                   len(data),
	}

	if d.isDataShort(data, 1) {
		if d.ignoreDecodeErr {
			return []byte("null"), nil
		}
		return nil, d.err
	}

	v := d.decodeValue(data[0], data[1:])
	if d.err != nil {
		if d.ignoreDecodeErr {
			return []byte("null"), nil
		}
		return nil, d.err
	}

	return json.Marshal(v)
}

type jsonBinaryDecoder struct {
	useDecimal               bool
	useFloatWithTrailingZero bool
	ignoreDecodeErr          bool
	mysqlTextMode            bool
	err                      error

	// depth is the number of arrays and objects being decoded.
	depth int
	// budget is the number of document bytes that container headers, keys,
	// strings and opaque values may still use. MySQL stores every value
	// once, so for a document it wrote these add up to at most its length.
	// A value is decoded once for every entry that points at it; the budget
	// bounds that work by the length of the document, although it does not
	// catch every pair of overlapping values.
	budget int
}

func (d *jsonBinaryDecoder) decodeValue(tp byte, data []byte) any {
	if d.err != nil {
		return nil
	}

	switch tp {
	case JSONB_SMALL_OBJECT:
		return d.decodeObjectOrArray(data, true, true)
	case JSONB_LARGE_OBJECT:
		return d.decodeObjectOrArray(data, false, true)
	case JSONB_SMALL_ARRAY:
		return d.decodeObjectOrArray(data, true, false)
	case JSONB_LARGE_ARRAY:
		return d.decodeObjectOrArray(data, false, false)
	case JSONB_LITERAL:
		return d.decodeLiteral(data)
	case JSONB_INT16:
		return d.decodeInt16(data)
	case JSONB_UINT16:
		return d.decodeUint16(data)
	case JSONB_INT32:
		return d.decodeInt32(data)
	case JSONB_UINT32:
		return d.decodeUint32(data)
	case JSONB_INT64:
		return d.decodeInt64(data)
	case JSONB_UINT64:
		return d.decodeUint64(data)
	case JSONB_DOUBLE:
		if d.mysqlTextMode {
			return jsonMySQLDouble(d.decodeDouble(data))
		}
		if d.useFloatWithTrailingZero {
			return d.decodeDoubleWithTrailingZero(data)
		}
		return d.decodeDouble(data)
	case JSONB_STRING:
		s := d.decodeString(data)
		if d.mysqlTextMode {
			return jsonString(s)
		}
		return s
	case JSONB_OPAQUE:
		return d.decodeOpaque(data)
	default:
		d.err = errors.Errorf("invalid json type %d", tp)
	}

	return nil
}

func (d *jsonBinaryDecoder) decodeObjectOrArray(data []byte, isSmall bool, isObject bool) any {
	if d.depth >= jsonbMaxDepth {
		d.err = errors.Errorf("JSON document is nested deeper than %d levels", jsonbMaxDepth)
		return nil
	}
	d.depth++
	defer func() { d.depth-- }()

	offsetSize := jsonbGetOffsetSize(isSmall)
	if d.isDataShort(data, 2*offsetSize) {
		return nil
	}

	count := d.decodeCount(data, isSmall)
	size := d.decodeCount(data[offsetSize:], isSmall)
	if d.err != nil {
		return nil
	}

	if d.isDataShort(data, size) {
		// Before MySQL 5.7.22, json type generated column may have invalid value,
		// bug ref: https://bugs.mysql.com/bug.php?id=88791
		// As generated column value is not used in replication, we can just ignore
		// this error and return a dummy value for this column.
		if d.ignoreDecodeErr {
			d.err = nil
		}
		return nil
	}

	keyEntrySize := jsonbGetKeyEntrySize(isSmall)
	valueEntrySize := jsonbGetValueEntrySize(isSmall)

	entrySize := valueEntrySize
	if isObject {
		entrySize += keyEntrySize
	}

	// The entries must fit in the container. Divide instead of multiplying
	// count, which can overflow where int has 32 bits.
	headerSize := 2 * offsetSize
	if size < headerSize || count > (size-headerSize)/entrySize {
		d.err = errors.Errorf("header with %d entries > size %d", count, size)
		return nil
	}
	headerSize += count * entrySize

	if !d.consume(headerSize) {
		return nil
	}

	var keys []string
	if isObject {
		keys = make([]string, count)
		for i := range count {
			// decode key
			entryOffset := 2*offsetSize + keyEntrySize*i
			keyOffset := d.decodeCount(data[entryOffset:], isSmall)
			keyLength := int(d.decodeUint16(data[entryOffset+offsetSize:]))

			// Key must start after value entry and end within the object
			if keyOffset < headerSize || keyOffset > size || keyLength > size-keyOffset {
				d.err = errors.Errorf("invalid key offset %d length %d, must be within [%d, %d]", keyOffset, keyLength, headerSize, size)
				return nil
			}

			if !d.consume(keyLength) {
				return nil
			}

			keys[i] = utils.ByteSliceToString(data[keyOffset : keyOffset+keyLength])
		}
	}

	if d.err != nil {
		return nil
	}

	values := make([]any, count)
	for i := range count {
		if d.err != nil {
			return nil
		}

		// decode value
		entryOffset := 2*offsetSize + valueEntrySize*i
		if isObject {
			entryOffset += keyEntrySize * count
		}

		tp := data[entryOffset]

		if isInlineValue(tp, isSmall) {
			values[i] = d.decodeValue(tp, data[entryOffset+1:entryOffset+valueEntrySize])
			continue
		}

		valueOffset := d.decodeCount(data[entryOffset+1:], isSmall)

		// Value must start after the header and within the container
		if valueOffset < headerSize || valueOffset >= size {
			d.err = errors.Errorf("invalid value offset %d, must be within [%d, %d)", valueOffset, headerSize, size)
			return nil
		}

		// The full slice expression also limits the capacity, so that the
		// value cannot be read past the end of its container.
		values[i] = d.decodeValue(tp, data[valueOffset:size:size])
	}

	if d.err != nil {
		return nil
	}

	if !isObject {
		return values
	}

	if d.mysqlTextMode {
		// Preserve JSONB key order (length-then-bytes, which is what MySQL
		// emits) instead of going through map[string]any, which json.Marshal
		// would sort lexicographically.
		return jsonObject{keys: keys, values: values}
	}

	m := make(map[string]any, count)
	for i := range count {
		m[keys[i]] = values[i]
	}

	return m
}

func isInlineValue(tp byte, isSmall bool) bool {
	switch tp {
	case JSONB_INT16, JSONB_UINT16, JSONB_LITERAL:
		return true
	case JSONB_INT32, JSONB_UINT32:
		return !isSmall
	}

	return false
}

func (d *jsonBinaryDecoder) decodeLiteral(data []byte) any {
	if d.isDataShort(data, 1) {
		return nil
	}

	tp := data[0]

	switch tp {
	case JSONB_NULL_LITERAL:
		return nil
	case JSONB_TRUE_LITERAL:
		return true
	case JSONB_FALSE_LITERAL:
		return false
	}

	d.err = errors.Errorf("invalid literal %c", tp)

	return nil
}

func (d *jsonBinaryDecoder) isDataShort(data []byte, expected int) bool {
	if d.err != nil {
		return true
	}

	if len(data) < expected {
		d.err = errors.Errorf("data len %d < expected %d", len(data), expected)
	}

	return d.err != nil
}

// consume takes n bytes from the budget and fails once the decoded values
// use more bytes than the document has, which means they overlap.
func (d *jsonBinaryDecoder) consume(n int) bool {
	if d.err != nil {
		return false
	}

	if n < 0 || n > d.budget {
		d.err = errors.New("invalid JSON document: values overlap")
		return false
	}

	d.budget -= n
	return true
}

func (d *jsonBinaryDecoder) decodeInt16(data []byte) int16 {
	if d.isDataShort(data, 2) {
		return 0
	}

	v := mysql.ParseBinaryInt16(data[0:2])
	return v
}

func (d *jsonBinaryDecoder) decodeUint16(data []byte) uint16 {
	if d.isDataShort(data, 2) {
		return 0
	}

	v := mysql.ParseBinaryUint16(data[0:2])
	return v
}

func (d *jsonBinaryDecoder) decodeInt32(data []byte) int32 {
	if d.isDataShort(data, 4) {
		return 0
	}

	v := mysql.ParseBinaryInt32(data[0:4])
	return v
}

func (d *jsonBinaryDecoder) decodeUint32(data []byte) uint32 {
	if d.isDataShort(data, 4) {
		return 0
	}

	v := mysql.ParseBinaryUint32(data[0:4])
	return v
}

func (d *jsonBinaryDecoder) decodeInt64(data []byte) int64 {
	if d.isDataShort(data, 8) {
		return 0
	}

	v := mysql.ParseBinaryInt64(data[0:8])
	return v
}

func (d *jsonBinaryDecoder) decodeUint64(data []byte) uint64 {
	if d.isDataShort(data, 8) {
		return 0
	}

	v := mysql.ParseBinaryUint64(data[0:8])
	return v
}

func (d *jsonBinaryDecoder) decodeDouble(data []byte) float64 {
	if d.isDataShort(data, 8) {
		return 0
	}

	v := mysql.ParseBinaryFloat64(data[0:8])
	return v
}

func (d *jsonBinaryDecoder) decodeDoubleWithTrailingZero(data []byte) FloatWithTrailingZero {
	v := d.decodeDouble(data)
	return FloatWithTrailingZero(v)
}

func (d *jsonBinaryDecoder) decodeString(data []byte) string {
	if d.err != nil {
		return ""
	}

	l, n := d.decodeVariableLength(data)

	if !d.consume(l + n) {
		return ""
	}

	data = data[n:]

	v := utils.ByteSliceToString(data[0:l])
	return v
}

func (d *jsonBinaryDecoder) decodeOpaque(data []byte) any {
	if d.isDataShort(data, 1) {
		return nil
	}

	tp := data[0]
	data = data[1:]

	l, n := d.decodeVariableLength(data)

	if !d.consume(1 + l + n) {
		return nil
	}

	data = data[n : l+n : l+n]

	switch tp {
	case mysql.MYSQL_TYPE_NEWDECIMAL:
		return d.decodeDecimal(data)
	case mysql.MYSQL_TYPE_TIME:
		return d.decodeTime(data)
	case mysql.MYSQL_TYPE_DATE:
		// Historically dates have been decoded the same as datetime (including the time portion).
		// This is mostly harmless, but in text-mode we want to ensure that
		// the time portion is omitted.
		return d.decodeDateTime(data, d.mysqlTextMode)
	case mysql.MYSQL_TYPE_DATETIME, mysql.MYSQL_TYPE_TIMESTAMP:
		return d.decodeDateTime(data, false)
	default:
		if d.mysqlTextMode {
			return jsonOpaque{tp: tp, data: data}
		}
		return utils.ByteSliceToString(data)
	}
}

func (d *jsonBinaryDecoder) decodeDecimal(data []byte) any {
	if d.isDataShort(data, 2) {
		return nil
	}
	precision := int(data[0])
	scale := int(data[1])

	// decodeDecimal reads as many bytes as the precision and scale need
	// without checking the length of its input.
	if precision == 0 || scale > precision {
		d.err = errors.Errorf("invalid decimal precision %d scale %d", precision, scale)
		return nil
	}
	if d.isDataShort(data[2:], decimalBinSize(precision, scale)) {
		return nil
	}

	// MySQL renders JSON DECIMAL values unquoted; force the string form
	// (useDecimal=false) so we can wrap it as a jsonRawNumber.
	useDecimal := d.useDecimal
	if d.mysqlTextMode {
		useDecimal = false
	}
	v, _, err := decodeDecimal(data[2:], precision, scale, useDecimal)
	if err != nil {
		d.err = err
		return nil
	}
	if d.mysqlTextMode {
		s, ok := v.(string)
		if !ok {
			d.err = errors.Errorf("decimal decode returned %T, want string", v)
			return nil
		}
		return jsonRawNumber(s)
	}
	return v
}

// decimalBinSize returns the number of bytes that decodeDecimal reads for
// the given precision and scale, scale <= precision.
func decimalBinSize(precision, scale int) int {
	integral := precision - scale
	return integral/digitsPerInteger*4 + compressedBytes[integral%digitsPerInteger] +
		scale/digitsPerInteger*4 + compressedBytes[scale%digitsPerInteger]
}

func (d *jsonBinaryDecoder) decodeTime(data []byte) any {
	v := d.decodeInt64(data)

	sign := ""
	if v < 0 {
		sign = "-"
		v = -v
	}

	intPart := v >> 24
	hour := (intPart >> 12) % (1 << 10)
	minute := (intPart >> 6) % (1 << 6)
	sec := intPart % (1 << 6)
	frac := v % (1 << 24)

	return fmt.Sprintf("%s%02d:%02d:%02d.%06d", sign, hour, minute, sec, frac)
}

func (d *jsonBinaryDecoder) decodeDateTime(data []byte, isDate bool) any {
	v := d.decodeInt64(data)

	// handle negative?
	if v < 0 {
		v = -v
	}

	intPart := v >> 24
	ymd := intPart >> 17
	ym := ymd >> 5
	hms := intPart % (1 << 17)

	year := ym / 13
	month := ym % 13
	day := ymd % (1 << 5)
	hour := hms >> 12
	minute := (hms >> 6) % (1 << 6)
	second := hms % (1 << 6)
	frac := v % (1 << 24)

	if isDate {
		return fmt.Sprintf("%04d-%02d-%02d", year, month, day)
	}
	return fmt.Sprintf("%04d-%02d-%02d %02d:%02d:%02d.%06d", year, month, day, hour, minute, second, frac)
}

func (d *jsonBinaryDecoder) decodeCount(data []byte, isSmall bool) int {
	if isSmall {
		v := d.decodeUint16(data)
		return int(v)
	}

	v := d.decodeUint32(data)
	if uint64(v) > math.MaxInt {
		// Only where int has 32 bits; no container is that large.
		d.err = errors.Errorf("count or offset %d does not fit in int", v)
		return 0
	}

	return int(v)
}

func (d *jsonBinaryDecoder) decodeVariableLength(data []byte) (int, int) {
	// The max size for variable length is math.MaxUint32, so
	// here we can use 5 bytes to save it.
	maxCount := min(len(data), 5)

	pos := 0
	length := uint64(0)
	for ; pos < maxCount; pos++ {
		v := data[pos]
		length |= uint64(v&0x7F) << uint(7*pos)

		if v&0x80 == 0 {
			if length > math.MaxUint32 {
				d.err = errors.Errorf("variable length %d must <= %d", length, int64(math.MaxUint32))
				return 0, 0
			}

			pos++
			// The value must fit in the data, which also keeps the length
			// within int.
			if length > uint64(len(data)-pos) {
				d.err = errors.Errorf("data len %d < expected %d", len(data), length+uint64(pos))
				return 0, 0
			}
			return int(length), pos
		}
	}

	d.err = errors.New("decode variable length failed")

	return 0, 0
}

func (e *RowsEvent) decodeJSONPartialBinary(data []byte) (JsonDiffs, error) {
	// Json_diff_vector::read_binary walks a diff vector until its bytes are consumed.
	diffs := JsonDiffs{}
	for len(data) > 0 {
		diff, rest, err := e.decodeOneJSONDiff(data, len(diffs))
		if err != nil {
			return nil, err
		}
		diffs = append(diffs, diff)
		data = rest
	}
	return diffs, nil
}

func (e *RowsEvent) decodeOneJSONDiff(data []byte, index int) (*JsonDiff, []byte, error) {
	operationNumber := JsonDiffOperation(data[0])
	switch operationNumber {
	case JsonDiffOperationReplace:
	case JsonDiffOperationInsert:
	case JsonDiffOperationRemove:
	default:
		return nil, nil, ErrCorruptedJSONDiff
	}
	data = data[1:]

	path, data, err := jsonDiffBytes(data)
	if err != nil {
		return nil, nil, err
	}

	diff := &JsonDiff{
		Op:   operationNumber,
		Path: string(path),
	}

	if operationNumber == JsonDiffOperationRemove {
		return diff, data, nil
	}

	value, data, err := jsonDiffBytes(data)
	if err != nil {
		return nil, nil, err
	}

	// Cap the value at its own end so a JSONB offset cannot read the next diff.
	decoded, err := e.decodeJSONBinary(value)
	if err != nil {
		// The path is left out: JSON keys can hold user data.
		return nil, nil, fmt.Errorf("cannot read json diff value (diff %d, op %s, %d bytes): %w", index, operationNumber, len(value), err)
	}
	diff.Value = string(decoded)

	return diff, data, nil
}

// jsonDiffBytes reads one length-encoded blob from a JSON diff vector.
// A NULL length (0xfb), an invalid prefix (0xff), or a length past the buffer
// is ErrCorruptedJSONDiff.
func jsonDiffBytes(data []byte) ([]byte, []byte, error) {
	if len(data) == 0 {
		return nil, nil, ErrCorruptedJSONDiff
	}
	// LengthEncodedInt indexes past data[0] for 0xfc, 0xfd and 0xfe, and
	// treats 0xff as 255 rather than invalid.
	switch {
	case data[0] <= 0xfa:
	case data[0] == 0xfc:
		if len(data) < 3 {
			return nil, nil, ErrCorruptedJSONDiff
		}
	case data[0] == 0xfd:
		if len(data) < 4 {
			return nil, nil, ErrCorruptedJSONDiff
		}
	case data[0] == 0xfe:
		if len(data) < 9 {
			return nil, nil, ErrCorruptedJSONDiff
		}
	default:
		// 0xfb (NULL) and 0xff are not valid lengths in a JSON diff.
		return nil, nil, ErrCorruptedJSONDiff
	}

	nlen, _, n := mysql.LengthEncodedInt(data)
	// Compared as uint64: int(nlen) wraps for a length above MaxInt.
	if uint64(len(data)-n) < nlen {
		return nil, nil, ErrCorruptedJSONDiff
	}
	end := n + int(nlen)
	return data[n:end:end], data[end:], nil
}
