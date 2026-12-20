package mysql

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRowDataParseNullAfterString(t *testing.T) {
	for _, tc := range []struct {
		name   string
		binary bool
		str    RowData
		null   RowData
		empty  RowData
	}{
		{
			name:  "text",
			str:   RowData{2, 'i', 'd'},
			null:  RowData{0xfb},
			empty: RowData{0},
		},
		{
			name:   "binary",
			binary: true,
			str:    RowData{0, 0, 2, 'i', 'd'},
			null:   RowData{0, 4}, // The first column uses bit 2 of the NULL bitmap.
			empty:  RowData{0, 0, 0},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fields := []*Field{{Type: MYSQL_TYPE_VAR_STRING}}
			row, err := tc.str.Parse(fields, tc.binary, nil)
			require.NoError(t, err)
			require.Equal(t, []byte("id"), row[0].AsString())

			// Reuse the destination as the client does for pooled result sets.
			row, err = tc.null.Parse(fields, tc.binary, row)
			require.NoError(t, err)
			require.EqualValues(t, FieldValueTypeNull, row[0].Type)
			require.Nil(t, row[0].Value())
			require.Nil(t, row[0].AsString())

			row, err = tc.empty.Parse(fields, tc.binary, row)
			require.NoError(t, err)
			require.EqualValues(t, FieldValueTypeString, row[0].Type)
			require.Equal(t, []byte{}, row[0].AsString())

			row, err = tc.str.Parse(fields, tc.binary, row)
			require.NoError(t, err)
			require.Equal(t, []byte("id"), row[0].AsString())
		})
	}
}

func TestRowDataParseBinaryTruncated(t *testing.T) {
	for _, tc := range []struct {
		name      string
		fieldType uint8
		row       RowData
	}{
		{name: "empty row", fieldType: MYSQL_TYPE_LONGLONG, row: RowData{}},
		{name: "no NULL bitmap", fieldType: MYSQL_TYPE_LONGLONG, row: RowData{OK_HEADER}},
		{name: "short tiny", fieldType: MYSQL_TYPE_TINY, row: RowData{OK_HEADER, 0}},
		{name: "short longlong", fieldType: MYSQL_TYPE_LONGLONG, row: RowData{OK_HEADER, 0, 42, 0}},
		{name: "short double", fieldType: MYSQL_TYPE_DOUBLE, row: RowData{OK_HEADER, 0, 1, 2, 3}},
		{name: "missing string", fieldType: MYSQL_TYPE_VAR_STRING, row: RowData{OK_HEADER, 0}},
		{name: "short string length", fieldType: MYSQL_TYPE_VAR_STRING, row: RowData{OK_HEADER, 0, 0xfc, 1}},
		{name: "short string", fieldType: MYSQL_TYPE_VAR_STRING, row: RowData{OK_HEADER, 0, 3, 'i', 'd'}},
		{name: "short date", fieldType: MYSQL_TYPE_DATE, row: RowData{OK_HEADER, 0, 4, 0xe8, 0x07}},
		{name: "short datetime length", fieldType: MYSQL_TYPE_DATETIME, row: RowData{OK_HEADER, 0, 0xfe, 7}},
		{name: "short time", fieldType: MYSQL_TYPE_TIME, row: RowData{OK_HEADER, 0, 8, 0, 0, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fields := []*Field{{Type: tc.fieldType}}
			_, err := tc.row.ParseBinary(fields, nil)
			require.Error(t, err)
		})
	}
}

func TestRowDataParseBinaryDoesNotReadPastRow(t *testing.T) {
	// In the client the next row follows in the same buffer, within capacity.
	buf := RowData{OK_HEADER, 0, 42, 0, 0, 0, 0, 0, 0, 0}
	fields := []*Field{{Type: MYSQL_TYPE_LONGLONG}}
	_, err := buf[:6].ParseBinary(fields, nil)
	require.ErrorIs(t, err, ErrMalformPacket)
}

func TestRowDataParseBinaryTemporal(t *testing.T) {
	fields := []*Field{{Type: MYSQL_TYPE_DATE}, {Type: MYSQL_TYPE_DATETIME}, {Type: MYSQL_TYPE_TIME}}
	row := RowData{
		OK_HEADER, 0,
		4, 0xe8, 0x07, 12, 19,
		7, 0xe8, 0x07, 12, 19, 1, 2, 3,
		8, 1, 0, 0, 0, 0, 4, 5, 6,
	}
	values, err := row.ParseBinary(fields, nil)
	require.NoError(t, err)
	require.Equal(t, "2024-12-19", string(values[0].AsString()))
	require.Equal(t, "2024-12-19 01:02:03", string(values[1].AsString()))
	require.Equal(t, "-04:05:06", string(values[2].AsString()))
}

func TestLengthEncodedStringTruncatedLength(t *testing.T) {
	for _, b := range [][]byte{{0xfc}, {0xfc, 1}, {0xfd, 1, 2}, {0xfe, 1, 2, 3, 4, 5, 6, 7}} {
		_, _, _, err := LengthEncodedString(b)
		require.ErrorIs(t, err, io.EOF)
		_, err = SkipLengthEncodedString(b)
		require.ErrorIs(t, err, io.EOF)
	}
}
