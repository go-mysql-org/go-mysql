package replication

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestMarshalJSON checks the output that depends on jsonMarshalOptions.
func TestMarshalJSON(t *testing.T) {
	tests := []struct {
		name     string
		input    any
		expected string
	}{
		{"sorted keys", map[string]any{"c": 1, "a": 2, "b": map[string]any{"z": nil, "y": true}}, `{"a":2,"b":{"y":true,"z":null},"c":1}`},
		{"HTML", "<a>&", `"\u003ca\u003e\u0026"`},
		{"HTML in text mode", jsonString("<a>&"), `"\u003ca\u003e\u0026"`},
		{"line separators", "\u2028\u2029", `"\u2028\u2029"`},
		{"line separators in text mode", jsonString("\u2028\u2029"), `"\u2028\u2029"`},
		{"invalid UTF-8", "a\xffb", "\"a\ufffdb\""},
		{"invalid UTF-8 in text mode", jsonString("a\xffb"), "\"a\xffb\""},
		{"invalid UTF-8 in a nested key", []any{jsonObject{keys: []string{"\xff"}, values: []any{jsonString("\xfe")}}}, "[{\"\xff\":\"\xfe\"}]"},
		{"duplicate keys", jsonObject{keys: []string{"a", "a"}, values: []any{int16(1), int16(2)}}, `{"a":1,"a":2}`},
		{"empty containers", []any{[]any{}, map[string]any{}, jsonObject{}}, `[[],{},{}]`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := marshalJSON(tt.input)
			require.NoError(t, err)
			require.Equal(t, tt.expected, string(result))
		})
	}
}
