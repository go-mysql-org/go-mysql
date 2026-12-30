package replication

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
)

// jsonMarshalOptions changes the defaults of encoding/json/v2, which would
// change the text of JSON columns or return an error for some of them.
var jsonMarshalOptions = json.JoinOptions(
	// Sort the keys of maps, so that a document always gives the same text.
	json.Deterministic(true),
	// Escape '<', '>', '&', U+2028 and U+2029.
	jsontext.EscapeForHTML(true),
	jsontext.EscapeForJS(true),
	// Accept invalid UTF-8 and duplicate keys instead of returning an error.
	jsontext.AllowInvalidUTF8(true),
	jsontext.AllowDuplicateNames(true),
	// Keep the bytes that jsonString and jsonObject write, also if they are
	// not valid UTF-8.
	jsontext.PreserveRawStrings(true),
)

// marshalJSON returns the JSON text of a value from jsonBinaryDecoder.
func marshalJSON(v any) ([]byte, error) {
	// With &v the package uses its faster code for []any and map[string]any.
	// With v it first copies every element of a []any to the heap.
	return json.Marshal(&v, jsonMarshalOptions)
}
