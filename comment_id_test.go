package taskstore

import (
	"encoding/json"
	"testing"
)

// Comment IDs arrive as JSON numbers or strings. A null, missing or escaped
// string id must not leak JSON syntax into Comment.ID.
func TestBeadsCommentIDDecoding(t *testing.T) {
	for _, tc := range []struct {
		name, raw, want string
	}{
		{"number", `{"id": 7, "text": "x"}`, "7"},
		{"string", `{"id": "c-1", "text": "x"}`, "c-1"},
		{"null", `{"id": null, "text": "x"}`, ""},
		{"missing", `{"text": "x"}`, ""},
		{"escaped", `{"id": "a\"b\\c", "text": "x"}`, `a"b\c`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var raw rawBeadsComment
			if err := json.Unmarshal([]byte(tc.raw), &raw); err != nil {
				t.Fatal(err)
			}
			if got := raw.toComment("issue-1").ID; got != tc.want {
				t.Fatalf("ID = %q, want %q", got, tc.want)
			}
		})
	}
}
