package taskstore

import (
	"strings"
	"testing"
	"unicode/utf8"
)

// A long non-JSON error body is cut to 256 bytes for the error message. The cut
// must not split a multi-byte character, or the message is not valid UTF-8.
func TestDecodeBoardAPIErrorTruncatesOnRuneBoundary(t *testing.T) {
	// 3-byte runes: byte 256 falls inside the 86th rune.
	body := []byte(strings.Repeat("あ", 200))
	err := decodeBoardAPIError(502, body)
	apiErr, ok := isBoardAPIError(err)
	if !ok {
		t.Fatalf("err = %v, want *BoardAPIError", err)
	}
	if !utf8.ValidString(apiErr.Message) {
		t.Fatalf("message is not valid UTF-8: %q", apiErr.Message)
	}
	if !strings.HasSuffix(apiErr.Message, "...") {
		t.Fatalf("message = %q, want truncation marker", apiErr.Message)
	}
	if !utf8.ValidString(err.Error()) {
		t.Fatalf("Error() is not valid UTF-8: %q", err.Error())
	}
}
