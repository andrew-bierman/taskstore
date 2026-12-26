package taskstore

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"unicode/utf8"
)

// A non-JSON error body is quoted in the error, cut to a short snippet. The cut
// must not split a multi-byte character, or the error text is invalid UTF-8.
func TestDecodeBoardAPIErrorSnippetKeepsValidUTF8(t *testing.T) {
	// "é" is two bytes, so a cut at byte 256 lands inside a character when the
	// body starts with one extra ASCII byte.
	body := "x" + strings.Repeat("é", 200)
	err := decodeBoardAPIError(http.StatusBadGateway, []byte(body))

	var apiErr *BoardAPIError
	if !errors.As(err, &apiErr) {
		t.Fatalf("decodeBoardAPIError() = %T, want *BoardAPIError", err)
	}
	if !utf8.ValidString(apiErr.Message) {
		t.Fatalf("snippet is not valid UTF-8: %q", apiErr.Message)
	}
	if !utf8.ValidString(err.Error()) {
		t.Fatalf("error text is not valid UTF-8: %q", err.Error())
	}
	if !strings.HasSuffix(apiErr.Message, "...") {
		t.Fatalf("snippet %q should still be marked as truncated", apiErr.Message)
	}
}
