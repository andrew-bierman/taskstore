package taskstore

import (
	"errors"
	"testing"
)

func TestBeadsAuditMapBRErrorUsesTheCode(t *testing.T) {
	base := errors.New("exit status 4")
	for _, tc := range []struct {
		name, msg string
		want      error // nil: a plain AdapterError
	}{
		{"missing issue", `{"error":{"code":"issue_not_found","message":"issue not found: x"}}`, ErrNotFound},
		{"blank id", `{"error":{"code":"invalid_id","message":"invalid issue id format: "}}`, ErrNotFound},
		{"log line first", "warn: export skipped\n{\n  \"error\": {\n    \"code\": \"issue_not_found\"}}", ErrNotFound},
		{"deleted", `{"error":{"code":"validation_failed","message":"validation failed: issue: cannot update tombstone issue: x"}}`, ErrNotFound},
		{"claimed", `{"error":{"code":"validation_failed","message":"validation failed: claim: issue x already assigned to q"}}`, ErrLostRace},
		{"no workspace", `{"error":{"code":"config_error","message":"beads_dir not found or not a .beads directory: /x"}}`, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := mapBRError(tc.msg, base)
			var adapterErr *AdapterError
			if tc.want != nil && !errors.Is(err, tc.want) || tc.want == nil && !errors.As(err, &adapterErr) {
				t.Fatalf("mapBRError = %v, want %v", err, tc.want)
			}
		})
	}
}
