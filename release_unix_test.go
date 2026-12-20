//go:build unix

package taskstore

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

// runChangelogNotes runs scripts/changelog-notes.sh, which the release
// workflow uses to turn a CHANGELOG.md section into GitHub release notes.
func runChangelogNotes(t *testing.T, version, file string) (string, error) {
	t.Helper()
	script, err := filepath.Abs(filepath.Join("scripts", "changelog-notes.sh"))
	if err != nil {
		t.Fatal(err)
	}
	out, err := exec.Command("sh", script, version, file).Output()
	return string(out), err
}

func TestChangelogNotesExtractsOneSection(t *testing.T) {
	changelog := filepath.Join(t.TempDir(), "CHANGELOG.md")
	content := `# Changelog

## [Unreleased]

## [0.2.0] - 2027-01-02

### Fixed

- Second release.

## [0.1.0] - 2026-12-21

### Added

- First release.

[Unreleased]: https://example.com/compare/v0.2.0...HEAD
[0.2.0]: https://example.com/compare/v0.1.0...v0.2.0
[0.1.0]: https://example.com/releases/tag/v0.1.0
`
	if err := os.WriteFile(changelog, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}

	got, err := runChangelogNotes(t, "0.1.0", changelog)
	if err != nil {
		t.Fatalf("extract 0.1.0: %v", err)
	}
	if want := "### Added\n\n- First release.\n"; got != want {
		t.Fatalf("notes for 0.1.0 = %q, want %q", got, want)
	}

	got, err = runChangelogNotes(t, "0.2.0", changelog)
	if err != nil {
		t.Fatalf("extract 0.2.0: %v", err)
	}
	if want := "### Fixed\n\n- Second release.\n"; got != want {
		t.Fatalf("notes for 0.2.0 = %q, want %q", got, want)
	}

	// An empty section and a missing version must both fail, so a tag cannot
	// publish a release with blank notes.
	for _, version := range []string{"Unreleased", "9.9.9"} {
		if out, err := runChangelogNotes(t, version, changelog); err == nil {
			t.Fatalf("extract %s: want error, got notes %q", version, out)
		}
	}
}
