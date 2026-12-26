#!/bin/sh
# Print the release notes for one version.
# Usage: scripts/changelog-notes.sh 0.1.0 [CHANGELOG.md] [PREVIOUS_CHANGELOG.md]
# That is the version's own section, without its heading, when there is one.
# Otherwise it is every [Unreleased] entry that the changelog of the release
# before does not hold. Exits non-zero when there is nothing to print.
set -eu

version="${1:?usage: changelog-notes.sh VERSION [CHANGELOG.md] [PREVIOUS_CHANGELOG.md]}"
file="${2:-CHANGELOG.md}"
previous="${3:-/dev/null}"

section() {
  awk -v v="$1" '
    /^## \[/ {
      if (found) exit
      if (index($0, "## [" v "]") == 1) { found = 1; next }
    }
    /^\[[^]]+\]: / { if (found) exit }
    found { print }
  ' "$file" | sed -e '/./,$!d'
}

blank() { [ -z "$(printf '%s' "$1" | tr -d '[:space:]')" ]; }

notes="$(section "$version")"
if blank "$notes"; then
  notes="$({ cat "$previous"; printf '\001\n'; section Unreleased; } | awk '
    # An entry is a "- " line and what is indented under it, up to the next entry or heading.
    function flush() {
      if (entry == "") return
      if (!new) old[entry] = 1
      else if (!(entry in old)) {
        if (heading != "") { print (shown++ ? "\n" : "") heading "\n"; heading = "" }
        print entry
      }
      entry = ""
    }
    /^\001$/ { flush(); new = 1; next }
    /^#/ { flush(); heading = $0; next }
    /^- / { flush(); entry = $0; gap = ""; next }
    /^[[:space:]]*$/ { gap = "\n"; next }
    gap != "" && !/^[[:space:]]/ { flush() }
    entry != "" { entry = entry gap "\n" $0; gap = "" }
    END { flush() }
  ')"
fi

if blank "$notes"; then
  echo "changelog-notes: no entry for [$version] in $file" >&2
  exit 1
fi

printf '%s\n' "$notes"
