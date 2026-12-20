#!/bin/sh
# Print the CHANGELOG.md section for one version, without its heading.
# Usage: scripts/changelog-notes.sh 0.1.0 [CHANGELOG.md]
# Exits non-zero when the section is missing or empty, so a tag cannot be
# released before its changelog entry has been cut from [Unreleased].
set -eu

version="${1:?usage: changelog-notes.sh VERSION [CHANGELOG.md]}"
file="${2:-CHANGELOG.md}"

notes="$(awk -v v="$version" '
  /^## \[/ {
    if (found) exit
    if (index($0, "## [" v "]") == 1) { found = 1; next }
  }
  /^\[[^]]+\]: / { if (found) exit }
  found { print }
' "$file" | sed -e '/./,$!d')"

if [ -z "$(printf '%s' "$notes" | tr -d '[:space:]')" ]; then
  echo "changelog-notes: no entry for [$version] in $file" >&2
  exit 1
fi

printf '%s\n' "$notes"
