#!/usr/bin/env bash

# Publishes versioned docs to the local gh-pages branch using mike.
#
#   publish-versions.sh [--push] [version...]
#
# Docs are published per minor release (e.g. 1.8), built from its latest patch
# tag. Without versions, it builds "dev" from HEAD plus every minor since
# MIN_VERSION whose latest patch is not published yet. Name versions (e.g. 1.8
# or dev) to rebuild only those. The highest minor gets the "stable" alias.
# Nothing leaves this machine unless --push is given.

set -euo pipefail

MIN_VERSION="1.7"
BRANCH="gh-pages"
REMOTE="origin"

cd "$(git rev-parse --show-toplevel)"
OVERLAY_DIR="$PWD/hack/docs"
WORK_DIR="$(mktemp -d)"

cleanup() {
  rm -rf "$WORK_DIR"
  git worktree prune
}
trap cleanup EXIT

# "<minor> <latest patch>" per minor since MIN_VERSION, oldest first. Skips pre-releases.
releases() {
  git tag -l 'v*' | sed -nE 's/^v([0-9]+\.[0-9]+\.[0-9]+)$/\1/p' | sort -V |
    awk -F. -v min="$MIN_VERSION" '
      BEGIN { split(min, m, ".") }
      $1 > m[1] || ($1 == m[1] && $2 >= m[2]) {
        minor = $1 "." $2
        if (!(minor in latest)) order[++n] = minor
        latest[minor] = $0
      }
      END { for (i = 1; i <= n; i++) print order[i], latest[order[i]] }'
}

# Patch release the published docs of a minor were built from, empty if none.
published_release() {
  local json
  json="$(git show "$BRANCH:versions.json" 2>/dev/null)" || return 0
  python3 -c '
import json, sys
for v in json.loads(sys.stdin.read()):
    if v["version"] == sys.argv[1]:
        print((v.get("properties") or {}).get("release", ""))
' "$1" <<<"$json"
}

# build <version> <patch release, empty for dev> [alias]
build() {
  local version="$1" release="$2" tree="$WORK_DIR/$1" ref="HEAD" title="dev"
  if [[ -n "$release" ]]; then
    ref="refs/tags/v$release"
    title="v$version"
  fi
  echo "==> Building docs $version from $ref"
  git worktree add --quiet --detach "$tree" "$ref"
  cp "$OVERLAY_DIR/mkdocs-versioned.yml" "$tree/"
  cp -r "$OVERLAY_DIR/overrides" "$tree/.docs-overrides"
  (cd "$tree" && DOCS_RELEASE="${release:+v$release}" mike --quiet deploy --branch "$BRANCH" \
    --config-file mkdocs-versioned.yml --title "$title" --update-aliases \
    ${release:+--prop-set-string "release=$release"} "$version" ${3:+"$3"})
  git worktree remove --force "$tree"
}

# The site used to live at the root of the branch. Replace those pages with
# redirects to stable/ so existing links keep working. Assets stay, as other
# sites may embed them.
migrate_unversioned_site() {
  local tree="$WORK_DIR/site" page path
  git worktree add --quiet "$tree" "$BRANCH"
  (
    cd "$tree"
    rm -rf search sitemap.xml sitemap.xml.gz
    git ls-files -- '*.html' | grep -vE '^([0-9]+\.[0-9]+|dev|stable)/' | while read -r page; do
      path="${page%index.html}"
      case "$page" in
        index.html) continue ;; # written by "mike set-default"
        404.html)
          cat > "$page" <<'HTML'
<!DOCTYPE html>
<html lang="en">
<head><meta charset="utf-8"><title>Page not found - Numaflow</title></head>
<body><h1>Page not found</h1><p><a href="/">Go to the Numaflow documentation</a></p></body>
</html>
HTML
          ;;
        *)
          cat > "$page" <<HTML
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Redirecting</title>
<link rel="canonical" href="https://numaflow.numaproj.io/stable/$path">
<script>location.replace("/stable/$path" + location.search + location.hash)</script>
<meta http-equiv="refresh" content="1; url=/stable/$path">
</head>
<body>Redirecting to <a href="/stable/$path">/stable/$path</a></body>
</html>
HTML
          ;;
      esac
    done
    git add -A
    git commit --quiet --signoff -m "docs: redirect unversioned pages to stable"
  )
  git worktree remove --force "$tree"
}

push=false
if [[ "${1:-}" == "--push" ]]; then
  push=true
  shift
fi

# Start from what is published, unless a local branch already exists.
if ! git show-ref --verify --quiet "refs/heads/$BRANCH"; then
  git branch --no-track "$BRANCH" "$REMOTE/$BRANCH"
fi

all_releases="$(releases)"
if [[ -z "$all_releases" ]]; then
  echo "No release tags since v$MIN_VERSION; fetch tags first." >&2
  exit 1
fi
latest="$(tail -n 1 <<<"$all_releases" | cut -d' ' -f1)"

release_of() {
  awk -v minor="$1" '$1 == minor { print $2 }' <<<"$all_releases"
}

if [[ $# -gt 0 ]]; then
  versions=("$@")
  for version in "${versions[@]}"; do
    if [[ "$version" != "dev" && -z "$(release_of "$version")" ]]; then
      echo "Unknown version $version; expected dev or a minor release such as $latest." >&2
      exit 1
    fi
  done
else
  versions=()
  while read -r minor release; do
    [[ "$(published_release "$minor")" == "$release" ]] || versions+=("$minor")
  done <<<"$all_releases"
  versions+=(dev)
fi

for version in "${versions[@]}"; do
  if [[ "$version" == "dev" ]]; then
    build dev ""
  elif [[ "$version" == "$latest" ]]; then
    build "$version" "$(release_of "$version")" stable
  else
    build "$version" "$(release_of "$version")"
  fi
done

# Only the old single-version site has a sitemap at the root.
if git cat-file -e "$BRANCH:sitemap.xml" 2>/dev/null && git cat-file -e "$BRANCH:stable" 2>/dev/null; then
  migrate_unversioned_site
  mike set-default --branch "$BRANCH" stable
fi

if [[ "$push" == "true" ]]; then
  git push "$REMOTE" "$BRANCH"
fi
