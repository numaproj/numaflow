#!/usr/bin/env bash

# Publishes versioned docs to the local gh-pages branch using mike.
#
#   publish-versions.sh [--push] [version...]
#
# Without versions, it builds "dev" from HEAD plus every release tag since
# MIN_VERSION that is not published yet. Name versions (e.g. 1.8.2) to rebuild
# only those. The highest release gets the "stable" alias. Nothing leaves this
# machine unless --push is given.

set -euo pipefail

MIN_VERSION="1.7.0"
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

# Release versions without the leading "v", oldest first. Skips pre-releases.
releases() {
  git tag -l 'v*' | sed -nE 's/^v([0-9]+\.[0-9]+\.[0-9]+)$/\1/p' | sort -V |
    sed -n "/^${MIN_VERSION//./\\.}\$/,\$p"
}

# build <version> <git ref> [alias]
build() {
  local version="$1" ref="$2" tree="$WORK_DIR/$1" release="" title="dev"
  if [[ "$version" != "dev" ]]; then
    release="v$version"
    title="v$version"
  fi
  echo "==> Building docs $version from $ref"
  git worktree add --quiet --detach "$tree" "$ref"
  cp "$OVERLAY_DIR/mkdocs-versioned.yml" "$tree/"
  cp -r "$OVERLAY_DIR/overrides" "$tree/.docs-overrides"
  (cd "$tree" && DOCS_RELEASE="$release" mike --quiet deploy --branch "$BRANCH" \
    --config-file mkdocs-versioned.yml --title "$title" --update-aliases "$version" ${3:+"$3"})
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
    git ls-files -- '*.html' | grep -vE '^([0-9]+\.[0-9]+\.[0-9]+|dev|stable)/' | while read -r page; do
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

latest="$(releases | tail -n 1)"
if [[ $# -gt 0 ]]; then
  versions=("$@")
else
  versions=()
  for version in $(releases); do
    git cat-file -e "$BRANCH:$version" 2>/dev/null || versions+=("$version")
  done
  versions+=(dev)
fi

for version in "${versions[@]}"; do
  if [[ "$version" == "dev" ]]; then
    build dev HEAD
  elif [[ "$version" == "$latest" ]]; then
    build "$version" "refs/tags/v$version" stable
  else
    build "$version" "refs/tags/v$version"
  fi
done

# Only the old single-version site has a sitemap at the root.
if git cat-file -e "$BRANCH:sitemap.xml" 2>/dev/null && git cat-file -e "$BRANCH:stable" 2>/dev/null; then
  migrate_unversioned_site
  (cd "$OVERLAY_DIR/../.." && mike set-default --branch "$BRANCH" stable)
fi

if [[ "$push" == "true" ]]; then
  git push "$REMOTE" "$BRANCH"
fi
