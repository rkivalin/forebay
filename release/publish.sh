#!/bin/sh
# Publishes a release of forebay: a signed tag with the release notes as its
# message, and a GitHub release with the same notes and no files. See
# "Releases" in AGENTS.md.
#
#   release/publish.sh [--notes-file FILE]
#
#   --notes-file FILE  the release notes, in Markdown. Needed unless the tag
#                      exists, whose message has them.
#
# The version is the base number, the first part of the version in
# Cargo.toml (N.0.0), and the build number, the count of commits: 0.143. A
# release is made from main as GitHub has it, once CI has passed on it. A run
# that stopped after the tag was made goes on from there when it is started
# again, while main is still the same commit.
set -eu

die() { printf 'error: %s\n' "$*" >&2; exit 1; }

notes_file=''
while [ $# -gt 0 ]; do
  case $1 in
    --notes-file )
      [ -n "${2:-}" ] || die "--notes-file needs a value"
      case $2 in
        /* ) notes_file=$2 ;;
        * ) notes_file=$PWD/$2 ;;
      esac
      shift 2 ;;
    -h | --help ) sed -n '1d; /^#/!q; s/^# \{0,1\}//p' "$0"; exit 0 ;;
    * ) die "unknown argument: $1; see --help" ;;
  esac
done

root=$( CDPATH='' cd -- "$( dirname -- "$0" )/.." && pwd )
cd "$root"

for tool in gh jq; do
  command -v "$tool" >/dev/null || die "a release needs $tool: install it first"
done

crate=$( sed -n '/^\[package\]/,/^\[/s/^version = "\(.*\)"$/\1/p' Cargo.toml )
printf '%s\n' "$crate" | grep -Eq '^[0-9]+\.0\.0$' ||
  die "the version in Cargo.toml must be N.0.0, N being the base number, not '$crate'"
[ "$( git rev-parse --is-shallow-repository )" = false ] ||
  die "a shallow clone doesn't have every commit to count: run git fetch --unshallow first"
version=${crate%%.*}.$( git rev-list --count HEAD )
tag=v$version
head=$( git rev-parse HEAD )
short=$( git rev-parse --short HEAD )

[ -z "$( git status --porcelain )" ] || die "uncommitted changes: commit or remove them first"
[ "$( git symbolic-ref --quiet --short HEAD )" = main ] || die "a release is made from main: switch to it first"
git fetch --quiet origin main
[ "$( git rev-parse FETCH_HEAD )" = "$head" ] ||
  die "$short is not what origin has as main: push it first, or pull"

theirs=$( git ls-remote origin "refs/tags/$tag" )
ours=$( git rev-parse --quiet --verify "refs/tags/$tag" ) || ours=''
[ -z "$theirs" ] || [ "${theirs%%[[:space:]]*}" = "$ours" ] ||
  die "origin has a tag $tag that this clone lacks: get it with git fetch --force origin tag $tag and start again"
if [ -n "$ours" ]; then
  [ "$( git rev-parse "refs/tags/$tag^{commit}" )" = "$head" ] ||
    die "$tag names another commit than $short: remove it with git tag -d $tag if it was never pushed"
  git verify-tag "$tag" 2>/dev/null ||
    die "git verify-tag $tag finds no good signature: remove the tag with git tag -d $tag if it was never pushed"
fi
if gh release view "$tag" >/dev/null 2>&1; then
  die "$tag is published already"
fi

tmp=$( mktemp -d )
trap 'rm -rf "$tmp"' EXIT
notes=$tmp/notes.md
if [ -n "$notes_file" ]; then
  cat -- "$notes_file" >"$notes" || die "can't read the release notes in $notes_file"
elif [ -n "$ours" ]; then
  git tag --list --format='%(contents:body)' "$tag" >"$notes"
else
  die "no release notes: write them into a file and pass it with --notes-file"
fi
grep -q '[^[:space:]]' "$notes" || die "the release notes are empty"
# The signature of the tag has to begin on a line of its own.
[ -z "$( tail -c 1 "$notes" )" ] || printf '\n' >>"$notes"

run=$( gh run list --workflow ci.yml --commit "$head" --limit 1 --json databaseId,status,conclusion,url )
field() { printf '%s\n' "$run" | jq -r ".[0].$1"; }
[ "$( printf '%s\n' "$run" | jq length )" -gt 0 ] ||
  die "CI hasn't run on $short: wait for its run to begin"
if [ "$( field status )" != completed ]; then
  printf 'waiting for CI on %s: %s\n' "$short" "$( field url )"
  gh run watch "$( field databaseId )" --exit-status >/dev/null || die "CI didn't pass on $short: see $( field url )"
elif [ "$( field conclusion )" != success ]; then
  die "CI ended in $( field conclusion ) on $short: see $( field url )"
fi

if [ -z "$ours" ]; then
  { printf 'forebay %s\n\n' "$version"; cat "$notes"; } >"$tmp/message"
  git tag --sign --cleanup=verbatim --file "$tmp/message" "$tag" "$head"
fi
git push --quiet origin "refs/tags/$tag"
gh release create "$tag" --verify-tag --title "forebay $version" --notes-file "$notes"
printf 'done: forebay %s\n' "$version"
