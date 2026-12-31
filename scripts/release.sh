#!/usr/bin/env bash
# The parts of a release that are only text. The workflows draft-release and after-release run them; see RELEASING.md.
#
#   scripts/release.sh next-version               the version that [Unreleased] in CHANGELOG.md calls for; nothing if it is empty
#   scripts/release.sh prepare <version>          point the changelog and README.md at the version
#   scripts/release.sh notes <version>            the version's changelog section, as notes for its GitHub release
#   scripts/release.sh move-on <version> [<date>] after the release: the next snapshot, the released schema scripts, and the date
#                                                 it came out. Needs the tag v<version>
set -euo pipefail
cd "$(dirname "$0")/.."

repo=https://github.com/khopland/tidemark
number='[0-9]+\.[0-9]+\.[0-9]+'

# section <name> [<file>]: what is under "## [<name>]"
section() {
  awk -v v="## [$1]" 'index($0, "## [") == 1 { on = index($0, v) == 1; next } /^\[[^]]*\]: / { on = 0 } on' "${2:-CHANGELOG.md}"
}

# Nothing before the first release
last_version() {
  sed -nE "s/^## \[($number)\].*/\1/p" CHANGELOG.md | head -1
}

next_version() {
  local changes last major minor patch next pom
  changes=$(section Unreleased)
  [[ "$changes" == *[![:space:]]* ]] || return 0
  pom=$(sed -nE "s/^  <version>($number)-SNAPSHOT<.*/\1/p" pom.xml | head -1)
  last=$(last_version)
  if [[ -z "$last" ]]; then
    echo "$pom"
    return
  fi
  IFS=. read -r major minor patch <<< "$last"
  if ((major > 0)) && grep -qF '**Breaking' <<< "$changes"; then
    next=$((major + 1)).0.0
  elif grep -qF '**Breaking' <<< "$changes" || [[ "$(grep '^### ' <<< "$changes" | sort -u)" != '### Fixed' ]]; then
    next=$major.$((minor + 1)).0
  else
    next=$major.$minor.$((patch + 1))
  fi
  # A higher version in the poms wins, which is how to ask for one, such as 1.0.0
  printf '%s\n' "$next" "$pom" | sort -V | tail -1
}

prepare() {
  local version=$1 last changes
  last=$(last_version)
  changes=$repo/releases/tag/v$version
  [[ -z "$last" ]] || changes=$repo/compare/v$last...v$version
  version=$version changes=$changes today=$(date +%F) repo=$repo perl -0pi -e '
    s/^## \[Unreleased\]\n/## [Unreleased]\n\n## [$ENV{version}] - $ENV{today}\n/m or die "release.sh: no [Unreleased] section\n";
    s/^\[Unreleased\]: .*\n/[Unreleased]: $ENV{repo}\/compare\/v$ENV{version}...HEAD\n[$ENV{version}]: $ENV{changes}\n/m
      or die "release.sh: no [Unreleased] link\n"' CHANGELOG.md
  version=$version perl -0pi -e '
    s/(<artifactId>tidemark-bom<\/artifactId>\s*<version>)[^<]*/$1$ENV{version}/ or die "release.sh: no version in README.md\n"' README.md
}

# Links to files of the repository lead to the files of that version
notes() {
  section "$1" | sed -E "s#\]\(([A-Za-z][A-Za-z./-]*[)\#])#]($repo/blob/v$1/\1#g"
}

# add_released_scripts <directory of the tag> <schema directory> <list>
add_released_scripts() {
  local new
  new=$( (cd "$1/$2" && shasum -a 256 V*.sql) | { grep -vxFf "$3" || true; })
  [[ -z "$new" ]] || printf '%s\n' "$new" >> "$3"
}

move_on() {
  local version=$1 date=${2:-} tag=v$1 released major minor patch
  # Git can merge an entry that main got after the release into the section of the release
  if ! diff <(git show "$tag:CHANGELOG.md" | section "$version" -) <(section "$version") >&2; then
    echo "release.sh: [$version] in CHANGELOG.md is not what $tag has. Move later entries to [Unreleased]." >&2
    exit 1
  fi
  if [[ -n "$date" ]]; then
    version=$version date=$date perl -pi -e 's/^(## \[\Q$ENV{version}\E\] - ).*/$1$ENV{date}/' CHANGELOG.md
  fi

  # From the tag, as main may have scripts by now that no release has
  released=$(mktemp -d)
  git archive "$tag" | tar -x -C "$released"
  add_released_scripts "$released" tidemark-core/src/main/resources/io/github/khopland/tidemark/schema \
    tidemark-test/src/test/resources/io/github/khopland/tidemark/released-scripts.txt
  add_released_scripts "$released" tidemark-publish/src/main/resources/io/github/khopland/tidemark/publish/schema \
    tidemark-publish/src/main/resources/io/github/khopland/tidemark/publish/released-scripts.txt
  rm -rf "$released"

  # The lowest version that can come next. draft-release picks a higher one if the changelog calls for it
  IFS=. read -r major minor patch <<< "$version"
  mvn -B -ntp -q org.codehaus.mojo:versions-maven-plugin:2.26.0:set \
    -DnewVersion="$major.$minor.$((patch + 1))-SNAPSHOT" -DprocessAllModules -DgenerateBackupPoms=false
}

command=${1:-}
if [[ "$command" != next-version && ! "${2:-}" =~ ^$number$ ]]; then
  sed -n '2,/^set /{/^#/p;}' "$0" >&2
  exit 2
fi
case "$command" in
  next-version) next_version ;;
  prepare) prepare "$2" ;;
  notes) notes "$2" ;;
  move-on) move_on "$2" "${3:-}" ;;
  *) echo "Unknown command: $command" >&2; exit 2 ;;
esac
