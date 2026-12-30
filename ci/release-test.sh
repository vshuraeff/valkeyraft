#!/usr/bin/env bash
# --build also builds and checks two real archives. no tag or publication.
set -euo pipefail
cd "$(dirname "$0")/.."
[[ $# == 0 || ( $# == 1 && $1 == --build ) ]] || exit 2

dir=$(mktemp -d "${TMPDIR:-/tmp}/vr-release-test.XXXXXXXX")
trap 'rm -rf "$dir"' EXIT
export TMPDIR=$dir
src="$dir/src"
mkdir "$src"
cp -R crates ci deploy rust-toolchain.toml LICENSE NOTICE licenses "$src/"

fixture() {
    awk -v v="$1" '/^\[workspace.package\]$/ { pkg=1 }
        pkg && /^version = / { $0="version = \"" v "\""; pkg=0 } { print }' Cargo.toml >"$src/Cargo.toml"
    awk -v v="$1" '/^name = "valkeyraft-/ { pkg=1 }
        pkg && /^version = / { $0="version = \"" v "\""; pkg=0 } { print }' Cargo.lock >"$src/Cargo.lock"
    printf '## [Unreleased]\n\n## [%s] - 2026-12-27\n\nchanges\n\n## [0.0.1]\n' "$1" >"$src/CHANGELOG.md"
}

refuse() {
    local error
    if error=$(bash ci/release.sh --dry-run "$1" "$src" 2>&1); then
        echo "accepted $1 despite $2" >&2
        exit 1
    fi
    [[ $error == *"$2"* ]] || { echo "$error" >&2; exit 1; }
    echo "$error"
}

# --publish takes no fixture directory, so it runs in a repository of its own. without a workspace it ends before it
# can publish something
repo="$dir/repo"
mkdir -p "$repo/ci"
cp ci/release.sh "$repo/ci/"
git init --quiet "$repo"
publish() {
    echo "$1" >"$repo/page.md"
    git -C "$repo" add --all
    if error=$(bash "$repo/ci/release.sh" --publish v1.2.3 2>&1); then
        echo "published with $1" >&2
        exit 1
    fi
}
# in two parts, as in ci/release.sh
owner=OWNER contact=CONDUCT
for placeholder in "$owner/REPO" "$contact-CONTACT"; do
    publish "see https://example.com/$placeholder.git"
    [[ $error == *'placeholder is left in:'$'\n'page.md ]] || { echo "accepted $placeholder: $error" >&2; exit 1; }
done
publish 'see https://example.com/a/b.git'
[[ $error != *placeholder* ]] || { echo "$error" >&2; exit 1; }

fixture 1.2.3
for tag in 1.2.3 v1.2 v1.2.4 v1.2.3-rc.2 v1.2.3-rc v1.2.3-rc.01 v1.2.3-rc.2.extra; do
    refuse "$tag" 'expected tag'
done
for file in LICENSE NOTICE licenses/LICENSE-VALKEY licenses/LICENSE-LUA; do
    rm "$src/$file"
    refuse v1.2.3 "missing $file"
    touch "$src/$file"
    refuse v1.2.3 "missing $file"
    cp "$file" "$src/$file"
done

fixture 1.2.3-beta.1
refuse v1.2.3-beta.1 'expected tag'
fixture 1.2.3-rc.2
refuse v1.2.3 'expected tag'
printf '## [Unreleased]\n' >"$src/CHANGELOG.md"
refuse v1.2.3-rc.2 'newest CHANGELOG heading'
printf '## [1.2.3]\n## [1.2.3-rc.2]\n' >"$src/CHANGELOG.md"
refuse v1.2.3-rc.2 'newest CHANGELOG heading'

bash ci/notices.sh >"$dir/notices"
bash ci/notices.sh --check "$dir/notices"
awk '/^Crate: / && !removed { removed=1; next } { print }' "$dir/notices" >"$dir/incomplete"
if bash ci/notices.sh --check "$dir/incomplete"; then
    echo 'accepted a file with a missing notice' >&2
    exit 1
fi

# what a page names of deploy/ is in the archive. only the Dockerfile is not: it needs the source.
# a name with braces ends before them and is no file. ci/public.sh finds a link to a file that is not there
eval "$(grep '^packed=' ci/release.sh)"
mkdir "$dir/deploy"
cp -R "${packed[@]/#/deploy/}" "$dir/deploy/"
git grep -ohE 'deploy/[A-Za-z0-9_./-]*[A-Za-z0-9_]' -- '*.md' | sort -u | while read -r named; do
    if [[ -e $named && $named != deploy/Dockerfile && ! -e $dir/$named ]]; then
        echo "a page names $named, and the archive lacks it" >&2
        exit 1
    fi
done

for version in 1.2.3-rc.2 1.2.3; do
    fixture "$version"
    plan=$(bash ci/release.sh --plan "v$version" "$src")
    echo "$plan"
    case $version in
        1.2.3-rc.2) [[ $plan == 'prerelease=true tags=1.2.3-rc.2' ]] ;;
        1.2.3) [[ $plan == 'prerelease=false tags=1.2.3 1.2 latest' ]] ;;
    esac
    if [[ $# == 0 ]]; then continue; fi

    bash ci/release.sh --dry-run "v$version" "$src"
    name="valkeyraft-$version-linux-amd64"
    tar -xzf "$dir"/vr-image-release.*/"$name.tar.gz" -C "$dir"
    [[ -x $dir/$name/valkeyraft ]]
    for file in LICENSE NOTICE licenses/LICENSE-VALKEY licenses/LICENSE-LUA; do
        cmp "$file" "$dir/$name/$file"
    done
    bash "$src/ci/notices.sh" --check "$dir/$name/LICENSE-CRATES"
    echo "archive checked for $version"
done
