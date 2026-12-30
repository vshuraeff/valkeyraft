#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

files=.
workspace=.
if [[ $# == 3 && ( $1 == --dry-run || $1 == --plan ) ]]; then
    files=$3
    if [[ -f $files/Cargo.toml ]]; then workspace=$files; fi
    set -- "$1" "$2"
fi
if [[ $# != 2 || ( $1 != --dry-run && $1 != --publish && $1 != --plan ) ]]; then
    echo "usage: $0 --plan|--dry-run|--publish vX.Y.Z[-rc.N] [non-publish fixture directory]" >&2
    exit 2
fi
mode=$1
tag=$2
if [[ $mode == --publish ]]; then
    # each in two parts, so that this file has neither
    owner=OWNER contact=CONDUCT code=0
    left=$(git grep -lF -e "$owner/REPO" -e "$contact-CONTACT") || code=$?
    if ((code == 0)); then printf 'a placeholder is left in:\n%s\n' "$left" >&2; fi
    # 1 says that there is none, and more that git could not look
    ((code == 1)) || exit 1
fi
version=$(cargo metadata --manifest-path "$workspace/Cargo.toml" --offline --locked --no-deps --format-version 1 |
    jq -er '[.packages[].version] | unique | select(length == 1) | .[0]')
number='(0|[1-9][0-9]*)'
pattern="^v${number}[.]${number}[.]${number}(-rc[.]${number})?$"
if [[ ! $tag =~ $pattern || $tag != "v$version" ]]; then
    echo "expected tag v$version, got $tag" >&2
    exit 1
fi

# accept the version heading of Keep a Changelog, with an optional Unreleased section
notes=$(awk '/^## / && !/^## \[Unreleased\]/ { if (found) exit; found=1 } found' "$files/CHANGELOG.md")
if [[ ${notes%%$'\n'*} != "## [$version]" && ${notes%%$'\n'*} != "## [$version] - "* ]]; then
    echo "newest CHANGELOG heading must be ## [$version]" >&2
    exit 1
fi
# the program holds ported code, so the licences of that code go with it
notices=(LICENSE NOTICE licenses/LICENSE-VALKEY licenses/LICENSE-LUA)
# on one line: ci/release-test.sh reads it
packed=(compose.yaml compose.n5.yaml compose.dual.yaml node0.toml node1.toml node2.toml node-join.toml n5 dual monitoring make-certs.sh valkey.conf valkey.env)
for notice in "${notices[@]}"; do
    [[ -s "$files/$notice" ]] || { echo "missing $notice" >&2; exit 1; }
done

tags=("$version")
if [[ $version == *-rc.* ]]; then
    prerelease=true
else
    prerelease=false
    tags+=("${version%.*}" latest)
fi
echo "prerelease=$prerelease tags=${tags[*]}"
if [[ $mode == --plan ]]; then exit 0; fi

commit=$(git rev-parse HEAD)
export COPYFILE_DISABLE=1
name="valkeyraft-$version-linux-amd64"
out=$(mktemp -d "${TMPDIR:-/tmp}/vr-image-release.XXXXXXXX")
echo "release files in $out"
package="$out/$name"
mkdir "$package" "$package/licenses" "$package/deploy"
for notice in "${notices[@]}"; do cp "$files/$notice" "$package/$notice"; done
cp -R "${packed[@]/#/deploy/}" "$package/deploy/"
printf '%s\n' "$notes" >"$out/notes.md"
scanner=docker.io/docker/buildkit-syft-scanner@sha256:a190379321cf51fba8c284a1834555b55e7bf58d577d574db23370461defc430
build=(docker buildx build --platform linux/amd64 --no-cache -f "$workspace/deploy/Dockerfile"
       --build-arg "VR_COMMIT=$commit" --sbom="generator=$scanner" --provenance=mode=max)

if [[ $mode == --dry-run ]]; then
    # BuildKit exports the same root filesystem and its SPDX attestation without a registry
    "${build[@]}" --output "type=local,dest=$out/root" "$workspace"
    mv "$out/root/usr/local/bin/valkeyraft" "$package/"
    mv "$out/root/usr/share/doc/valkeyraft/LICENSE-CRATES" "$package/"
    mv "$out/root/sbom.spdx.json" "$out/"
    jq -e '.spdxVersion // .predicate.spdxVersion' "$out/sbom.spdx.json"
    # what the image takes from Debian has no package manager there
    jq -e '["coreutils", "libc6", "libgcc-s1"] - [(.packages // .predicate.packages)[].name] == []' "$out/sbom.spdx.json"
    rm -rf "$out/root"
else
    [[ $GITHUB_ACTIONS == true && $GITHUB_REF == "refs/tags/$tag" && $GITHUB_SHA == "$commit" ]]
    # the account on Docker Hub has the name of the owner on GitHub. they get their tags in this order: the build
    # writes to the second one, so a first one that refuses to be written leaves no tag in either
    images=("docker.io/${GITHUB_REPOSITORY_OWNER,,}/valkeyraft" "ghcr.io/${GITHUB_REPOSITORY_OWNER,,}/valkeyraft")
    releases=$(gh api --paginate "repos/$GITHUB_REPOSITORY/releases" --jq '.[].tag_name')
    if grep -Fxq "$tag" <<<"$releases"; then
        echo "release $tag exists" >&2
        exit 1
    fi
    for image in "${images[@]}"; do
        if docker buildx imagetools inspect "$image:$version" 2>"$out/inspect.log"; then
            echo "image $image:$version exists" >&2
            exit 1
        elif ! grep -Eiq 'manifest unknown|: not found|404 Not Found' "$out/inspect.log"; then
            cat "$out/inspect.log" >&2
            exit 1
        fi
    done
    # docker hub gets a copy of what was tested, and only at the end
    image=${images[1]}
    "${build[@]}" --metadata-file "$out/build.json" \
        --output "type=image,name=$image,push=true,push-by-digest=true" .
    digest=$(jq -er '."containerimage.digest" | select(test("^sha256:[a-f0-9]{64}$"))' "$out/build.json")
    ref="$image@$digest"
    container=$(docker create --platform linux/amd64 --name "vr-image-release-$$" "$ref")
    trap 'docker rm "$container"' EXIT
    docker cp "$container:/usr/local/bin/valkeyraft" "$package/"
    docker cp "$container:/usr/share/doc/valkeyraft/LICENSE-CRATES" "$package/"
    docker rm "$container"
    trap - EXIT
    bash ci/image.sh "$ref"
    printf 'VR_IMAGE=%s\n' "$ref" >"$package/deploy/.env"
fi
bash "$workspace/ci/notices.sh" --check "$package/LICENSE-CRATES"
(
    cd "$out"
    tar -czf "$name.tar.gz" "$name"
    shasum -a 256 "$name.tar.gz" >SHA256SUMS
    shasum -a 256 -c SHA256SUMS
)
if [[ $mode == --publish ]]; then
    gh release create "$tag" --verify-tag --draft --prerelease="$prerelease" --title "$tag" --notes-file "$out/notes.md" \
        "$out/$name.tar.gz" "$out/SHA256SUMS"
    for image in "${images[@]}"; do
        args=()
        for suffix in "${tags[@]}"; do args+=(-t "$image:$suffix"); done
        docker buildx imagetools create "${args[@]}" "$ref"
        [[ $(docker buildx imagetools inspect --format '{{.Manifest.Digest}}' "$image:$version") == "$digest" ]]
    done
    gh release edit "$tag" --draft=false
fi
