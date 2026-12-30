#!/usr/bin/env bash
# include the whole lock, including tools, tests and other targets. run after cargo fetch --locked.
set -euo pipefail
export LC_ALL=C
cd "$(dirname "$0")/.."

if [[ $# == 2 && $1 == --check ]]; then
    # independent of the vendor listing. a different version of the same crate does not count.
    awk '
        NR == FNR && /^name = "/ { name = $3; gsub(/"/, "", name) }
        NR == FNR && name && /^version = "/ {
            version = $3; gsub(/"/, "", version)
            need[name " " version] = 1
            name = ""
            n++
        }
        NR != FNR && /^Crate: / { delete need[$2 " " $3] }
        END {
            for (key in need) { print "missing notice for " key; bad = 1 }
            if (!n || bad) exit 1
        }
    ' Cargo.lock "$2"
    exit
fi
[[ $# == 0 ]] || exit 2

dir=$(mktemp -d "${TMPDIR:-/tmp}/vr-notices.XXXXXXXX")
trap 'rm -rf "$dir"' EXIT
cargo vendor --quiet --offline --locked --versioned-dirs "$dir" >/dev/null
echo 'ValkeyRaft workspace and Rust dependencies, including build, test and platform dependencies'
echo 'See LICENSE, NOTICE, licenses/LICENSE-VALKEY and licenses/LICENSE-LUA for the workspace.'
awk -F '"' '/^name = "/ { name=$2 } /^version = "/ && name { version=$2 }
    /^$/ && name { if (!external) print "Crate: " name " " version; name=""; external=0 }
    /^source = / { external=1 }
    END { if (name && !external) print "Crate: " name " " version }' Cargo.lock

for crate in "$dir"/*; do
    (
        cd "$crate"
        echo
        # cargo normalises the package fields of registry archives
        awk -F '"' '/^\[package\]$/ { pkg=1; next } /^\[/ { pkg=0 }
            pkg && /^name = / { name=$2 }
            pkg && /^version = / { version=$2 }
            pkg && /^license = / { license=$2 }
            END {
                if (!name || !version || !license) exit 1
                print "Crate: " name " " version
                print "License: " license
            }' Cargo.toml
        texts=$(find . -type f \( -iname 'licen[cs]e*' -o -iname 'copying*' -o -iname 'notice*' \) | sort)
        if [[ -z $texts ]]; then
            # these archives give their terms in the readme without a separate licence file
            case ${crate##*/} in
                r-efi-7.2.0) cat AUTHORS README.md ;;
                valuable-0.1.1) cat README.md ;;
                *) echo "no licence file in ${crate##*/}" >&2; exit 1 ;;
            esac
        else
            while IFS= read -r file; do
                printf '\n%s\n' "$file"
                cat "$file"
                echo
            done <<< "$texts"
        fi
    )
done
