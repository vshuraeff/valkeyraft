#!/usr/bin/env bash
# the test of ci/public.sh: a small repository with each class, and with what only looks like one
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)

repo=$(mktemp -d "${TMPDIR:-/tmp}/vr-public-test.XXXXXXXX")
trap 'rm -rf "$repo"' EXIT
cd "$repo"
git init --quiet
mkdir -p ci crates/a/src docs/sub licenses
cp "$here/public.sh" "$here/public-test.sh" ci/

fail() {
    printf '%s\n' "$@" >&2
    exit 1
}
# want <exit code> <output> [option]
want() {
    local code=0 got
    git add --all
    got=$(bash ci/public.sh "${@:3}") || code=$?
    [[ $code == "$1" && $got == "$2" ]] || fail "exit code $code, not $1. what differs (< wanted, > got):" \
        "$(diff <(printf '%s\n' "$2") <(printf '%s\n' "$got"))"
}

# the check finds nothing in itself, and nothing here
want 0 ''

# adding a file to the index changes no input of the gate
echo '[missing](absent.md)' >docs/new.md
code=0
got=$(bash ci/public.sh) || code=$?
[[ $code == 1 && $got == 'docs/new.md:1: link' ]] || fail "new file: $code $got"
want 1 'docs/new.md:1: link'
rm docs/new.md
want 0 ''

# the parts of what must not stand here in one piece either
at=@ page=opinions talk=exchange v=vote plan=design p=p number=012 unit=u
home=/Users linux=/home windows='C:\Users' ten=10. net=192.168 dns=8.8 local=fe unique=fd12

cat >docs/found.md <<EOF
$talk decision p1-$number
$talk  decision
see $page/a.md
($v 7), ${v}s 9 and 11
$v
7 of them
p2-$number
${p}3-n2-class
the $plan ops 10.2
the $plan
membership, 6.4
work of ${unit}12
the units ${unit}64 and ${unit}7b
pa-${number}, ops-4
$home/somebody/x
"$linux/somebody"
$windows\\somebody
somebody${at}corp.org
somebody${at}example.com.corp.org
${ten}1.2.3
$net.0.1:7000
169.254.1.$number
$dns.8.8
${local}80::1
$unique:3456::1
[a](missing.md)
[a](sub)  [b](../crates/a/src/b.rs) [c](sub/none.md)
[a](near.md#no-such-heading)
[a](#none)
[a](../../outside.md)
[a]: missing.md
[a](<missing file.md> "title")
[a](near.md#in-a-fence)
> the $v\\
> 7 of them
EOF
cat >crates/a/src/b.rs <<EOF
let ${unit}12 = "${unit}12"; // ${unit}12
let a = "p1-$number";
//! $v
//! 7
let url = "https://example.org/${unit}12";
EOF
echo "key = 1 # ${unit}12" >a.toml
echo "-- ${unit}12" >crates/a/src/c.lua
echo "$home/untracked" >later
printf 'later\nkept\n' >.gitignore
# tracked, whatever .gitignore says
echo "$home/somebody" >kept
git add --force kept
# a picture has no text, also where its bytes look like one
printf '\0\n# %s12\n%s/somebody\n' "$unit" "$home" >docs/picture.png

pointers=$(printf 'docs/found.md:%s: pointer\n' 1 2 3 4 6 7 8 9 11 35)
units=$(printf 'docs/found.md:%s: unit\n' 12 13 14)
homes=$(printf 'docs/found.md:%s: home\n' 15 16 17)
emails=$(printf 'docs/found.md:%s: email\n' 18 19)
addresses=$(printf 'docs/found.md:%s: address\n' 20 21 22 23 24 25)
links=$(printf 'docs/found.md:%s: link\n' 26 27 28 29 30 31 32 33)
found="a.toml:1: unit
crates/a/src/b.rs:1: unit
crates/a/src/b.rs:2: pointer
crates/a/src/b.rs:4: pointer
crates/a/src/c.lua:1: unit
$(printf '%s\n' "$pointers" "$units" "$homes" "$emails" "$addresses" "$links" | sort -t: -k2,2n)
kept:1: home"

# what only looks like one, and what the links above lead to
cat >docs/near.md <<EOF
# One heading
## A ${page} and \`a_name\`: «Ёлка», №1 — [link](sub/c.md)
## One heading
an exchange of decisions, 5 votes, a vote of 3 nodes, p50, p99, devotes 3
the design of the operations, a design
of membership. the designer ops
\`u8\` u16 u32 u64 u128 [u8; 32] v12 mu12 u_12 ops soup-4
~/x \$HOME/x /home/ <home>/x https://example.com/home/page docs/Users/x
a${at}example.com a${at}node.example.org a${at}b.invalid actions/checkout${at}v4.2 a${at}b image:9.2.2${at}sha256:12
127.0.0.1 127.8.9.10:7000 0.0.0.0 192.0.2.1 198.51.100.7 203.0.113.9 172.17.0.1 2001:db8::1 ::1
300.1.2.3 1.2.3 9.2.2 std::fd::raw feed::a sha256:fd12aa 2026:12
[a](near.md) [b](sub/) [c](/docs/sub/c.md) [d](../a.toml) [e](https://example.com/none)
[a](#one-heading) [b](near.md#one-heading-1) [c](#a-${page}-and-a_name-ёлка-1--link)
[a](mailto:a${at}example.com) \`[a](missing.md)\` a[1](2
\`\`\`sh
# in a fence
[a](missing.md)
\`\`\`
EOF
echo '# c' >docs/sub/c.md
echo "Copyright (c) somebody <somebody${at}corp.org>" >licenses/LICENSE-OTHER
echo "let a: [${unit}12; 1] = b; // u8, https://example.org" >crates/a/src/near.rs

want 1 "$found"
want 1 'directory             pointer     unit     home    email  address     link    lines    files
.                           0        1        1        0        0        0        2        2
crates/a                    2        2        0        0        0        0        4        2
docs                       10        3        3        2        6        8       32        1
all                        12        6        4        2        6        8       38        5' --count

rm docs/found.md crates/a/src/b.rs crates/a/src/c.lua a.toml kept
sed -i.bak 's/ \[d\](..\/a.toml)//' docs/near.md
rm docs/near.md.bak
want 0 ''
want 0 '' --count

# what the check cannot read is no file without a finding
rm licenses/LICENSE-OTHER
code=0
bash ci/public.sh 2>/dev/null || code=$?
[[ $code == 2 ]] || fail "a file that is gone: $code"

# the forms of a comment. u_12 stands for a unit, and a line has `found` when the check must find it there
forms() { sed "s/u_12/${unit}12/g"; }
forms >crates/a/src/forms.rs <<'EOF'
// found u_12
//found u_12
/// found u_12
//! found u_12
/* found u_12 */ let u_12 = 1;
/** found u_12 */
/*! found u_12 */
/* it goes on
   found u_12
 */ let u_12 = 1;
/* one /* in it */ found u_12 */ let u_12 = 1;
/* one /* that
*/ goes on
found u_12 */ let u_12 = 1;
/* one */ let u_12 = 1; /* and another one: found u_12 */
#[doc = "found u_12"]
let u_12 = "u_12"; // found u_12, https://example.org
let a = "// u_12"; let b = "\"// u_12";
let a = "https://example.org/u_12"; /* found u_12 */
let a = "/*"; let u_12 = 1;
let a = "docs/**"; // found u_12
let a = '"'; let u_12 = 1; // found u_12
let a = '\''; let b: &'a str = "// u_12"; // found u_12
let a = b'\\'; let r#type = "// u_12"; // found u_12
let a = r"\"; // found u_12
let a = r#"" // u_12 "#; // found u_12
let a = "it goes on \
    // u_12
    /* u_12"; // found u_12
// "a quote and /* in a comment
let u_12 = 1;
EOF
forms >crates/a/src/forms.lua <<'EOF'
-- found u_12
--found u_12
--[[ found u_12 ]] local u_12 = 1
--[==[ it goes on ]]
found u_12
]==] local u_12 = 1
-- [[ found u_12
local u_12 = "-- u_12" -- found u_12
local a = '--[[' local u_12 = 1 -- found u_12
local a = "\"--[[" local u_12 = 1 -- found u_12
local a = [[ -- u_12
-- u_12 ]] local u_12 = t[a[1]] -- found u_12
EOF
# TOML, YAML, a shell and the rest: a mark in a string counts too, as nothing here tells it from a comment
forms >forms.toml <<'EOF'
# found u_12
u_12 = 1 # found u_12
a = 1#found u_12
a = "# found u_12"
a = "u_12"
EOF
echo 'found u_12' | forms | tee NOTICE >licenses/LICENSE-FORMS

# the forms of a link. a line has `wrong` when the check must find it there. `none` is not there either, but a
# reader gets no link to it
echo '# One' >'docs/real one.md'
touch docs/real 'docs/real(1).md' docs/ж.md
cat >docs/forms.md <<'EOF'
[a](real) [a](<real>) [a]( real ) [a]()
[a](wrong)
[a](<real one.md>) [a](<real one.md#one>) [a](real%20one.md#one) [a](%D0%B6.md)
[a](<real wrong.md>)
[a](<real wrong.md> "a title")
[a](<real one.md#wrong>)
[a](real%20wrong.md)
wrong, because it has no <>: [a](real one.md)
[a](real "a title") [a](real 'a title') [a](real (a title)) [a](<real> "a (title)")
[a](wrong "a title")
[a](wrong 'a title')
[a](wrong (a title))
[a](real(1).md) [a](real\(1\).md) [a](<real(1).md>)
[a](real(wrong).md)
\[a](none) [a\](none) `[a](none)` ``a ` [a](none)`` f(none) [from, none) [none]
[a\]](real) [a\[](real) [a [b] c](real)
[a\]](wrong)
[a [b] c](wrong)
\`[a](wrong)\`
code `that goes on
[a](none)` but [a](wrong) is a link, `not code`
[a link that goes
on](real) [a](real
"a title") and [a
](wrong)
[wrong](
none)
![a](real) [![a](real)](real)
![a](wrong)
[![a](wrong)](real)
[![a](real)](wrong)
[a](https://example.com/none) [a](//example.com/none) <https://example.com/none>

<!-- [a](none) --> [a](wrong)
`<!--` [a](wrong)
<!-- it goes on

# None
```
[a](none) --> [a](wrong)
[a](#none) is wrong

<a href="real">a</a> <a id="mark"></a> <img alt="a"
  src='real'> [a](#mark)
<a href="wrong">a</a>
<img src=wrong>

[a][one] [one][] [a][ONE] [One  two][] [a][three] [a][four] [a](none [^note]
[a][wrong]
[wrong][]

[one]: <real one.md> "a title"
[one two]: real 'a title'
[three]:
  real
[four]: real
"a title"
[five]: <real wrong.md>
[six]: wrong (a title)
[seven]: real wrong.md
[^note]: none

> [a](wrong)
>
> [eight]: wrong

- [a](wrong)
- ```sh
  [a](none)
  ```
- # In a list
1. [a](#in-a-list) [a](#under-it) [a](#moved) [a](#a-link-in-it)

Under it
========
  ## Moved
# A [link](<real one.md> "a title") in it
```none``` [a](wrong)
``` sh
``` none
[a](none)
```
~~~
```
[a](none)
~~~
| [a](real) | ` |
| [a](wrong) | ` |
EOF
printf '[a](real)\r\n\r\n[a][b]\r\n\r\n[b]: real\r\n' >docs/crlf.md
# what has no end hides the rest, and that is a finding
printf '%s\n' 'wrong' '```' '[a](none)' >docs/fence.md
printf '%s\n' 'a <!-- wrong' '' '[a](none)' >docs/hidden.md

lines() { grep -n "$1" "${@:3}" /dev/null | sed "s/^\([^:]*:[0-9]*\):.*/\1: $2/"; }
want 1 "$(
    {
        lines found unit NOTICE licenses/LICENSE-FORMS forms.toml crates/a/src/forms.*
        lines wrong link docs/forms.md docs/hidden.md
        echo docs/fence.md:2: link
    } | LC_ALL=C sort -t: -k1,1 -k2,2n
)"
rm NOTICE licenses/LICENSE-FORMS forms.toml crates/a/src/forms.* docs/forms.md docs/fence.md docs/hidden.md
want 0 ''

# a check that cannot look says so
want 2 '' --cuont 2>/dev/null
echo 'let a = "no end; // of the string' >crates/a/src/open.rs
want 2 '' 2>/dev/null
rm crates/a/src/open.rs
git add --all
rm docs/sub/c.md
code=0
bash ci/public.sh >/dev/null 2>&1 || code=$?
[[ $code == 2 ]] || fail "exit code $code for a file that cannot be read"
echo 'ci/public.sh finds each class and nothing else'
