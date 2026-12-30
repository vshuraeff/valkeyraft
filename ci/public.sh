#!/usr/bin/env bash
# check the same files as the gate, including new files. print file, line and class,
# never the text that it found. a file that git takes for binary has no text and is not read.
#   bash ci/public.sh            one line for each line and class
#   bash ci/public.sh --count    a table by directory and class instead
# exit codes: 0 nothing found, 1 something found, 2 the check itself failed
# classes:
#   pointer  a page or a vote that only the authors can read
#   unit     the name of a piece of work, in Markdown, in NOTICE, LICENSE, licenses/ and in comments. one letter
#            with a number is not found, but for the letter u, because the rules of docs/decisions.md have the same
#            form. u8 to u128 are types. a string of Rust and Lua is code and is not read. in all other files
#            but these, each # begins a comment, also in a string
#   home     a path below the home directory of a user
#   email    an address outside the domains that are reserved for examples, but not in licenses/
#   address  an IP address that is not loopback, unspecified, for documentation or the default bridge of docker
#   link     a link in Markdown to a file or a heading that is not there: [a](b), [a][b] and its definition, href
#            and src of a tag. links to other sites are not opened. what is code or a comment is no link, but
#            an indented block is read as text. what cannot be read is a finding too: a target with a space and
#            without <>, a reference without a definition, a comment or a block of code without an end
set -euo pipefail
cd "$(dirname "$0")/.."
trap 'exit 2' ERR
# bytes, so that every awk reads the same
export LC_ALL=C

case "$#${1:-}" in
    0 | 1--count) ;;
    *)
        echo 'usage: bash ci/public.sh [--count]' >&2
        exit 2
        ;;
esac

# the patterns do not match their own text here
texts() {
    awk '
    function report(class) { if (!seen[class]++) print FILENAME ":" FNR ": " class }
    # reports the class when a match of the pattern is not allowed
    function look(text, pattern, class,    token) {
        while (match(text, pattern)) {
            token = substr(text, RSTART, RLENGTH)
            text = substr(text, RSTART + RLENGTH)
            if (!allowed(class, token)) {
                report(class)
                return
            }
        }
    }
    function allowed(class, token,    part, n) {
        if (class == "unit") {
            gsub(/^[^a-z]+|[^a-z0-9]+$/, "", token)
            return token ~ /^u(8|16|32|64|128)s?$/
        }
        if (class == "email") {
            sub(/^.*@/, "", token)
            return tolower(token) ~ /(^|[.])(example([.](com|net|org))?|test|invalid|localhost)$/
        }
        if (class != "address") return 0
        gsub(/^[^0-9a-fA-F]+/, "", token)
        # a colon alone makes no address
        if (token ~ /:/) return gsub(/:/, ":", token) < 2 || tolower(token) ~ /^2001:0?db8:/
        n = split(token, part, ".")
        while (n) if (part[n--] > 255) return 1
        return token ~ /^(127[.]|0[.]0[.]0[.]0$|192[.]0[.]2[.]|198[.]51[.]100[.]|203[.]0[.]113[.]|172[.]17[.]0[.]1$)/
    }
    # what a line says to a reader: all of a text, and the comments of a program
    function prose(line) {
        if (FILENAME ~ /[.]md$|^(NOTICE|LICENSE|licenses[\/])/) return line
        if (FILENAME ~ /[.]rs$/) return comments(line, rust) (line ~ /doc *= *"/ ? " " line : "")
        if (FILENAME ~ /[.]lua$/) return comments(line, lua)
        return match(line, /#/) ? substr(line, RSTART) : ""
    }
    # a string or a comment can go on in the next line. then `until` is what ends it, `depth` how many comments
    # are open, `stop` a pattern for what counts in it (none: only the end does), and `said` whether it is a comment
    function comments(line, marks,    all, mark) {
        while (line != "") {
            if (until == "") {
                if (!match(line, marks)) break
                mark = substr(line, RSTART, RLENGTH)
                line = substr(line, RSTART + RLENGTH)
                if (mark == "//" || mark == "--") return all " " line
                # a character
                if (mark ~ /^\047./) continue
                depth = 1
                said = mark ~ /^(\/|--)/
                stop = ""
                if (mark == "/*") {
                    until = "*/"
                    stop = "/[*]|[*]/"
                } else if (mark ~ /\[$/) {
                    gsub(/[^=]/, "", mark)
                    until = "]" mark "]"
                } else if (mark ~ /^r/) until = "\"" substr(mark, 2, length(mark) - 2)
                else {
                    until = mark
                    stop = "\\\\.|" mark
                }
                continue
            }
            if (stop != "") match(line, stop)
            else {
                RSTART = index(line, until)
                RLENGTH = length(until)
            }
            if (!RSTART) return said ? all " " line : all
            if (said) all = all " " substr(line, 1, RSTART - 1)
            mark = substr(line, RSTART, RLENGTH)
            line = substr(line, RSTART + RLENGTH)
            if (mark == "/*") depth++
            else if (mark == until && !--depth) until = ""
        }
        return all
    }
    # a string without an end hides all comments below it
    function ended() {
        if (until == "") return
        print file ": a string or a comment has no end" >"/dev/stderr"
        exit failed = 2
    }
    BEGIN {
        rust = "//|/[*]|r#*\"|\"|\047(\\\\.|[^\\\\\047])\047"
        lua = "--(\\[=*\\[)?|\\[=*\\[|\"|\047"
        start = "(^|[^A-Za-z0-9_])"
        pages = "(ops|membership|dual|log-lifecycle|lives|wan-ordering|parallel-apply)"
        pointer = "opinions[/]|" start "(p[1-3]-[a-z0-9]|prod-[0-9][0-9][0-9])"
        # two words, which can stand on two lines
        words = start "([Ee]xchange +decision|[Vv]otes?[ -]+Q?[0-9]|[Dd]esigns? +" pages "([^a-z]|$))"
        unit = start "(u|ops-?|pa-?|ll|du|ps|rp|aw|ac|ct|be|ph|al)[0-9]+[a-z]?([^A-Za-z0-9_]|$)"
        home = "(^|[^A-Za-z0-9._~-])[/\\\\](Users|home)[/\\\\]+[A-Za-z0-9]"
        email = "[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+[.][A-Za-z][A-Za-z]+"
        x = "[0-9a-fA-F]"
        address = "(^|[^0-9.])[0-9]+[.][0-9]+[.][0-9]+[.][0-9]+" \
            "|(^|[^0-9A-Za-z_:])([fF][cCdD]" x x "|[fF][eE]80|[23]" x x x "):[0-9a-fA-F:]+"
    }
    FNR == 1 {
        ended()
        file = FILENAME
        before = ""
    }
    {
        split("", seen)
        text = $0
        sub(/^[ \t]*([\/][\/][\/!]?|#|--|[*>])?[ \t]*/, "", text)
        if ($0 ~ pointer || $0 ~ words || (before != "" && (before " " text) ~ words)) report("pointer")
        sub(/[ \t\r\\]+$/, "", text)
        before = match(text, /([Ee]xchange|[Vv]otes?|[Dd]esigns?)$/) ? substr(text, RSTART) : ""
        look(prose($0), unit, "unit")
        look($0, home, "home")
        # the notice of another project stays as it is
        if (FILENAME !~ /^licenses[\/]/) look($0, email, "email")
        look($0, address, "address")
    }
    END { if (!failed) ended() }' "$@"
}

# the first file is the list of the tracked files, the others are Markdown
links() {
    awk '
    # the name that GitHub gives to a heading
    function anchor(text,    i, n, letter) {
        text = tolower(text)
        sub(/[ \n]+$/, "", text)
        n = split("А а Б б В в Г г Д д Е е Ё ё Ж ж З з И и Й й К к Л л М м Н н О о П п Р р С с Т т У у Ф ф Х х Ц ц Ч ч Ш ш Щ щ Ъ ъ Ы ы Ь ь Э э Ю ю Я я", letter, " ")
        for (i = 1; i < n; i += 2) gsub(letter[i], letter[i + 1], text)
        gsub(/«|»|—|–|…|№|“|”|„|→|×|≥|≤/, "", text)
        # each mark of ASCII but the hyphen and the underscore
        gsub(/[!-,.\/:-@\[-^`{-~]/, "", text)
        gsub(/ /, "-", text)
        return text
    }
    function heading(text) {
        text = file "#" anchor(text)
        heads[again[text]++ ? text "-" (again[text] - 1) : text]
    }
    function breaks(text) { return gsub(/\n/, "", text) }
    function report(at) { print file ":" at ": link" }
    function link(target, at) {
        # a mark after a backslash is only a mark
        gsub(/\\/, "", target)
        if (target == "" || target ~ /^([A-Za-z][A-Za-z0-9+.-]*:|\/\/)/) return
        line_of[++count] = file ":" at
        from[count] = file
        to[count] = target
    }
    # a target at the start of the text
    function goal(text, at) {
        sub(/^[ \t\n]+/, "", text)
        if (match(text, "^" angle)) link(substr(text, 2, RLENGTH - 2), at)
        else if (match(text, "^" word)) link(substr(text, 1, RLENGTH), at)
    }
    function label(text) {
        gsub(/[ \t\n]+/, " ", text)
        gsub(/^ | $/, "", text)
        return file "[" tolower(text)
    }
    function refer(text, at) {
        if (text ~ /^\^/) return
        used[++uses] = label(text)
        user[uses] = file ":" at
    }
    # the length up to the end of the code that n backticks began, or 0
    function code(text, n,    size) {
        while (match(text, /`+/)) {
            size += RSTART + RLENGTH - 1
            if (RLENGTH == n) return size
            text = substr(text, RSTART + RLENGTH)
        }
        return 0
    }
    function tag(text, at,    part, name) {
        while (match(tolower(text), attribute)) {
            part = substr(text, RSTART + 1, RLENGTH - 1)
            text = substr(text, RSTART + RLENGTH)
            name = tolower(part)
            sub(/^[^=]*=[ \t\n]*["\047]?/, "", part)
            sub(/["\047]$/, "", part)
            if (name ~ /^(id|name)/) heads[file "#" part]
            else link(part, at)
        }
    }
    # reads the links of a text that begins at a line, and gives back what a reader sees of it
    function scan(text, at,    seen, mark, size, open, from_here, first_in_line, name) {
        while (match(text, /\\[^\n]|`+|<!--|<[A-Za-z][^<>]*>|\[|\]/)) {
            mark = substr(text, RSTART, RLENGTH)
            seen = seen substr(text, 1, RSTART - 1)
            at += breaks(substr(text, 1, RSTART - 1))
            text = substr(text, RSTART + RLENGTH)
            size = 0
            if (mark ~ /^\\/) seen = seen mark
            else if (mark ~ /^`/) {
                size = code(text, length(mark))
                seen = seen substr(text, 1, size)
            } else if (mark == "<!--") {
                size = index(text, "-->")
                if (!size) {
                    hidden = at
                    return seen
                }
                size += 2
            } else if (mark ~ /^</) tag(mark, at)
            else if (mark == "[") {
                from_here[++open] = length(seen) + 1
                first_in_line[open] = seen ~ /(^|\n) ? ? ?$/
            } else if (open) {
                name = substr(seen, from_here[open])
                if (match(text, inline)) {
                    size = RLENGTH
                    goal(substr(text, 2, size - 2), at)
                } else if (match(text, /^\([^)]*[^) \t\n][^)]*\)/)) {
                    size = RLENGTH
                    report(at)
                } else if (match(text, /^\[[^][]*\]/)) {
                    size = RLENGTH
                    refer(size > 2 ? substr(text, 2, size - 2) : name, at)
                } else if (first_in_line[open] && text ~ /^:/ && name !~ /^\^/) {
                    if (match(text, definition)) {
                        # the end of the line stays, for the definition after it
                        size = RLENGTH - (substr(text, RLENGTH, 1) == "\n")
                        goal(substr(text, 2), at)
                        defined[label(name)]
                    } else report(at)
                }
                open--
            }
            at += breaks(mark) + breaks(substr(text, 1, size))
            text = substr(text, size + 1)
        }
        return seen text
    }
    # what belongs together: a link and code can go on in the next line, but not in the next block
    function flush(    text) {
        text = block
        block = ""
        return scan(text, first)
    }
    function add(line) {
        if (block == "") first = FNR
        block = block line "\n"
    }
    # what has no end hides all links below it
    function ended() {
        flush()
        if (fence != "") report(fenced)
        if (hidden) report(hidden)
        fence = ""
        hidden = 0
    }
    function decode(text,    plain) {
        while (match(text, /%[0-9A-Fa-f][0-9A-Fa-f]/)) {
            plain = plain substr(text, 1, RSTART - 1) byte[toupper(substr(text, RSTART + 1, 2))]
            text = substr(text, RSTART + 3)
        }
        return plain text
    }
    # the path from the root of the repository
    function resolve(file, target,    part, n, i, path, depth, kept) {
        n = split(target ~ /^\// ? target : file "/../" target, part, "/")
        for (i = 1; i <= n; i++) {
            if (part[i] == "" || part[i] == ".") continue
            if (part[i] != "..") kept[++depth] = part[i]
            else if (depth-- < 1) return "outside of the repository"
        }
        for (i = 1; i <= depth; i++) path = path (i > 1 ? "/" : "") kept[i]
        return path
    }
    BEGIN {
        for (i = 1; i < 256; i++) byte[sprintf("%02X", i)] = sprintf("%c", i)
        blank = "[ \t\n]"
        quoted = "(\"[^\"]*\"|\047[^\047]*\047"
        attribute = blank "(href|src|id|name)" blank "*=" blank "*" quoted "|[^ \t\n\"\047>]+)"
        angle = "<([^<>\\\\\n]|\\\\.)*>"
        one = "([^ \t\n()\\\\]|\\\\.)"
        word = "(" one "|[(]" one "*[)])+"
        title = "(\"([^\"\\\\]|\\\\.)*\"|\047([^\047\\\\]|\\\\.)*\047|[(]([^()\\\\]|\\\\.)*[)])"
        target = blank "*(" angle "|" word ")(" blank "+" title ")?"
        inline = "^[(](" target ")?" blank "*[)]"
        definition = "^:" target "[ \t]*(\n|$)"
    }
    NR == FNR {
        path = $0
        do known[path]; while (sub(/\/[^\/]*$/, "", path))
        next
    }
    FNR == 1 {
        ended()
        file = FILENAME
    }
    # a quotation and an item of a list have the same blocks as the text around them
    {
        line = $0
        sub(/\r$/, "", line)
        sub(/^( ? ? ?>)+ ?/, "", line)
    }
    fence != "" {
        mark = line
        gsub(/[ \t]/, "", mark)
        if (index(mark, fence) == 1 && mark ~ /^(`+|~+)$/) fence = ""
        next
    }
    {
        item = sub(/^[ \t]*(([-*+]|[0-9]+[.)])[ \t]+)+/, "", line)
        if (block != "" && !item && line ~ /^ ? ? ?(=+|-+)[ \t]*$/) {
            heading(flush())
            next
        }
        fences = line ~ /^ *(```+[^`]*|~~~+.*)$/
        titled = line ~ /^ ? ? ?#+([ \t]|$)/
        if (item || fences || titled || line ~ /^[ \t]*([|]|$)/) flush()
        if (hidden) {
            if (!(n = index(line, "-->"))) next
            hidden = 0
            line = substr(line, n + 3)
            fences = titled = 0
        }
    }
    fences {
        match(line, /```+|~~~+/)
        fence = substr(line, RSTART, RLENGTH)
        fenced = FNR
        next
    }
    titled {
        sub(/^ *#+[ \t]*/, "", line)
        sub(/(^|[ \t]+)#*[ \t]*$/, "", line)
        heading(scan(line, FNR))
        next
    }
    line !~ /^[ \t]*$/ { add(line) }
    END {
        ended()
        for (i = 1; i <= uses; i++) if (!(used[i] in defined)) print user[i] ": link"
        for (i = 1; i <= count; i++) {
            path = to[i]
            head = ""
            if (match(path, /#/)) {
                head = substr(path, RSTART + 1)
                path = substr(path, 1, RSTART - 1)
            }
            sub(/[?].*/, "", path)
            path = decode(path)
            head = decode(head)
            path = path == "" ? from[i] : resolve(from[i], path)
            if ((path != "" && !(path in known)) || (head != "" && path ~ /[.]md$/ && !((path "#" head) in heads)))
                print line_of[i] ": link"
        }
    }' "$@"
}

names=$(git -c core.quotePath=off ls-files -co --exclude-standard)
all=()
pages=()
while IFS= read -r name; do
    [[ -r $name ]] || {
        printf '%s: cannot be read\n' "$name" >&2
        exit 2
    }
    all+=("$name")
    [[ $name != *.md ]] || pages+=("$name")
done <<<"$names"
# those of them that have a text. a rule of .gitignore hides no file that git tracks
texts=$(git --literal-pathspecs -c core.quotePath=off grep --untracked --no-exclude-standard -I -l -e '' -- "${all[@]}")
files=()
while IFS= read -r name; do
    files+=("$name")
done <<<"$texts"

found=$(texts "${files[@]}")
found+=$'\n'$(links <(printf '%s\n' "$names") ${pages[@]+"${pages[@]}"})
found=$(sed '/^$/d' <<<"$found" | sort -u -t: -k1,1 -k2,2n -k3)
[[ -n $found ]] || exit 0
if [[ $# == 0 ]]; then
    printf '%s\n' "$found"
    exit 1
fi

awk -F: '
function row(name,    i, sum) {
    printf "%-20s", name
    for (i = 1; i <= n; i++) {
        printf "%9d", hits[name, class[i]]
        sum += hits[name, class[i]]
    }
    printf "%9d%9d\n", sum, files[name]
}
BEGIN {
    n = split("pointer unit home email address link", class, " ")
    printf "%-20s", "directory"
    for (i = 1; i <= n; i++) printf "%9s", class[i]
    printf "%9s%9s\n", "lines", "files"
}
{
    split($1, part, "/")
    dir = $1 ~ /^crates\// ? "crates/" part[2] : $1 ~ /\// ? part[1] : "."
    if (!(dir in files)) dirs[++count] = dir
    what = $3
    sub(/^ /, "", what)
    hits[dir, what]++
    hits["all", what]++
    if (!(($1, "") in known)) {
        known[$1, ""]
        files[dir]++
        files["all"]++
    }
}
END {
    for (d = 1; d <= count; d++) row(dirs[d])
    row("all")
}' <<<"$found"
exit 1
