//! every lua text that valkey accepts is accepted after the rewrite of transform.lua and means the
//! same: each token that an edit removes or replaces, beside everything that can stand next to it,
//! and generated texts. a text runs once as valkey takes it and once behind the guard

use std::collections::BTreeMap;

use super::script_limits::{invoke, native};
use super::{Conn, Reply, Valkey, enabled, script};

/// what a text can use. f, o.f and o:m note their arguments and give o, 2, 's'; c gives their number
/// and 's'; o.g gives f; run(7, 8) is the text itself
const HEAD: &str = "local out = {} \
    local function text(v) \
      if type(v) == 'function' then return 'function' end \
      if type(v) ~= 'table' then return type(v) .. ' ' .. tostring(v) end \
      if v.id then return v.id end \
      local s = '{' \
      for i = 0, 60 do if v[i] ~= nil then s = s .. i .. '=' .. text(v[i]) .. ',' end end \
      return s .. 'x=' .. text(v.x) .. '}' \
    end \
    local function note(...) \
      local s = '' \
      for i = 1, select('#', ...) do s = s .. text((select(i, ...))) .. ';' end \
      out[#out + 1] = s \
    end \
    local o = {id = 'o', n = 5, s = 'str', t = {4, 5, x = 6}} \
    o.o = o \
    function o.f(...) note('f', ...) return o, 2, 's' end \
    function o:m(...) note('m', self, ...) return o, 2, 's' end \
    function o.c(...) note('c', ...) return select('#', ...), 's' end \
    function o.g(...) note('g', ...) return o.f end \
    local f, c = o.f, o.c ";

fn whole(text: &str) -> String {
    format!("{HEAD}local function run(...) {text}\nend note(run(7, 8)) note(o.k, o.t) return out")
}

fn shown(reply: &Reply) -> String {
    match reply {
        Reply::Array(Some(notes)) => {
            format!("{:?}", notes.iter().map(Reply::text).collect::<Vec<_>>())
        }
        other => format!("{other:?}"),
    }
}

#[derive(Default)]
struct Seen {
    accepted: usize,
    refused: usize,
    raised: usize,
    /// texts that ran, by the inserted call that they hold
    helpers: BTreeMap<&'static str, usize>,
    wrong: Vec<String>,
}

const HELPERS: [&str; 10] = [
    "len", "index", "method", "charge", "concat", "slots", "track", "write", "operand", "collect",
];

impl Seen {
    /// whether valkey accepts the body
    fn compare(&mut self, c: &mut Conn, body: &str) -> bool {
        let expected = native(c, body, &[], &[]);
        let refused =
            matches!(&expected, Reply::Error(text) if text.contains("Error compiling script"));
        let prepared = c.call(&script::prepare_code(&body.to_owned().into()).unwrap());
        let problem = match (&prepared, refused) {
            (Reply::Error(_), true) => None,
            (Reply::Bulk(Some(source)), false) => {
                let source = String::from_utf8_lossy(source);
                for name in HELPERS {
                    if source.contains(&format!("__vr_{name}(")) {
                        *self.helpers.entry(name).or_default() += 1;
                    }
                }
                let actual = invoke(c, body, &[], &[], "");
                // the texts of errors are compared in border.rs
                let raised = matches!(expected, Reply::Error(_));
                self.raised += usize::from(raised);
                let same = actual == expected || raised && matches!(actual, Reply::Error(_));
                (!same).then_some(actual)
            }
            _ => Some(prepared),
        };
        if let Some(problem) = problem {
            let text = body.strip_prefix(HEAD).unwrap_or(body);
            self.wrong.push(format!(
                "{text}\n  guard  {}\n  valkey {}",
                shown(&problem),
                shown(&expected)
            ));
        }
        if refused {
            self.refused += 1;
        } else {
            self.accepted += 1;
        }
        !refused
    }

    fn finish(&self) {
        println!(
            "{} accepted, {} refused by valkey, {} raised, helpers {:?}",
            self.accepted, self.refused, self.raised, self.helpers
        );
        assert!(
            self.wrong.is_empty(),
            "{} texts\n{}",
            self.wrong.len(),
            self.wrong[..self.wrong.len().min(12)].join("\n")
        );
        for name in HELPERS {
            assert!(self.helpers.contains_key(name), "no text calls {name}");
        }
    }
}

const GAPS: [&str; 7] = [
    "",
    " ",
    "\n",
    "\t--c\n",
    "--[[c]]",
    "--[==[ ]]\n]==]",
    "\r\n",
];

/// two tokens that would become others when nothing stands between them
fn joined(left: &str, right: &str) -> bool {
    let word = |ch: char| ch.is_ascii_alphanumeric() || ch == '_';
    let (Some(last), Some(first)) = (left.chars().last(), right.chars().next()) else {
        return false;
    };
    word(last) && word(first)
        || last.is_ascii_digit() && first == '.'
        || last == '.' && (first == '.' || first.is_ascii_digit()) && (left, right) != ("...", "..")
        || last == '-' && first == '-'
        || left == "[" && first == '['
}

/// opens the arguments of a call. lua refuses it at the start of a line, except behind a name that
/// starts a constructor: there it reads one token ahead and does not see the line
const CALL: &str = "@(";

/// the tokens, with a gap of the caller's choice before each of them
fn join<'a>(tokens: &[&str], mut gap: impl FnMut(&str) -> &'a str) -> String {
    let mut text = String::new();
    let (mut before, mut left) = ("", "");
    for &token in tokens {
        let mut between = gap(left);
        if token == CALL && before != "{" && between.contains('\n') {
            between = "";
        }
        if between.is_empty() && joined(left, token) || left == "-" && between.starts_with('-') {
            text.push(' ');
        }
        text += between;
        text += if token == CALL { "(" } else { token };
        (before, left) = (left, token);
    }
    text
}

/// calls of every form between every kind of neighbour
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn a_call_keeps_its_delimiters() {
    if !enabled() {
        return;
    }
    const CALLEES: [&str; 9] = [
        "f",
        "o . f",
        "o [ 'f' ]",
        "o : m",
        "( f )",
        "o . g @( )",
        "o . g { c @( ) }",
        "o . g 'x'",
        "o . o : m { ... } . o : m",
    ];
    let long = |count: usize| format!("{{ {} c @( 1 , 2 ) }}", "1 , ".repeat(count - 1));
    let (at_limit, over_limit) = (long(50), long(51));
    let arguments = [
        "@( )",
        "@( ... )",
        "@( { c @( ) } )",
        "'text'",
        "[[text]]",
        "{ }",
        "{ 1 }",
        "{ c @( ) }",
        "{ c @( ) , }",
        "{ c @( ) ; }",
        "{ 1 ; c 'x' }",
        "{ 1 , c { ... } , }",
        "{ ... }",
        "{ ( ... ) }",
        "{ ( c @( ) ) }",
        "{ o : m @( ) }",
        "{ x = c @( ) }",
        "{ [ 1 ] = c @( ) }",
        "{ c @( ) , x = 1 }",
        "{ x = 1 , c @( ) }",
        "{ c @( ) .. 'a' }",
        "{ # { c { } } .. 'a' }",
        "{ { c @( ) } }",
        "{ { ... } , { c @( ) } , c @( ) }",
        "{ f { c { c @( ) } } }",
        "{ function @( ... ) return { ... } end }",
        &at_limit,
        &over_limit,
    ];
    const BEHIND: [&str; 7] = [
        "",
        ". n",
        ". o : m { c @( ) }",
        "[ 'o' ] . s .. 'x'",
        ". n + 1",
        ". o . f { ... }",
        ": m 'x' : m { c @( ) , ... }",
    ];
    // # stands for the call. the first three are statements, so they need a call at the end
    const AROUND: [&str; 12] = [
        "#",
        "do # end # ;",
        "f @( ) ; #",
        "return #",
        "note @( # )",
        "note { # }",
        "note { 1 , # }",
        "local a , b , d = # note @( a , b , d )",
        "o . k = #",
        "o . t [ c @( ) ] = # , 1",
        "if # then note @( ) end",
        "note @( ( # ) , not ( # ) , 1 )",
    ];
    let vk = Valkey::start();
    let mut conn = vk.conn();
    let mut seen = Seen::default();
    let mut turn = 0;
    for callee in CALLEES {
        for given in arguments {
            // the other lists turn at different speeds, so each combination of the three occurs
            for _ in 0..3 {
                let gap = GAPS[turn % GAPS.len()];
                let behind = BEHIND[turn / GAPS.len() % BEHIND.len()];
                let called = behind.is_empty() || behind.starts_with(':');
                let around = &AROUND[if called { 0 } else { 3 }..];
                let around = around[turn / (GAPS.len() * BEHIND.len()) % around.len()];
                turn += 1;
                let text = around.replace('#', &format!("{callee} {given} {behind}"));
                let tokens: Vec<_> = text.split(' ').filter(|token| !token.is_empty()).collect();
                let body = whole(&join(&tokens, |_| gap));
                if !seen.compare(&mut conn, &body) {
                    seen.wrong.push(format!("not lua: {body}"));
                }
            }
        }
    }
    assert_eq!(seen.raised, 0, "a text that stops early shows less");
    seen.finish();
}

/// the other edits: index, method, operator, assignment, return and the charge before a statement.
/// valkey takes each text with any gap between its tokens
#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn an_edit_keeps_the_expression_around_it() {
    if !enabled() {
        return;
    }
    let vk = Valkey::start();
    let mut conn = vk.conn();
    let mut seen = Seen::default();
    for text in [
        // . and [ ] of a read, a method, and names that are words of the guard
        "return o . t . x , o [ 't' ] [ 2 ] , o . o [ [[t]] ] . x , o [ [=[o]=] ] . n",
        "return ( o ) . n , ( o . t ) [ 1 ] , ( { 1 , 2 } ) [ 2 ] , ( { x = 3 } ) . x , ( 'x' ) . len == nil",
        "return ( 'x' ) : rep @( 2 ) , o . s : upper @( ) : lower @( ) , ( o . s .. 'x' ) : len @( )",
        "local __vr_index , __vr_collect = o , c return __vr_index . n , { __vr_collect @( ) }",
        "return { [ o . n ] = 1 , [ # o . t ] = 2 , [ o . t [ 1 ] ] = 3 , x = { o . n } }",
        // operators
        "return # o . t , ( # o . s ) ^ 2 , - # o . s , not # o . s , - - o . n , - - - 1",
        "return - o . n ^ 2 , 2 ^ - o . n , - '2' ^ '2' , - o . t [ 1 ] * - '3'",
        "return 1 .. 2 , ... .. 'x' , o . n .. o . s .. 1 + 2 .. 'x' , .5 .. '' , 0x1F .. 1e+2 .. 3.",
        "return o . n + '1' * o . n % 3 - 1 / 4 , o . n < 6 , '1' .. '' <= '2' , o . n ~= 5 , 1 == 1 and o . n or c @( )",
        "return o . n > 1 and o . s .. 'x' or not o . n == nil , # 'x' == 1 and # { 1 , 2 }",
        // the call of an inserted function is what a return gives
        "return o . n",
        "return o . s .. 1 ;",
        "return # o . t",
        "return ( ... )",
        "return ( c @( 1 ) ) , ( c @( 1 ) )",
        "return ...",
        "return",
        "return ;",
        // targets
        "o . k = 1 o . k = o . k + 1 ; ( o ) . k = o . k + 1 ( o . o ) . k = o . k + 1",
        "o [ 'k' ] = c @( 1 ) , c @( 2 ) o . o . t [ 1 ] = o . t [ 2 ] o . t [ o . t [ 2 ] ] = nil",
        "f { 1 } . k = 2 ; ( f { ... } ) . k = { c @( ) } o : m 'x' . o [ 'k' ] = ...",
        "o . k = function @( ... ) return ... end note @( o . k @( 1 , 2 ) ) o . k = { ... }",
        "local a , b = 1 , 2 a , b = b , a note @( a , b ) a , b = c @( ) note @( a , b )",
        "function o . h @( ... ) return { ... } end function o . o : i @( ) return self . n end return o . h @( 1 ) , o : i @( )",
        // statements and what a charge stands before
        "f @( ) ; ( f ) @( 1 ) ; ( f ) { ... } do ( f ) 'x' end do ( o . f ) { c @( ) } end",
        "if ( o . n ) == 5 then ( f ) @( ) elseif o then f @( ) else ( f ) { } end",
        "for i = '1' , o . n , '2' do if i == 3 then break end ( f ) @( i ) end",
        "for i = c { } , # o . t do f { i , c @( ) } end for i , v in ipairs { c @( ) } do f @( i , v ) end",
        "for i , v in ipairs @( { ... } ) do ( f ) @( i , v ) end for k , v in next , { 7 } do f { k , v } end",
        "local i = 0 while i < o . n do i = i + 1 if i == 2 then break ; end end return i",
        "local i = 0 repeat local j = i + 1 i = j until j >= o . n return i",
        "do end do local a end local function g @( ... ) return arg == nil , ... end return g { ... } , g @( ... )",
        "local function g @( a , ... ) return arg . n , arg [ 1 ] end return g @( 1 , 2 , 3 )",
        "return ( function @( ... ) return { ... , ... } end ) @( 1 , 2 ) , ( function @( ) end ) @( )",
    ] {
        let tokens: Vec<_> = text.split(' ').collect();
        for gap in GAPS {
            let body = whole(&join(&tokens, |_| gap));
            if !seen.compare(&mut conn, &body) {
                seen.wrong.push(format!("not lua: {body}"));
            }
        }
    }
    // a constructor reads one token beyond a name at the start of an element. so valkey accepts these
    // arguments on a line of their own, and nowhere else
    for (accepted, text) in [
        (true, "return {f\n(1)}"),
        (true, "return {c\n(1), c()}"),
        (true, "return {1, c\n(1)}"),
        (true, "return {x = 1, c--c\n(1), c()}"),
        (true, "return {c\n(1) .. 'x'}"),
        (true, "return {c\n(1) + 1, 2}"),
        (true, "return {f\n(1).n}"),
        (true, "return {f\n(1).o:m{c()}, 1}"),
        (true, "f{c\n(c\n{c()})}"),
        (false, "return {[1] = c\n(1)}"),
        (false, "return {o.f\n(1)}"),
        (false, "return f\n(1)"),
        (false, "f()\n(f)()"),
        // the last line of a body can be a comment
        (true, "return f{c()}--"),
        (true, "f{c()}--[[c]]"),
    ] {
        if seen.compare(&mut conn, &whole(text)) != accepted {
            seen.wrong
                .push(format!("accepted is not {accepted}: {text}"));
        }
    }
    assert_eq!(seen.raised, 0, "a text that stops early shows less");
    for body in [
        "",
        "--",
        "--[[c]]",
        ";",
        "return",
        "return --c",
        "return{...}",
        "return{(...)}",
    ] {
        seen.compare(&mut conn, body);
    }
    seen.finish();
}

struct Rng(u64);

impl Rng {
    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 16) % n as u64) as usize
    }

    fn pick(&mut self, items: &[&'static str]) -> &'static str {
        items[self.below(items.len())]
    }
}

/// writes the tokens of a text whose values have the types that their places need, so most texts run
/// to their end. deep bounds the nesting
struct Writer {
    rng: Rng,
    tokens: Vec<&'static str>,
    /// ... has a value here
    varargs: bool,
}

const NUMBERS: [&str; 9] = ["1", "2", "7", "0x1F", ".5", "3.", "1e+2", "2E-1", "'10'"];
const STRINGS: [&str; 8] = [
    "'a'",
    "\"b'\\\"\"",
    "'\\\n\\65'",
    "[[d]]",
    "[=[e]]=]",
    "[[\ng--]]",
    "'--'",
    "''",
];

impl Writer {
    fn put(&mut self, text: &'static str) {
        self.tokens.extend(text.split(' '));
    }

    fn number(&mut self, deep: usize) {
        if deep == 0 {
            let number = self.rng.pick(&NUMBERS);
            return self.put(number);
        }
        let deep = deep - 1;
        match self.rng.below(9) {
            0 => {
                self.object(deep);
                self.put(". n");
            }
            1 => {
                self.put("#");
                self.string(deep);
            }
            2 => {
                let part = self
                    .rng
                    .pick(&["# { }", "# { 1 , 2 ; }", "# o . t", "# { c { } }"]);
                self.put(part);
            }
            3 => {
                self.put("-");
                self.number(deep);
            }
            4 => {
                self.put("(");
                self.number(deep);
                self.put(")");
            }
            5 => {
                let callee = self.rng.pick(&["c", "o . c", "( c )", "o [ 'c' ]"]);
                self.put(callee);
                self.arguments(deep);
            }
            6 => self.number(0),
            _ => {
                self.number(deep);
                let operator = self.rng.pick(&["+", "-", "*", "/", "%", "^"]);
                self.put(operator);
                self.number(deep);
            }
        }
    }

    fn string(&mut self, deep: usize) {
        if deep == 0 {
            // in parentheses, because a method or an index can follow
            self.put("(");
            let string = self.rng.pick(&STRINGS);
            self.tokens.push(string);
            return self.put(")");
        }
        let deep = deep - 1;
        match self.rng.below(6) {
            0 => {
                self.object(deep);
                self.put(". s");
            }
            1 => {
                self.put("(");
                self.string(deep);
                self.put("..");
                self.number(deep);
                self.put(")");
            }
            2 => {
                self.string(deep);
                let method =
                    self.rng
                        .pick(&[": upper @( )", ": sub @( 1 , 2 )", ": rep @( 2 , nil )"]);
                self.put(method);
            }
            3 => self.string(0),
            _ => {
                self.put("(");
                self.number(deep);
                self.put("..");
                self.string(deep);
                self.put("..");
                self.string(deep);
                self.put(")");
            }
        }
    }

    /// a prefix expression whose value is o
    fn object(&mut self, deep: usize) {
        if deep == 0 {
            return self.put("o");
        }
        let deep = deep - 1;
        match self.rng.below(9) {
            0 => self.put("o"),
            1 => {
                self.put("(");
                self.object(deep);
                self.put(")");
            }
            2 => {
                self.object(deep);
                let field = self.rng.pick(&[". o", "[ 'o' ]", "[ [[o]] ]"]);
                self.put(field);
            }
            3 | 4 => {
                self.object(deep);
                self.put(": m");
                self.arguments(deep);
            }
            5 => {
                self.object(deep);
                self.put(". f");
                self.arguments(deep);
            }
            6 => {
                self.object(deep);
                self.put(". g");
                self.arguments(deep);
                self.arguments(deep);
            }
            _ => {
                self.put("f");
                self.arguments(deep);
            }
        }
    }

    fn arguments(&mut self, deep: usize) {
        match self.rng.below(5) {
            0 => {
                let string = self.rng.pick(&STRINGS);
                self.tokens.push(string);
            }
            1 | 2 => {
                self.put(CALL);
                self.values(deep);
                self.put(")");
            }
            _ => self.constructor(deep),
        }
    }

    /// a list that can be empty, and can end with an unknown number of values
    fn values(&mut self, deep: usize) {
        let count = self.rng.below(4);
        for i in 0..count {
            if i > 0 {
                self.put(",");
            }
            self.value(deep);
        }
    }

    fn constructor(&mut self, deep: usize) {
        self.put("{");
        // around the number of elements that the helper takes
        if self.rng.below(25) == 0 {
            for _ in 0..47 + self.rng.below(4) {
                self.put("1 ,");
            }
        }
        for _ in 0..self.rng.below(4) {
            match self.rng.below(8) {
                0 => self.put("x ="),
                1 => {
                    let key =
                        self.rng
                            .pick(&["[ 1 ] =", "[ # o . t ] =", "[ 'x' ] =", "[ [[x]] ] ="]);
                    self.put(key);
                }
                _ => {}
            }
            self.value(deep);
            let separator = self.rng.pick(&[",", ",", ";"]);
            self.put(separator);
        }
        if self.tokens.last() != Some(&"{") && self.rng.below(3) > 0 {
            self.tokens.pop();
        }
        self.put("}");
    }

    /// any value, or several of them
    fn value(&mut self, deep: usize) {
        if deep == 0 {
            let part = self.rng.pick(&["1", "nil", "true", "'v'", "o", "c", "{ }"]);
            return self.put(part);
        }
        let deep = deep - 1;
        match self.rng.below(13) {
            0 => self.number(deep),
            1 => self.string(deep),
            2 | 3 => self.object(deep),
            4 => self.constructor(deep),
            5 | 6 => self.put(if self.varargs { "..." } else { "c @( )" }),
            7 => {
                self.number(deep);
                let operator = self.rng.pick(&["==", "~="]);
                self.put(operator);
                self.number(deep);
            }
            8 => {
                self.put("- 1 -");
                self.number(deep);
                let operator = self.rng.pick(&["<", ">=", "<=", ">"]);
                self.put(operator);
                self.put("1 *");
                self.number(deep);
            }
            9 => {
                self.put("not (");
                self.value(deep);
                self.put(")");
            }
            10 => {
                self.value(deep);
                let operator = self.rng.pick(&["and", "or"]);
                self.put(operator);
                self.value(deep);
            }
            11 => {
                self.put("(");
                self.function(deep);
                self.put(")");
                self.arguments(deep);
            }
            _ => self.function(deep),
        }
    }

    fn function(&mut self, deep: usize) {
        let outer = self.varargs;
        self.varargs = self.rng.below(2) == 0;
        self.put(if self.varargs {
            "function @( ... )"
        } else {
            "function @( a , b )"
        });
        self.put("return");
        self.values(deep);
        self.put("end");
        self.varargs = outer;
    }

    fn block(&mut self, deep: usize) {
        for i in 0..1 + self.rng.below(3) {
            self.statement(deep, i == 0);
        }
    }

    fn statement(&mut self, deep: usize, first: bool) {
        // nothing but ; ends a statement before a parenthesis
        let apart = first || self.tokens.last() == Some(&";");
        let choice = self.rng.below(if deep == 0 { 9 } else { 15 });
        let deep = deep.max(1) - 1;
        match choice {
            0 | 1 => {
                self.put("f");
                self.arguments(deep + 1);
            }
            2 => {
                self.put(if apart { "( o . f )" } else { "; ( f )" });
                self.arguments(deep + 1);
            }
            3 => {
                self.put("o : m");
                self.arguments(deep + 1);
            }
            4 => {
                self.put("local a , b =");
                self.value(deep + 1);
                self.put("a , b = b , a note @( a , b )");
            }
            5 | 6 => {
                self.object(deep);
                // no hole: the length of a table with one differs (docs/scripts.md)
                let field = self
                    .rng
                    .pick(&[". k =", "[ 'k' ] =", ". t . x =", ". t [ 3 ] ="]);
                self.put(field);
                self.value(deep + 1);
            }
            7 => {
                self.put(if apart { "( f" } else { "; ( f" });
                self.arguments(deep);
                self.put(") . k =");
                self.value(deep + 1);
            }
            8 => {
                self.put("note @(");
                self.value(deep + 1);
                self.put(", o . k , o . t )");
            }
            9 => {
                self.put("if");
                self.value(deep);
                self.put("then");
                self.block(deep);
                if self.rng.below(2) == 0 {
                    self.put("elseif");
                    self.value(deep);
                    self.put("then");
                    self.block(deep);
                }
                self.put("else");
                self.block(deep);
                self.put("end");
            }
            10 => {
                let head = self.rng.pick(&[
                    "for i = 1 , # o . t do",
                    "for i = c { } , '1' do",
                    "for i , v in ipairs { c @( ) , 2 } do",
                    "for i , v in ipairs { 3 , c 'x' } do",
                ]);
                self.put(head);
                self.block(deep);
                self.put("end");
            }
            11 => {
                self.put("local w = 0 while w < 2 do w = w + 1");
                self.statement(deep, false);
                self.put("if w == 1 and");
                self.string(deep);
                self.put("== 'a' then break end end");
            }
            12 => {
                self.put("repeat local r =");
                self.value(deep);
                self.put("until not ( r and false )");
            }
            13 => {
                self.put("do");
                self.block(deep);
                self.put("end");
            }
            _ => {
                let outer = self.varargs;
                self.varargs = true;
                self.put("local function h @( ... )");
                self.block(deep);
                self.put("return");
                self.values(deep);
                self.put("end");
                self.varargs = outer;
                self.put("note @( h");
                self.arguments(deep);
                self.put(")");
            }
        }
        if self.rng.below(4) == 0 {
            self.put(";");
        }
    }
}

#[test]
#[ignore = "needs docker and VR_VALKEY_TEST=1"]
fn generated_texts_mean_the_same_after_the_rewrite() {
    if !enabled() {
        return;
    }
    const TEXTS: usize = 500;
    let seed: u64 = std::env::var("VR_SCRIPT_FUZZ_SEED").map_or(1, |seed| seed.parse().unwrap());
    let vk = Valkey::start();
    let mut conn = vk.conn();
    let mut seen = Seen::default();
    for n in 0..TEXTS {
        let mut writer = Writer {
            rng: Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ (n as u64 + 1) << 20 | 1),
            tokens: Vec::new(),
            varargs: true,
        };
        writer.block(4);
        let Writer { rng, tokens, .. } = &mut writer;
        let dense = rng.below(3);
        let text = join(tokens, |left| match rng.below(4) {
            0 => GAPS[rng.below(GAPS.len())],
            _ if dense == 0 || left == "-" => "",
            _ => " ",
        });
        seen.compare(&mut conn, &whole(&text));
        if n % 200 == 199 {
            conn.call(&["SCRIPT", "FLUSH"]);
        }
    }
    println!("seed {seed}");
    assert!(seen.accepted > TEXTS * 9 / 10, "{} texts", seen.accepted);
    assert!(seen.raised < TEXTS / 20, "{} texts", seen.raised);
    seen.finish();
}
