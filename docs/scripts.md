# Guarded Lua scripts

Use EVAL, EVALSHA, EVAL_RO, EVALSHA_RO and SCRIPT LOAD, SHOW, EXISTS, FLUSH or HELP. Pass each key a script may access in KEYS. The origin checks the authenticated user's root permissions again at EXEC and before an effect-free EVAL retry.

A standalone read-only invocation uses the client's pin when present. The store loads its guarded wrapper before granting the fence, so the pin can run the read and register its actual key lookups. EXEC refuses keyed script calls where per-key tracking is active. BCAST does not need this registration.

Script source is limited to 64 KiB and transformed source to 256 KiB. The script calls of one entry hold at most 16,384 keys and arguments together, and one SCRIPT EXISTS names at most 16,384 digests: Valkey interns them in Lua before the guard runs, and values made to share one hash cost the square of their number. A larger call answers `ERR script calls exceed 16384 keys and arguments`. An ordered entry uses one allowance of 1,000,000 work units and 8 MiB of accounted temporary allocation, shared by all its scripts. A standalone read uses the same allowance for its one invocation.

A node prepares a body once. A body in the registry puts only its identity into the log: an EVAL, an EVALSHA or a SCRIPT LOAD of it costs less than 512 bytes plus its keys and arguments. The first entry of a body carries its source, its prepared function and the guard, about 110 KB. So give changing values as arguments and do not write them into the source: each new source is such an entry, and the log keeps it. Functions of bodies that no entry registers, such as those of EVAL_RO, stay in a cache of 16 MiB on the node.

These limits, and the check of the rights of the user who runs a script, have tests, but no independent review yet: until then, give scripts only to [users whom you trust](../SECURITY.md#clients).

## What fits into one entry

The allowance is set so that a script made to waste time ends within ten seconds, on the reference host within five. The allocation is counted before it is made and never given back, so it ends most ordinary scripts that are too large. The values are for one script that does nothing else, with the default settings of Valkey 9.2.2 and members of about ten bytes.

| Operation | Largest size |
| --- | --- |
| GET that returns the value | 1.0 MB |
| SET of an argument | 2.7 MB |
| GET, SET, INCR or HSET in a loop | 2,500 to 4,000 commands |
| SMEMBERS, or ZRANGEBYSCORE by its members in range | 16,000 members |
| LRANGE with a loop over the reply | 14,000 elements |
| HGETALL | 6,800 fields |
| SPOP, by the size of the set | 11,700 members |
| SINTER or ZUNIONSTORE of two containers | 3,100 members each |
| SORT with ALPHA | 5,400 members, or 5,000 when one holds a NUL byte; 4,000 when the script returns them |
| GEOSEARCH, by the size of the source | 2,600 members |
| cjson decode, change and encode | 53 KB of objects |
| String keys in one Lua table | 7,800 |
| Turns of an empty loop | 130,000 |
| PHGET, or records of XRANGE and XREAD | 120 fields, or 2,000 records |

A command that goes to one key, field, member or rank costs the same in a small container and in one with millions of members. SPOP, GEOSEARCH, SORT and the set and sorted-set algebra read their whole sources, because their results must not depend on the encoding that a backend uses.

## What a call costs

Valkey keeps no Lua state between calls, so each call builds the guard again. That takes about 0.2 ms of the backend, on every node for a write and on one node for a read. Time of the backend on the reference host:

| Script | Valkey alone | Guarded |
| --- | --- | --- |
| `return 1` | 0.005 ms | 0.23 ms |
| GET and SET | 0.01 ms | 0.27 ms |
| A loop of 1,000 turns with one sum | 0.02 ms | 0.6 ms |
| 1,000 different string keys in a table | 0.4 ms | 3 ms |
| cjson decode, change and encode of 8 KB | 0.3 ms | 3.8 ms |
| 1,000 INCR | 0.5 ms | 5.5 ms |

The preparation of a new body takes about 6 ms for a short body and 54 ms for 40 KB, once on the node that receives it. A stored record of 524,286 empty stream fields takes 2.6 MB in the backend and about 30 MB more while a script reads it. With the default settings a DEL of a container with a million members takes under 1 ms, because the backend frees it in the background; with `lazyfree-lazy-user-del no` it takes up to 84 ms.

## What a unit is

One unit is at most a few microseconds of the backend. A statement costs one unit and one more for each sixteen tokens. A native command costs 32 units, one for each 32 steps that it can take in its containers and one for each 64 bytes that it copies. A lookup in a hash, set or sorted set counts at most 512 steps, the largest compact encoding with the default settings; larger settings make a lookup slower without changing its price. Removing a stored value counts one step for each hundred elements. Converting a string to a number or comparing strings costs one unit for each 256 bytes. A new key outside the sequence of a table costs one unit for each 32 keys that the table has, because all of them can share one hash. Pattern matching pays for each byte that it compares.

The native budget covers strings and counters, expiry, HyperLogLog, and selected bitmap, hash, list, set, sorted-set, geo, stream and path-hash commands. TIME, PING, ECHO, PUBLISH and SPUBLISH are also available. The [command inventory](../crates/cmd/src/script/commands.tsv) records forms reviewed for deterministic replies. The guard accounts for their work in [native_budget.lua](../crates/cmd/src/script/native_budget.lua), [stream_budget.lua](../crates/cmd/src/script/stream_budget.lua) and [path_budget.lua](../crates/cmd/src/script/path_budget.lua).

The guard uses the requested slice or count for bounded range replies. A sorted-set range by score or member is counted first with ZCOUNT or ZLEXCOUNT. Multi-field lookups count repeated fields separately. A single HGETALL supplies the field order for HVALS. BITFIELD charges for its instructions and highest written bit. BITOP charges by the longest source and source count. A removal or replacement admitted by the guard pays for the stored destination's type and size.

XRANGE, XREVRANGE and nonblocking XREAD read one stored record at a time. Inside Lua these commands use RESP2 reply shapes in both client protocols. The guard charges 1,000 work units for each initial seek and 500 for each page before paying for field and value elements and their bytes. Repeated streams pay per occurrence. The native conversion can still materialize one stored record before its full charge is known. Include the native reply, Lua values and retained page output in the backend memory budget, even when most fields are empty. XADD requests are limited to 1,048,576 elements and 16 MiB. Records loaded by RESTORE can exceed that envelope. Wide primary records and deleted records can add seek work even when the read returns nothing. A stream that RESTORE loads can keep all its records in one node. A seek in such a node takes about 19 ms for each million records, so 2.5 million records take 48 ms for each XRANGE, XREAD or XDEL and a script can run for more than the ten seconds above. Rebuild such a stream with XADD before scripts read it.

XADD with `*` first tries the entry's milliseconds with a native automatic sequence. If the native ID-order check rejects it, the guard measures the first live record before asking for stream metadata, then settles the last record before retrying. The failed first attempt has no data effects and increments the backend's ordinary ERR statistics. Explicit IDs and explicit millisecond auto sequences pass through to Valkey. MAXLEN pays for the known removal count before the write. MINID pays for the seek first and settles the number removed after the write. If settlement spends the remaining allowance, the trim stays applied and the entry's later script work stops. XDEL and XDELEX with default or explicit KEEPREF pay for each ID. XDELEX with DELREF or ACKED requires consumer-group accounting.

SPOP inside Lua uses the entry seed and a ranked scan under the script budget. It has no origin hint because earlier script operations can change which set is popped. A scalar pop compares ranks in one pass. A counted pop uses rank order for both selection and reply. Byte order breaks equal ranks. Entries recorded by the ordinary SPOP helper keep its own selection rule.

Set algebra, sorted-set algebra and SMOVE charge a declared source's elements and bytes before reading another source. Each repeated input pays again. The native command then reserves work for comparisons and temporary result storage. A STORE form also pays for removing its previous destination value. ZRANGESTORE measures only the selected range. SORT and SORT_RO charge all candidates and use the requested LIMIT for the reply. ALPHA compares members up to their first NUL byte, as Valkey does in the C locale that the backend must use. Members that differ only behind it have no order in Valkey: it follows the hash seed of the process. A script gets them in the order of all their bytes. When a member of the source holds a NUL byte, the guard orders the whole reply, so the script pays for all of it, also with LIMIT. SORT STORE requires its destination in KEYS. Geo search reserves work for the source and its candidate array, including polygon vertices. COUNT bounds the reply; COUNT with ANY also bounds the number of retained candidates.

Path-hash field reads settle each occurrence before fetching the next, including repeated fields. Named writes reserve the cost of every field before sending the native command. PHGETALL accounts for one stored path and sorts its returned fields by byte order. PHPATHDEL with WITHSUBPATHS reserves the fixed batch of copied path names and settles its returned removal count after deleting. The native batch can include one stored path longer than the batch byte target. The default compact hash limits `hash-max-listpack-entries 512` and `hash-max-listpack-value 64` guide the fixed per-field work charge. A path created under larger settings can retain that layout after a configuration change. RDB and RESTORE rebuild path payloads using the limits at load time.

The guard counts work and memory before passing data to Lua facilities. Pattern matching, iteration and substitution charge byte comparisons, backtracking, capture allocations and replacements against the shared allowance. The `struct` library supports bounded packing, unpacking and size calculation. For unpacking with `c0`, the guard validates the preceding length against the remaining string before converting it. JSON and MessagePack use bounded depth and shape checks. The guard refuses `redis.set_repl`, `redis.acl_check_cmd` and the Lua debugger. A refused operation surfaces as a script error at its command position.

| Restricted form | Script error | Available operation |
| --- | --- | --- |
| `redis.log`, `redis.set_repl`, `redis.acl_check_cmd`, `redis.breakpoint`, `redis.debug` | `attempt to call a nil value` | Return the text to the client. Effects always go to every node. |
| `setmetatable`, `rawset`, `rawget`, `coroutine`, `os`, `loadstring`, `string.dump`, `collectgarbage` | They are nil, so a call or an index of them is the Lua error for nil | Use TIME for a clock. |
| An assignment to several targets with an index among them, such as `t[i], t[j] = a, b` | `unsupported Lua construct in a ValkeyRaft script`, before the script is ordered | Assign to locals first, then one element for each statement. |
| More than 94 levels of nested parentheses, calls, indexes or blocks, or 94 operators in one `..` or `^` chain. A function counts as two levels, and so does a call or an index inside an operand, as in `f(1 + f(1))` | `unsupported Lua construct in a ValkeyRaft script`, before the script is ordered. Valkey allows 198. | Use a local in between, or `table.concat`. |
| More than 16,000 tokens in a source, or a function with `dump` in the middle of its name, such as `function a.dump.b()` | `unsupported Lua construct in a ValkeyRaft script`, before the script is ordered | Split the script, or use another name. |
| A function near the limits of Lua: 200 local variables, 60 variables of the functions around it | `has more than 200 local variables`, `has more than 60 upvalues`, before the script is ordered | The guard adds some names of its own. Keep the values in a table. |
| A chain of more than about 190 indexes or method calls, or table constructors nested deeper than 48 | `chunk has too many syntax levels`, before the script is ordered. Valkey allows 198 nested tables. | Use a local in between. |
| An expression that needs almost all of the 250 registers of a function, such as a call with 245 arguments whose last one is `t.x`, or a chain of 60 `..` in a function with 130 local variables | `function or expression too complex`, before the script is ordered | The guard's calls take registers too. Keep the values in a table. |
| `t[k] = v` with a table or function as `k` | `ERR unsupported table key in a ValkeyRaft script` | Use a string or a number as the key. |
| `pairs`, `next`, `table.foreach`, `table.foreachi`, `cjson.encode` or `cmsgpack.pack` of a table that has a table or function as a key | `ERR iteration over a table with a table key is not allowed in a ValkeyRaft script` | The place of such a key is an address, which differs on each node. |
| `tostring` of a table or function, `error` with a function | `ERR tostring of a table is not allowed in a ValkeyRaft script`, `ERR a ValkeyRaft script cannot raise a function` | Their text is an address, which differs on each node. |
| `arg` | It reads as nil without an error | Use ARGV and `...`. |
| A setting of `cjson` with an argument, such as `cjson.encode_max_depth(5)` | `ERR cjson configuration is not allowed in a ValkeyRaft script` | In Valkey it stays for all later scripts of that server. Make an instance with `cjson.new()` and set it there. |
| `cjson.encode` of a table nested deeper than 32 | `Cannot serialise, excessive nesting` | Use flatter data. |
| `cjson.decode` or a `cmsgpack` reader with data nested deeper than 32, or with damaged data | `ERR data shape has no ValkeyRaft codec budget` | Use flatter data. |
| A command that is unknown, or not in the inventory, such as SCAN, KEYS or INFO | `ERR '<command>' is not allowed in a ValkeyRaft script` | Run it outside the script. |
| SELECT of another database | `ERR a ValkeyRaft script may only SELECT the database it runs in` | Run a script in each database. |
| MOVE, SWAPDB, FLUSHDB, FLUSHALL, or COPY with DB | `ERR '<command>' with these arguments is not allowed in a ValkeyRaft script` | Run it outside the script. |
| A range by member over members with different scores: ZRANGEBYLEX, ZREVRANGEBYLEX, ZLEXCOUNT, ZREMRANGEBYLEX, and ZRANGE or ZRANGESTORE with BYLEX | `ERR lexicographic range requires equal scores in a ValkeyRaft script` | Give all members one score. Valkey answers with data, but it defines the answer for equal scores only: ZLEXCOUNT and a reverse read of the same range do not agree. |
| RESTORE or COPY of a collection | `ERR command form has no ValkeyRaft script budget` | Use RESTORE or COPY outside the script. |
| XINFO GROUPS or XPENDING | `ERR command form has no ValkeyRaft script budget`, or the positional refusal for extended XPENDING | Inspect consumer metadata outside the script. |
| XDELEX DELREF or ACKED | `ERR consumer-group XDELEX forms are not allowed in a ValkeyRaft script` | Use XDELEX KEEPREF or XDEL for entry-only deletion. |
| XREAD BLOCK or SORT BY and GET | `ERR '<command>' with these arguments is not allowed in a ValkeyRaft script` | Use nonblocking XREAD or look up declared sort keys explicitly. |
| PHPATHCOUNT with a nonempty prefix | `ERR command form has no ValkeyRaft script budget` | Use the prefixed count outside the script. |
| PHPATHSCAN, PHPREFIXES, PHSCAN or backend-local OBJECT and MEMORY | `ERR '<command>' is not allowed in a ValkeyRaft script` | Use a client read, or PHGETALL for one exact path in a script. |
| `redis.setresp(3)` | `ERR ValkeyRaft scripts use RESP2 replies only` | Use RESP2 values inside Lua and select the client's protocol separately. |
| Lua patterns beyond 1,024 bytes, 32 captures, 128 nested matching frames or the shared budget | `ERR string pattern exceeds the size limit in a ValkeyRaft script`, `too many captures` or `ERR ValkeyRaft script budget exceeded` | Use a shorter pattern, fewer captures or scan the input in bounded pieces. |
| `string.format` with a format of more than 1,024 bytes, or with an option that Valkey refuses as well | `ERR invalid string format in a ValkeyRaft script`, `ERR unsupported string format in a ValkeyRaft script` | Format the parts and join them. |
| Unsupported integer width in `struct` | `ERR invalid struct integer width in a ValkeyRaft script` | Use an integer field width from one through eight bytes. |
| `struct.pack` of NaN, of an infinity, of a number below -2^63 or from 2^64 on into an integer field, or of a number that is too large for `f` | `ERR numeric struct field outside its supported range in a ValkeyRaft script` | Test the number first. |
| A format of `struct` that is no string, is longer than 1,024 bytes, or has a NUL byte, an unknown letter, a width or an alignment that is too large | `ERR invalid struct format`, `ERR invalid struct format option`, `ERR invalid struct field width` or `ERR invalid struct alignment`, each with `in a ValkeyRaft script` | Valkey refuses most of these as well. `struct.size` skips some unknown letters there. |
| `struct.size` of a format with `s` or `c0`, `struct.unpack` from an offset below 1 | `ERR dynamic struct field without a proven bound in a ValkeyRaft script`, `ERR invalid struct offset in a ValkeyRaft script` | Valkey refuses them with another text. |

A nested error authored by a script retains its error text. The guard marks infrastructure-class nested results so Valkey leaves its infrastructure counters unchanged. An uncaught ordinary Lua error pays for its reply and any error, source and line fields Valkey copies. If this final charge exhausts the allowance, the entry keeps any effects already applied and its later script invocations stop. A backend failure observed while running a command in the script still takes precedence over the script's reply.

The backend must use the fixed Valkey execution profile in [section 2](decisions.md). A stopped node's recovery log identifies the failed slot. A backend can need more memory when a command materializes one large stored container. Recovery replays the verified log against the same profile.

## Differences from Valkey that stay

The line `#!lua flags=...` works as in Valkey: `no-writes` makes a script a read, and an empty or unknown flag is an error.

- A key that is not in KEYS is refused with `ERR a ValkeyRaft script may only access keys declared in KEYS`.
- A command with too few arguments, or a wrong option in a form that the guard has to measure, can answer with the guard's text instead of Valkey's. The command has no effect in both cases.
- A runtime error names the line of the client's source. When an expression goes over several lines, an error of an index, a method, `..` or `#` in it can name the line where the expression starts, where Valkey names the line of the part that failed. The error does not name the variable: `attempt to index a nil value`, where Valkey says `attempt to index local 'a' (a nil value)`. The text `script: on @user_script:1.` that Valkey adds at the end always names line 1.
- A function that is called as a method, as in `o:f()`, and raises `error('x', 2)` adds no line, because the guard stands between it and its caller.
- An error raised by a call in a `return` statement, such as `return error('x')` or `return cjson.encode(1/0)`, has no line, because the call replaces the frame of its caller. An error about a pattern or a replacement, such as `malformed pattern`, `invalid capture index` or `invalid replacement value`, the `invalid order function` of `table.sort` and every refusal with the name ValkeyRaft have no line anywhere. A method call such as `('x'):rep(nil)` has none either, and its message counts the string as argument 1, where Valkey counts from the one behind it. A wrong argument that Valkey's own library finds inside the guard, as in `string.format('%d', 'x')`, names line 1, and so does a text that `cjson.decode` cannot read. So do the settings of a `cjson.new()` or of `cjson`, whose messages call the function `f`. An error of `table.sort` about two values that cannot be compared has a line of the guard, where Valkey gives no position. A level of 3 or more in `error` that points past the script's functions gives line 1 too, where Valkey gives no position.
- An expression takes the value of a variable when it reaches it. Valkey can read a local variable only after a function that stands behind it in the same expression has run. So where `f` assigns to the local `i` or `t`, `i + f()`, `i < f()`, `t[f()]`, `t[i] = f()` and `t.x = f()` use the value before the call here and the one after it in Valkey. Assign the result of `f` to a local first.
- `o:name(f())` with a method that does not exist raises its error before `f` runs. Valkey runs `f` first, so a command in it has its effect there.
- A library function treats a missing argument as nil: `pairs()` says `got nil` where Valkey says `got no value`, and `tostring()` returns `nil` where Valkey raises an error.
- Where a call has more than one wrong argument, the error can name another one than in Valkey. `string.gfind` calls itself `gmatch`, and a function that `pcall` calls directly, as in `pcall(string.rep)`, has its name in the text where Valkey says `?`. `pcall(error, 'x', 2)` adds no line.
- `pcall` inside `pcall` goes one level less deep than the 200 of Valkey.
- A table with holes can have another length: `#{1, nil, 3}` is 1 here and 3 in Valkey, where it depends on how the table was built. The guard doubles an index from 1 until it finds nil and then bisects. `table.getn`, `table.insert`, `table.remove`, `table.concat`, `table.sort` and `unpack` use the same length. Give the end yourself, as in `unpack(t, 1, n)`, or store `false` in place of nil.
- An assignment to a library or to a name of one succeeds inside the invocation: `string.trim = f`, `redis.call = f`, `redis = nil`, `ARGV = {}`. Valkey answers `Attempt to modify a readonly table`. No other invocation sees it.
- `print`, `require`, `package`, `debug` and other standard names that Valkey does not define read as nil. Valkey answers `Script attempted to access nonexistent global variable`.
- `unpack` and `string.byte` give at most 4,096 values in one call. More end the script with the budget error.
- Pairs, next, cjson and cmsgpack follow one order: the sequence, then booleans, numbers and strings, each ascending. Valkey's order follows the addresses and the history of the table.
- SMEMBERS, SINTER, SUNION, SDIFF, HKEYS, HVALS, HGETALL and PHGETALL answer in the order of the bytes of the members or fields. Valkey's order follows the encoding and the hash seed of the process.
- XADD and XTRIM trim exactly: `~` counts as `=`, and its LIMIT is dropped, as outside scripts.
- The numbers of a command have Valkey's text, also NaN and infinities. PING and ECHO answer from the backend.
- SLOWLOG GET and COMMANDLOG GET show the applier's commands in place of the client's EVAL. A script that passes a threshold of the log appears as `EVALSHA` with the SHA1 of the prepared script, the client's keys and arguments, and behind them the database, the seed, the time, the slot, a flag and the id of the body. The load of a prepared script appears as `SCRIPT LOAD` with the first 128 bytes, which are the start of the public guard text. In the rows about the stored records, the aliases and the budget, everything behind the first `__vr:` key is `(redacted)`. The MONITOR feed shows the client's own command on its node. The other nodes show `EVALSHA` with the SHA1 of the prepared script, the keys and the arguments, and nothing behind them.
- An EXEC is limited by the size of its entry. Many calls of registered scripts fit; each new body in it adds its source and its prepared function, and the guard comes once.
