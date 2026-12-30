//! SPOP (docs/decisions.md section 4): every node removes the same members, although the order of a
//! set differs between backends. the origin asks its own backend for a few random members, the
//! candidates, before it proposes; they are only a hint.

use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};

use bytes::Bytes;
use sha1_smol::Sha1;
use valkeyraft_proto::APPLY_RECEIPTS_KEY;

use crate::normalize::{b, num};
use crate::{CmdError, SYNTAX, eq, parse_i64};

/// how the helper begins: its first line, whole, also where a command log of the backend cuts the
/// script. the comment has no other use, so a client's script that begins with it does so on purpose,
/// and then only its own arguments are hidden
pub(crate) const MARK: &str = "--vrspop2\n";

/// `LUA` up to its last statement
macro_rules! helper_text {
    () => {
        "\
--vrspop2
local k,s,c=KEYS[1],ARGV[1],ARGV[2]
local n=redis.pcall('SCARD',k)
if type(n)=='table' then return n end
local w,g,o,v=math.min(tonumber(c) or 1,n),0,{},{}
if w==n then
o=redis.call('SMEMBERS',k)
table.sort(o)
redis.call('DEL',k)
else
local function t(m)
if g<w and redis.call('SREM',k,m)==1 then
g=g+1
o[g]=m
end
end
for i=3,#ARGV do t(ARGV[i]) v[ARGV[i]]=1 end
local d=w-g
if d>0 then
local b,r,l,p={},math.max(2*d,1000),'g','0'
local function u()
local a,z=b
table.sort(a)
b={}
for _,x in ipairs(a) do
if x~=z then b[#b+1]=x end
z=x
if #b==d then l=x break end
end
end
repeat
local q=redis.call('SSCAN',k,p,'COUNT',1000)
p=q[1]
for _,m in ipairs(q[2]) do
local h=redis.sha1hex(s..m)
if v[h] then h=('0'):rep(40) end
if h<l then
b[#b+1]=h..m
if #b==r then u() end
end
end
until p=='0'
u()
for _,x in ipairs(b) do t(string.sub(x,41)) end
end
end
"
    };
}

/// KEYS[1], ARGV: seed, count or an empty string, candidates. every entry of a SPOP holds this text,
/// in the WAL twice, so it is as short as it can be read, and it never changes: a WAL is replayed by
/// the text it holds, and other code knows the helper by its bytes. the same with whole names is
/// tests/spop/reference.lua, and spop_runs_as_the_readable_text_says compares the two.
///
/// k key, s seed, c count or empty; n size of the set, w members wanted, g members got, o reply, v the
/// candidates; t takes one member, d members still missing; b best of the pass so far, r its room, l the limit
/// that a hash must be below, u cuts b, a the list before the cut, z the entry before x; p cursor,
/// q page, h hash, m member
///
/// 1. n: the error of another type is the reply. w: 1 without a count, n at most.
/// 2. a count that covers the set takes it as a whole, in the order of the bytes.
/// 3. else t takes the candidates one by one. SREM is the test that each is still a member, so a
///    stale, repeated or empty list changes the cost only.
/// 4. what they leave open comes from one pass over the set: the members with the smallest
///    sha1(s .. m), equal hashes by the bytes, which `<` compares because the profile pins
///    locale-collate. b holds hash .. member, and never more than r = twice the missing, or 1000.
///    a candidate can be such a hash, the name of a member that is too long for the entry (`name`).
///    the member gets a hash below all others, so the pass takes it before any that has no name here.
/// 5. a full b is sorted, freed of the repeats of SSCAN and cut to the d best. from then on only a
///    hash below the last of them gets in. after the last page it is cut once more and taken.
/// 6. the reply is the last statement alone: a list, or one member or nil without a count.
pub const LUA: &str = concat!(helper_text!(), "return c~='' and o or o[1] or false\n");
/// what the applier runs where no receiver waits: the same without the reply
pub(crate) const LUA_NO_REPLY: &str = concat!(helper_text!(), "return 0\n");

/// builds before the introduction of candidates used this helper. the applier recognises
/// its text when it replays an older wal
pub const LUA_1: &str = concat!(
    include_str!("spop_legacy.lua"),
    include_str!("spop_legacy_reply.lua")
);
pub(crate) const LUA_1_NO_REPLY: &str = concat!(include_str!("spop_legacy.lua"), "return 0\n");

/// candidates beyond the count: other clients may pop some of them before the entry's turn
const SPARES: usize = 3;
/// above this count the command takes the rest from the whole set, so it gets no candidates
const MAX_COUNT: usize = 10_000;
/// the counts of one entry together, whatever its transaction holds
const MAX_NEEDED: usize = 20_000;
/// what the candidates of one entry take at most, with their lengths
const MAX_BYTES: usize = 1024 * 1024;
/// spares are left out where they would take a list over this
const SPARE_BYTES: usize = 64 * 1024;
/// the encoded length of one argument, and of the argument count, takes 5 bytes at most
const LENGTH: usize = 5;
/// a list takes this beside its members: the argument count, and a seed that is longer than the one of
/// the entry
const FRAME: usize = LENGTH + 10;
/// the digits of a hash
const NAME: usize = 40;
/// where the seed, the count and the candidates stand in the helper's command
const SEED_AT: usize = 4;
const CANDIDATES_AT: usize = 6;

/// SPOP key [count] -> EVAL LUA 1 key <seed> <count or empty>
pub(crate) fn helper(argv: &[Bytes], seed: u64) -> Result<Vec<Bytes>, CmdError> {
    let count = match argv {
        [_, _] => Bytes::new(),
        [_, _, count] => num(parse_i64(count)
            .filter(|n| *n >= 0)
            .ok_or_else(|| CmdError("ERR value is out of range, must be positive".into()))?),
        _ => return Err(CmdError(SYNTAX.into())),
    };
    Ok(vec![
        b("EVAL"),
        b(LUA),
        b("1"),
        argv[1].clone(),
        seed_of(seed),
        count,
    ])
}

fn seed_of(random: u64) -> Bytes {
    num((random % 2_147_483_646 + 1) as i64)
}

/// the hash that the pass of the helper gives to a member
fn name(seed: &[u8], member: &[u8]) -> Bytes {
    let mut hash = Sha1::new();
    hash.update(seed);
    hash.update(member);
    hash.digest().to_string().into()
}

/// the arguments of a helper that show members to someone who may not read the key. a script of a client
/// that begins like the helper and has another number of keys is not one: its keys can stand there.
/// without a receiver the applier wraps the helper (valkeyraft-backend, applier/record.lua): the key of
/// its receipts is the last key then, and says so also where a log cut the script. which helper it wraps
/// may be cut off, so all behind that key is hidden
pub(crate) fn candidates_of(argv: &mut [Bytes]) -> Option<&mut [Bytes]> {
    if !eq(argv.first()?, "eval") {
        return None;
    }
    let keys = usize::try_from(parse_i64(argv.get(2)?)?).ok()?;
    let last_key = keys.checked_add(2)?;
    let at = if keys == 1 && argv[1].starts_with(MARK.as_bytes()) {
        CANDIDATES_AT
    } else if argv.get(last_key)? == APPLY_RECEIPTS_KEY {
        last_key + 1
    } else {
        return None;
    };
    argv.get_mut(at..)
}

/// the SPOPs of a proposal that pop one set. they ask for their members together: distinct ones, so that
/// no two of them count on the same member
#[derive(Debug)]
pub struct Ask {
    pub key: Bytes,
    /// the members that the counts need
    pub needed: usize,
    /// and those beyond them
    pub spares: usize,
    /// the place of each among the commands of the proposal, and its count
    pops: Vec<(usize, usize)>,
}

/// what to ask the origin's backend before `commands` are proposed
pub fn asks<'a, C>(commands: impl IntoIterator<Item = &'a C>) -> Vec<Ask>
where
    C: AsRef<[Bytes]> + ?Sized + 'a,
{
    let mut left = MAX_NEEDED;
    let mut of_key = HashMap::new();
    let mut asks: Vec<Ask> = Vec::new();
    for (command, argv) in commands.into_iter().enumerate() {
        let Some((key, count)) = popped(argv.as_ref()) else {
            continue;
        };
        let Some(rest) = left.checked_sub(count) else {
            continue;
        };
        left = rest;
        let at = *of_key.entry(key).or_insert(asks.len());
        if at == asks.len() {
            asks.push(Ask {
                key: key.clone(),
                needed: 0,
                spares: 0,
                pops: Vec::new(),
            });
        }
        let ask = &mut asks[at];
        ask.needed += count;
        ask.spares += spares_of(count);
        ask.pops.push((command, count));
    }
    asks
}

/// the key and the count of a SPOP that candidates can serve
fn popped(argv: &[Bytes]) -> Option<(&Bytes, usize)> {
    let (command, key, count) = match argv {
        [command, key] => (command, key, 1),
        [command, key, count] => (command, key, usize::try_from(parse_i64(count)?).ok()?),
        _ => return None,
    };
    (eq(command, "spop") && (1..=MAX_COUNT).contains(&count)).then_some((key, count))
}

/// the spares of a larger count grow with it, as the share of it that others take does
fn spares_of(count: usize) -> usize {
    SPARES + count / 8
}

/// in which order the lists get their spares, whose numbers are given: one for each list, then a second
/// one, so that they share a room that is too short for all
fn rounds(spares: impl Iterator<Item = usize>) -> Vec<usize> {
    let of_list = |(list, spares)| (0..spares).map(move |round| (round, list));
    let mut order: Vec<_> = spares.enumerate().flat_map(of_list).collect();
    order.sort_unstable();
    order.into_iter().map(|(_, list)| list).collect()
}

/// the candidates of the SPOPs of one entry, before it is known how many bytes the entry has for them
#[derive(Clone, Debug, Default)]
pub struct Candidates {
    lists: Vec<List>,
    /// the bytes of the members that the counts need
    needed: usize,
}

/// the candidates of one SPOP
#[derive(Clone, Debug)]
pub struct List {
    /// its place among the commands of the proposal
    pub command: usize,
    /// for its helper, whose pass gives the names
    seed: Bytes,
    /// the members that the count needs, or the names of all of them
    members: Vec<Bytes>,
    named: bool,
    spares: Vec<Bytes>,
}

impl Candidates {
    /// deals the members that the backend answered to `ask`, `answered` in number: distinct, in random
    /// order, first those that the counts need, or none where they are too many bytes. each SPOP gets
    /// members of its own, all that its count needs, and the spares go round
    pub fn add(&mut self, ask: &Ask, answered: usize, members: Vec<Bytes>) {
        let random = RandomState::new();
        // fewer than were asked for are the whole set
        let whole = answered < ask.needed + ask.spares;
        let mut members = members.into_iter();
        let (mut lists, mut spares) = (Vec::new(), Vec::new());
        let mut popped = 0;
        for &(command, count) in &ask.pops {
            popped += count;
            let needed: Vec<_> = members.by_ref().take(count).collect();
            // the helper takes a set that the count covers without a look at the list
            if needed.len() < count || (whole && popped == answered) {
                break;
            }
            let mut list = List {
                command,
                seed: seed_of(random.hash_one(command)),
                members: needed,
                named: false,
                spares: Vec::new(),
            };
            self.needed += list.fit(MAX_BYTES - self.needed);
            if !list.members.is_empty() {
                // the pass that looks for names finds other members too
                spares.push(if list.named { 0 } else { spares_of(count) });
                lists.push(list);
            }
        }
        for (list, spare) in rounds(spares.into_iter()).into_iter().zip(members) {
            lists[list].spares.push(spare);
        }
        self.lists.append(&mut lists);
    }

    /// the lists for `room` bytes more of the encoded entry, and the bytes that they take at most: first
    /// the members that the counts need, in the order of the lists, then the spares
    pub fn fit(mut self, room: usize) -> (Vec<List>, usize) {
        let room = room.min(MAX_BYTES);
        let mut left = room;
        let mut taken = Vec::with_capacity(self.lists.len());
        let mut spares = Vec::with_capacity(self.lists.len());
        for list in &mut self.lists {
            let bytes = list.fit(left);
            left -= bytes;
            taken.push(bytes);
            spares.push(std::mem::take(&mut list.spares).into_iter());
        }
        for list in rounds(spares.iter().map(ExactSizeIterator::len)) {
            let Some(spare) = spares[list].next() else {
                continue;
            };
            let bytes = LENGTH + spare.len();
            if bytes > left || taken[list] + bytes > SPARE_BYTES {
                // the ones behind it would come in by their size
                spares[list] = Vec::new().into_iter();
                continue;
            }
            left -= bytes;
            taken[list] += bytes;
            self.lists[list].members.push(spare);
        }
        self.lists.retain(|list| !list.members.is_empty());
        (self.lists, room - left)
    }
}

impl List {
    /// cuts the list to `room` bytes, and returns what it takes: the members that the count needs, or
    /// their names where the members do not fit, or nothing
    fn fit(&mut self, room: usize) -> usize {
        let bytes = |members: &[Bytes]| -> usize {
            FRAME + members.iter().map(|m| LENGTH + m.len()).sum::<usize>()
        };
        if bytes(&self.members) > room {
            self.spares.clear();
            if FRAME + self.members.len() * (LENGTH + NAME) > room {
                self.members.clear();
                return 0;
            }
            for member in &mut self.members {
                *member = name(&self.seed, member);
            }
            self.named = true;
        }
        bytes(&self.members)
    }

    /// gives the list to its helper
    pub fn join(self, helper: &mut Vec<Bytes>) {
        helper[SEED_AT] = self.seed;
        helper.extend(self.members);
    }
}

#[cfg(test)]
mod tests;
