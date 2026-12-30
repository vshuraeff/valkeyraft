//! valkey's timeout in seconds as the pinned image (amd64) computes it: strtold into an x87
//! extended double (64-bit significand, round to nearest even), times 1000 in that precision,
//! then ceill. the arithmetic is exact, so -0.001, which that long double holds as slightly less
//! than 0.001 in magnitude, gives a ceiling of 0 there and here, where exact decimal arithmetic
//! would give -1

use std::sync::LazyLock;

/// valkey's MAX_LONG_DOUBLE_CHARS
const MAX_CHARS: usize = 5 * 1024;
/// the decimal exponent of the largest finite long double, 1.19e4932
const MAX_EXP10: i64 = 4932;
/// the decimal exponent of 2^-16446, 1.82e-4951: a value up to it rounds to zero
const MIN_EXP10: i64 = -4951;
/// binary exponents of the same limits
const MAX_EXP2: i64 = 16383;
const ZERO_EXP2: i64 = -16446;
/// the significant digits that decide a rounding from 10^-40 to 10^20: a midpoint between two long
/// doubles there is a multiple of 2^-197, so it ends within 197 decimals, after 20 integer digits
const DIGITS: usize = 220;

/// the digits of 2^16384 - 2^16319, the smallest value that overflows: the largest long double plus
/// half its ulp
static OVERFLOW: LazyLock<Vec<u8>> = LazyLock::new(|| {
    let mut v = Big::from_decimal(b"36893488147419103231"); // 2^65 - 1
    v.shl(16319);
    v.digits()
});
/// the digits of 2^-16446, which are those of 5^16446: half the smallest denormal, the largest value
/// that rounds to zero
static UNDERFLOW: LazyLock<Vec<u8>> = LazyLock::new(|| {
    let mut v = Big::from_decimal(b"1");
    for _ in 0..16446 / 6 {
        v.mul_small(5u32.pow(6));
    }
    v.digits()
});

/// the ceiling of 1000 times the long double valkey parses from arg: Err when valkey's string2ld
/// refuses the text (malformed, nan, overflow, underflow to zero); None when 1000 times the
/// value exceeds LLONG_MAX; i64::MIN stands for any ceiling below the i64 range
pub(super) fn ceil_ms(arg: &[u8]) -> Result<Option<i64>, ()> {
    if arg.is_empty() || arg.len() >= MAX_CHARS {
        return Err(());
    }
    let (negative, body) = match arg[0] {
        b'-' => (true, &arg[1..]),
        b'+' => (false, &arg[1..]),
        _ => (false, arg),
    };
    let magnitude = if body.eq_ignore_ascii_case(b"inf") || body.eq_ignore_ascii_case(b"infinity") {
        Magnitude::Huge
    } else if let [b'0', b'x' | b'X', hex @ ..] = body {
        hexadecimal(hex)?
    } else {
        decimal(body)?
    };
    let (m, e) = match magnitude {
        Magnitude::Zero => return Ok(Some(0)),
        // 1000 times the value is below 1: the ceiling is 1, or -0 for a negative value
        Magnitude::Tiny => return Ok(Some(i64::from(!negative))),
        Magnitude::Huge => return Ok(if negative { Some(i64::MIN) } else { None }),
        Magnitude::Finite(m, e) => (m, e),
    };
    // ftval *= 1000.0, rounded to the significand
    let (m, shift) = round(m * 1000, false);
    let e = e + shift;
    let (int, fraction) = if e >= 0 {
        // m is at least 2^63, so the value is above LLONG_MAX
        return Ok(if negative { Some(i64::MIN) } else { None });
    } else if e <= -128 {
        (0, true)
    } else {
        let low = 1u128
            .checked_shl(e.unsigned_abs() as u32)
            .map_or(u128::MAX, |b| b - 1);
        (m >> e.unsigned_abs(), m & low != 0)
    };
    if negative {
        // ceill(-x) = -floor(x)
        return Ok(Some(-(int as i64)));
    }
    // the value is below 2^63 here; above LLONG_MAX only between 2^63 - 1 and 2^63
    if int == i64::MAX as u128 && fraction {
        return Ok(None);
    }
    Ok(Some(int as i64 + i64::from(fraction)))
}

enum Magnitude {
    Zero,
    /// below 2^-140: 1000 times it stays below 1
    Tiny,
    /// at least 2^64: 1000 times it exceeds LLONG_MAX
    Huge,
    /// significand (top bit set) and binary exponent of the rounded long double
    Finite(u128, i64),
}

/// digits [. digits] [e [sign] digits], at least one digit
fn decimal(text: &[u8]) -> Result<Magnitude, ()> {
    let (mantissa, exp) = match text.iter().position(|c| matches!(c, b'e' | b'E')) {
        Some(at) => (&text[..at], exponent(&text[at + 1..])?),
        None => (text, 0),
    };
    let (int, fraction) = split_point(mantissa);
    if int.len() + fraction.len() == 0 || !int.iter().chain(fraction).all(u8::is_ascii_digit) {
        return Err(());
    }
    let digits: Vec<u8> = int.iter().chain(fraction).copied().collect();
    let first = digits.iter().position(|&c| c != b'0');
    let last = digits.iter().rposition(|&c| c != b'0');
    let (Some(first), Some(last)) = (first, last) else {
        return Ok(Magnitude::Zero);
    };
    let digits = &digits[first..=last];
    // value = digits * 10^q; lead: the decimal exponent of its first digit
    let q = exp - fraction.len() as i64 + (int.len() + fraction.len() - 1 - last) as i64;
    let lead = q + digits.len() as i64 - 1;
    if lead > MAX_EXP10 {
        return Err(());
    }
    // digits without zeros at either end compare as fractions of the same exponent do
    if lead == MAX_EXP10 {
        return if digits < &OVERFLOW[..] {
            Ok(Magnitude::Huge)
        } else {
            Err(())
        };
    }
    if lead >= 20 {
        return Ok(Magnitude::Huge);
    }
    if lead < MIN_EXP10 {
        return Err(());
    }
    if lead == MIN_EXP10 {
        return if digits > &UNDERFLOW[..] {
            Ok(Magnitude::Tiny)
        } else {
            Err(())
        };
    }
    if lead < -40 {
        return Ok(Magnitude::Tiny);
    }
    // the last digit is not zero, so what is left out is worth more than nothing
    let (digits, rest) = digits.split_at(digits.len().min(DIGITS));
    let q = q + rest.len() as i64;
    let mut sticky = !rest.is_empty();
    let mut v = Big::from_decimal(digits);
    if q >= 0 {
        for _ in 0..q {
            v.mul_small(10);
        }
        return Ok(v.finite(0, sticky));
    }
    // enough bits for 66 bits of quotient: 10^r has at most r * log2(10) + 1 bits
    let r = q.unsigned_abs();
    let s = (68 + r * 3322 / 1000 + 1).saturating_sub(v.bits() as u64) as usize;
    v.shl(s);
    let mut left = r;
    while left > 0 {
        let k = left.min(9);
        sticky |= v.div_small(10u32.pow(k as u32)) != 0;
        left -= k;
    }
    Ok(v.finite(-(s as i64), sticky))
}

/// hexdigits [. hexdigits] [p [sign] digits] after 0x, at least one hex digit
fn hexadecimal(text: &[u8]) -> Result<Magnitude, ()> {
    let (mantissa, exp) = match text.iter().position(|c| matches!(c, b'p' | b'P')) {
        Some(at) => (&text[..at], exponent(&text[at + 1..])?),
        None => (text, 0),
    };
    let (int, fraction) = split_point(mantissa);
    if int.len() + fraction.len() == 0 || !int.iter().chain(fraction).all(u8::is_ascii_hexdigit) {
        return Err(());
    }
    // the first 32 digits from the first nonzero one; what follows them counts only as a remainder
    let mut digits = int
        .iter()
        .chain(fraction)
        .map(|&c| (c as char).to_digit(16).unwrap_or(0))
        .skip_while(|&d| d == 0);
    let x = digits
        .by_ref()
        .take(32)
        .fold(0, |x: u128, d| x << 4 | u128::from(d));
    let (dropped, sticky) = digits.fold((0, false), |(n, sticky), d| (n + 4, sticky || d != 0));
    if x == 0 {
        return Ok(Magnitude::Zero);
    }
    let bits = 128 - i64::from(x.leading_zeros());
    let e = exp
        .saturating_sub(4 * fraction.len() as i64)
        .saturating_add(dropped);
    let lead = e.saturating_add(bits - 1);
    if lead > MAX_EXP2 {
        return Err(());
    }
    if lead == MAX_EXP2 {
        // overflow from (2^65 - 1) * 2^16319: the top 65 bits all set
        let ones = bits >= 65 && x >> (bits - 65) == (1 << 65) - 1;
        return if ones { Err(()) } else { Ok(Magnitude::Huge) };
    }
    if lead >= 64 {
        return Ok(Magnitude::Huge);
    }
    if lead < ZERO_EXP2 || lead == ZERO_EXP2 && x.is_power_of_two() && !sticky {
        return Err(());
    }
    if lead < -140 {
        return Ok(Magnitude::Tiny);
    }
    Ok(finite(x, e, sticky))
}

/// the decimal exponent after e or p: [sign] digits, saturated far outside the long double range
fn exponent(text: &[u8]) -> Result<i64, ()> {
    let (negative, digits) = match text {
        [b'-', rest @ ..] => (true, rest),
        [b'+', rest @ ..] => (false, rest),
        _ => (false, text),
    };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return Err(());
    }
    let magnitude = digits
        .iter()
        .try_fold(0i64, |v, &c| {
            v.checked_mul(10)?.checked_add(i64::from(c - b'0'))
        })
        .unwrap_or(i64::MAX)
        .min(1 << 40);
    Ok(if negative { -magnitude } else { magnitude })
}

fn split_point(mantissa: &[u8]) -> (&[u8], &[u8]) {
    match mantissa.iter().position(|&c| c == b'.') {
        Some(at) => (&mantissa[..at], &mantissa[at + 1..]),
        None => (mantissa, &[]),
    }
}

/// x * 2^e (+ a nonzero remainder below it when sticky), rounded to the 64-bit significand
fn finite(x: u128, e: i64, sticky: bool) -> Magnitude {
    let (m, shift) = round(x, sticky);
    // a short value is shifted up to a full significand
    let up = i64::from(m.leading_zeros()) - 64;
    Magnitude::Finite(m << up, e + shift - up)
}

/// x (plus less than one unit below it when sticky) rounded to 64 significant bits, nearest
/// even; the significand and how far it was shifted. a sticky remainder only comes with more
/// than 64 bits of x
fn round(x: u128, sticky: bool) -> (u128, i64) {
    let bits = 128 - x.leading_zeros() as i64;
    if bits <= 64 {
        return (x, 0);
    }
    let shift = (bits - 64) as u32;
    let mut m = x >> shift;
    let half = (x >> (shift - 1)) & 1 == 1;
    let rest = sticky || x & ((1u128 << (shift - 1)) - 1) != 0;
    if half && (rest || m & 1 == 1) {
        m += 1;
    }
    if m >> 64 != 0 {
        return (m >> 1, i64::from(shift) + 1);
    }
    (m, i64::from(shift))
}

/// an unsigned integer in 32-bit limbs, least significant first, without leading zero limbs
#[derive(Default)]
struct Big(Vec<u32>);

impl Big {
    fn from_decimal(digits: &[u8]) -> Self {
        let mut v = Big::default();
        for chunk in digits.chunks(9) {
            v.mul_small(10u32.pow(chunk.len() as u32));
            v.add_small(chunk.iter().fold(0, |a, &c| a * 10 + u32::from(c - b'0')));
        }
        v
    }

    /// the decimal digits without the zeros at the end
    fn digits(mut self) -> Vec<u8> {
        let mut digits = Vec::new();
        while !self.0.is_empty() {
            let mut group = self.div_small(10u32.pow(9));
            for _ in 0..9 {
                digits.push(b'0' + (group % 10) as u8);
                group /= 10;
            }
        }
        let first = digits.iter().position(|&d| d != b'0').unwrap_or(0);
        let last = digits.iter().rposition(|&d| d != b'0').unwrap_or(0);
        digits[first..=last].iter().rev().copied().collect()
    }

    /// self * 2^e (+ a nonzero remainder below it when sticky), rounded to the 64-bit significand
    fn finite(&self, e: i64, sticky: bool) -> Magnitude {
        // the top bits that fit a u128; whatever lies below them is sticky
        let low = self.bits().saturating_sub(128);
        let x = u128::from(self.extract(low)) | u128::from(self.extract(low + 64)) << 64;
        finite(x, e + low as i64, sticky || self.any_below(low))
    }

    fn mul_small(&mut self, m: u32) {
        let mut carry = 0u64;
        for limb in &mut self.0 {
            let p = u64::from(*limb) * u64::from(m) + carry;
            *limb = p as u32;
            carry = p >> 32;
        }
        if carry != 0 {
            self.0.push(carry as u32);
        }
        self.trim();
    }

    fn add_small(&mut self, a: u32) {
        let mut carry = u64::from(a);
        for limb in &mut self.0 {
            if carry == 0 {
                break;
            }
            let s = u64::from(*limb) + carry;
            *limb = s as u32;
            carry = s >> 32;
        }
        if carry != 0 {
            self.0.push(carry as u32);
        }
    }

    fn shl(&mut self, bits: usize) {
        if self.0.is_empty() {
            return;
        }
        let (limbs, bits) = (bits / 32, bits % 32);
        if bits > 0 {
            let mut carry = 0u32;
            for limb in &mut self.0 {
                let v = (*limb << bits) | carry;
                carry = *limb >> (32 - bits);
                *limb = v;
            }
            if carry != 0 {
                self.0.push(carry);
            }
        }
        self.0.splice(0..0, std::iter::repeat_n(0, limbs));
    }

    /// self / d, returning the remainder
    fn div_small(&mut self, d: u32) -> u32 {
        let mut rem = 0u64;
        for limb in self.0.iter_mut().rev() {
            let cur = (rem << 32) | u64::from(*limb);
            *limb = (cur / u64::from(d)) as u32;
            rem = cur % u64::from(d);
        }
        self.trim();
        rem as u32
    }

    fn bits(&self) -> usize {
        self.0
            .last()
            .map_or(0, |top| self.0.len() * 32 - top.leading_zeros() as usize)
    }

    fn bit(&self, i: usize) -> bool {
        self.0
            .get(i / 32)
            .is_some_and(|limb| limb >> (i % 32) & 1 == 1)
    }

    /// whether any bit below i is set
    fn any_below(&self, i: usize) -> bool {
        let (limbs, bits) = (i / 32, i % 32);
        self.0.iter().take(limbs).any(|&l| l != 0)
            || bits > 0
                && self
                    .0
                    .get(limbs)
                    .is_some_and(|&l| l & ((1 << bits) - 1) != 0)
    }

    /// the 64 bits from bit lo up
    fn extract(&self, lo: usize) -> u64 {
        (0..64).fold(0, |v, i| v | u64::from(self.bit(lo + i)) << i)
    }

    fn trim(&mut self) {
        while self.0.last() == Some(&0) {
            self.0.pop();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// the limits of the parser, on both sides, as strtold and string2ld of the pinned image have them
    #[test]
    fn the_limits_are_where_valkey_has_them() {
        let zeros = |n| "0".repeat(n);
        // 2^16384 - 2^16319 in full: half way between the largest long double and the next one
        let digits = String::from_utf8(OVERFLOW.clone()).unwrap();
        let overflow = format!("{digits}{}", zeros(4933 - digits.len()));
        let below = format!("{}1", &digits[..digits.len() - 1]);
        assert!(digits.ends_with(|last| last > '1'));
        for (text, want) in [
            // a text of 5120 characters is too long
            (format!("1.{}", zeros(5117)), Ok(Some(1000))),
            (format!("1.{}", zeros(5118)), Err(())),
            // 1000 times the value rounds up to LLONG_MAX, and that of the next long double is past it
            ("9223372036854775.807".into(), Ok(Some(i64::MAX))),
            ("9223372036854775.808".into(), Ok(None)),
            (overflow, Err(())),
            (format!("{below}{}", zeros(4933 - digits.len())), Ok(None)),
            // 1 + 2^-64 is half way to the next long double: what follows it decides, behind the 32
            // digits that are kept as well
            (format!("0x1.{}1", zeros(15)), Ok(Some(1000))),
            (format!("0x1.{}1{}", zeros(15), zeros(40)), Ok(Some(1000))),
            (format!("0x1.{}1{}1", zeros(15), zeros(40)), Ok(Some(1001))),
            // the same at 2^-16446, half the smallest long double
            (format!("0x1.{}p-16446", zeros(40)), Err(())),
            (format!("0x1.{}1p-16446", zeros(40)), Ok(Some(1))),
        ] {
            assert_eq!(ceil_ms(text.as_bytes()), want, "{text}");
        }
    }
}
