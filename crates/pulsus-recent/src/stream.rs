//! Issue #917: one series' float samples as one bit-packed stream.
//!
//! Each timestamp is written as the change in its distance from the
//! previous one (delta of delta), each value as its bits XOR the previous
//! value's bits, so every value comes back bit for bit. A flag marks a
//! stream whose samples are evenly spaced, so a read counts them without
//! decoding. A stream that is evenly spaced and whose value has never
//! changed holds no bytes at all (inline): its fixed fields describe every
//! sample until the first change.
//!
//! **Time**, from `last_t = 0`, `last_delta = 0` (wrapping i64):
//! `delta = t - last_t`, `dod = delta - last_delta`; `0` for `dod == 0`,
//! `10` + 14 bits for `-8192..=8191`, `110` + 17 bits for
//! `-65536..=65535`, `1110` + 20 bits for `-524288..=524287`, else `1111`
//! + 64 bits, each the low bits of two's complement.
//!
//! **Value**: the first sample's 64 bits; then `x = bits ^ last_bits`, `0`
//! when zero, else `1`, and either `0` + the bits of `x` inside the current
//! window (leading and trailing zeros) or `1` + 5 bits of leading zeros
//! (at most 31) + 6 bits of width (64 written as 0) + the width's bits,
//! which sets the window.

#[cfg(test)]
use std::cell::Cell;

#[cfg(test)]
thread_local! {
    static ITER_CALLS: Cell<u64> = const { Cell::new(0) };
    static INLINE_STEPS: Cell<u64> = const { Cell::new(0) };
    static REFILLS: Cell<u64> = const { Cell::new(0) };
}

/// The XOR window before any is set.
const NO_WINDOW: u8 = 0xFF;

/// One series' float samples, `(unix_milli, value bits)` ascending.
#[derive(Debug, Default, Clone)]
pub struct FloatStream {
    /// The stream, most significant bit first.
    bytes: Vec<u8>,
    /// Samples held.
    n: u32,
    /// Bits used in the last byte: 0 empty, else 1..=8.
    tail_bits: u8,
    /// XOR window: leading zeros (0xFF: none set yet).
    lead: u8,
    /// XOR window: trailing zeros.
    trail: u8,
    /// 0 while every interval after the first sample equals `last_delta`.
    irregular: u8,
    last_t: i64,
    last_delta: i64,
    last_bits: u64,
}

impl FloatStream {
    /// Appends a sample; the caller keeps `(t, bits) >= last()`.
    pub fn append(&mut self, t: i64, bits: u64) {
        if self.n == 0 {
            self.n = 1;
            self.last_t = t;
            self.last_bits = bits;
            self.last_delta = 0;
            return;
        }
        if self.bytes.is_empty() {
            let interval = i128::from(t) - i128::from(self.last_t);
            let fits = interval <= i128::from(i64::MAX);
            let d = t.wrapping_sub(self.last_t);
            if bits == self.last_bits && fits && (self.n == 1 || d == self.last_delta) {
                self.last_delta = d;
                self.last_t = t;
                self.n += 1;
                return;
            }
            // The first change: the inline samples are encoded from the
            // empty state, then the new sample is appended.
            let (n, f, d, v) = (
                self.n,
                self.first_inline(),
                self.inline_delta(),
                self.last_bits,
            );
            self.reset();
            let mut at = f;
            for k in 0..n {
                if k > 0 {
                    at = at.wrapping_add(d);
                }
                self.push(at, v);
            }
        }
        self.push(t, bits);
    }

    /// Holds samples and no bytes.
    #[inline]
    pub fn is_inline(&self) -> bool {
        self.n > 0 && self.bytes.is_empty()
    }

    /// The newest sample.
    #[inline]
    pub fn last(&self) -> Option<(i64, u64)> {
        (self.n > 0).then_some((self.last_t, self.last_bits))
    }

    /// The oldest sample's stamp: arithmetic when evenly spaced, else one
    /// sample decoded.
    #[inline]
    pub fn first_t(&self) -> Option<i64> {
        match self.n {
            0 => None,
            _ if self.irregular == 0 => Some(self.first_inline()),
            _ => self.iter().next().map(|e| e.0),
        }
    }

    /// The samples with `lo < t <= hi`: by arithmetic when evenly spaced,
    /// else by decoding.
    #[inline]
    pub fn count_in(&self, lo: i64, hi: i64) -> usize {
        if self.n == 0 || lo >= hi {
            return 0;
        }
        if self.irregular == 0 {
            return (self.rank(hi) - self.rank(lo)) as usize;
        }
        self.iter()
            .take_while(|e| e.0 <= hi)
            .filter(|e| e.0 > lo)
            .count()
    }

    /// Samples held.
    #[inline]
    pub fn len(&self) -> u32 {
        self.n
    }

    /// No samples held.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }

    /// The buffer's capacity in bytes.
    pub fn capacity(&self) -> usize {
        self.bytes.capacity()
    }

    /// Gives back the buffer's spare capacity.
    pub fn shrink_to_fit(&mut self) {
        self.bytes.shrink_to_fit();
    }

    /// Gives back the buffer's spare capacity when its length is under a
    /// quarter of it (an inline stream's length is 0).
    pub fn shrink_when_sparse(&mut self) {
        if self.bytes.len() < self.bytes.capacity().div_ceil(4) {
            self.bytes.shrink_to_fit();
        }
    }

    /// Test only: `iter()` calls on this thread.
    #[cfg(test)]
    pub fn iter_calls() -> u64 {
        ITER_CALLS.with(Cell::get)
    }

    /// Test only: samples an inline iterator produced on this thread.
    #[cfg(test)]
    pub fn inline_steps() -> u64 {
        INLINE_STEPS.with(Cell::get)
    }

    /// Test only: `refill` calls on this thread.
    #[cfg(test)]
    pub fn refills() -> u64 {
        REFILLS.with(Cell::get)
    }

    /// TEST SEAM: the buffer's address, for a recount that asks the
    /// allocator itself.
    #[doc(hidden)]
    pub fn buffer_ptr(&self) -> *const u8 {
        self.bytes.as_ptr()
    }

    /// `(t, bits)` in stored order; allocates nothing.
    #[inline]
    pub fn iter(&self) -> Iter<'_> {
        #[cfg(test)]
        ITER_CALLS.with(|c| c.set(c.get() + 1));
        let inline = self.is_inline();
        Iter {
            buf: &self.bytes,
            pos: 0,
            acc: 0,
            nbits: 0,
            left: self.n,
            t: if inline { self.first_inline() } else { 0 },
            delta: if inline { self.inline_delta() } else { 0 },
            v: if inline { self.last_bits } else { 0 },
            lead: 0,
            trail: 0,
            first: true,
            inline,
            lo: None,
        }
    }

    /// The samples with `t > lo`. An inline read starts at its first such
    /// sample; an encoded one decodes from the start and skips the rest.
    #[inline]
    pub fn iter_after(&self, lo: i64) -> Iter<'_> {
        let mut it = self.iter();
        if it.inline {
            let k = self.rank(lo);
            it.left = self.n - k;
            if k > 0 {
                it.t = it.t.wrapping_add(i64::from(k).wrapping_mul(it.delta));
            }
        } else {
            it.lo = Some(lo);
        }
        it
    }

    /// Drops the samples with `t < cutoff`; true when it re-encoded. An
    /// inline stream is trimmed by arithmetic, an encoded one by decoding
    /// what stays into `scratch` and refilling from it.
    pub fn trim_before(&mut self, cutoff: i64, scratch: &mut Vec<(i64, u64)>) -> bool {
        if self.n == 0 {
            return false;
        }
        if self.is_inline() {
            let k = self.rank_before(cutoff);
            if k == self.n {
                self.reset();
            } else if k > 0 {
                // `last_t` stays, so the start moves with the count.
                self.n -= k;
                if self.n == 1 {
                    self.last_delta = 0;
                }
            }
            return false;
        }
        scratch.clear();
        scratch.extend(self.iter().filter(|e| e.0 >= cutoff));
        self.refill(scratch);
        true
    }

    /// Clears the stream, keeping its allocation, and appends each sample.
    pub fn refill(&mut self, samples: &[(i64, u64)]) {
        #[cfg(test)]
        REFILLS.with(|c| c.set(c.get() + 1));
        self.reset();
        for &(t, bits) in samples {
            self.append(t, bits);
        }
    }

    /// The allocator's block for the buffer plus 8, or 0 with no buffer.
    pub fn block(&self) -> u64 {
        if self.bytes.capacity() == 0 {
            return 0;
        }
        // SAFETY: the pointer is the start of a live allocation the global
        // allocator made with `malloc` (a `Vec<u8>` of nonzero capacity).
        let usable = unsafe { libc::malloc_usable_size(self.bytes.as_ptr() as *mut libc::c_void) };
        usable as u64 + 8
    }

    /// Back to the empty state, keeping the buffer's allocation.
    fn reset(&mut self) {
        let mut bytes = std::mem::take(&mut self.bytes);
        bytes.clear();
        *self = FloatStream {
            bytes,
            ..FloatStream::default()
        };
    }

    /// The interval of an evenly spaced stream (0 with one sample).
    #[inline]
    fn inline_delta(&self) -> i64 {
        if self.n >= 2 { self.last_delta } else { 0 }
    }

    /// The first stamp of an evenly spaced stream.
    #[inline]
    fn first_inline(&self) -> i64 {
        let back = i128::from(self.n.saturating_sub(1)) * i128::from(self.inline_delta());
        (i128::from(self.last_t) - back) as i64
    }

    /// For an evenly spaced stream: how many samples have `t <= x`.
    #[inline]
    fn rank(&self, x: i64) -> u32 {
        let (f, d, n, x) = (
            i128::from(self.first_inline()),
            i128::from(self.inline_delta()),
            i128::from(self.n),
            i128::from(x),
        );
        let k = if x < f {
            0
        } else if d == 0 {
            n
        } else {
            n.min((x - f) / d + 1)
        };
        k as u32
    }

    /// For an evenly spaced stream: how many samples have `t < x`.
    fn rank_before(&self, x: i64) -> u32 {
        if x == i64::MIN { 0 } else { self.rank(x - 1) }
    }

    /// Writes the low `n` bits of `v`, most significant first.
    fn put(&mut self, v: u64, n: u32) {
        let mut left = n;
        while left > 0 {
            if self.tail_bits == 0 || self.tail_bits == 8 {
                self.bytes.push(0);
                self.tail_bits = 0;
            }
            let room = 8 - u32::from(self.tail_bits);
            let take = room.min(left);
            let chunk = ((v >> (left - take)) & ((1u64 << take) - 1)) as u8;
            let last = self.bytes.len() - 1;
            self.bytes[last] |= chunk << (room - take);
            self.tail_bits += take as u8;
            left -= take;
        }
    }

    /// Encodes one sample onto the bytes.
    fn push(&mut self, t: i64, bits: u64) {
        let delta = t.wrapping_sub(self.last_t);
        let dod = delta.wrapping_sub(self.last_delta);
        if self.n >= 1 {
            let wide = i128::from(t) - i128::from(self.last_t) > i128::from(i64::MAX);
            if wide || (self.n >= 2 && dod != 0) {
                self.irregular = 1;
            }
        }
        match dod {
            0 => self.put(0, 1),
            -8_192..=8_191 => {
                self.put(0b10, 2);
                self.put(dod as u64, 14);
            }
            -65_536..=65_535 => {
                self.put(0b110, 3);
                self.put(dod as u64, 17);
            }
            -524_288..=524_287 => {
                self.put(0b1110, 4);
                self.put(dod as u64, 20);
            }
            _ => {
                self.put(0b1111, 4);
                self.put(dod as u64, 64);
            }
        }
        if self.n == 0 {
            self.put(bits, 64);
            self.lead = NO_WINDOW;
        } else {
            let x = bits ^ self.last_bits;
            if x == 0 {
                self.put(0, 1);
            } else {
                self.put(1, 1);
                let lead = x.leading_zeros().min(31);
                let trail = x.trailing_zeros();
                if self.lead != NO_WINDOW
                    && lead >= u32::from(self.lead)
                    && trail >= u32::from(self.trail)
                {
                    self.put(0, 1);
                    let width = 64 - u32::from(self.lead) - u32::from(self.trail);
                    self.put(x >> self.trail, width);
                } else {
                    self.put(1, 1);
                    let width = 64 - lead - trail;
                    self.put(u64::from(lead), 5);
                    self.put(u64::from(width % 64), 6);
                    self.put(x >> trail, width);
                    self.lead = lead as u8;
                    self.trail = trail as u8;
                }
            }
        }
        self.last_t = t;
        self.last_delta = delta;
        self.last_bits = bits;
        self.n += 1;
    }
}

/// The samples of a [`FloatStream`], `(t, bits)` in stored order.
pub struct Iter<'a> {
    buf: &'a [u8],
    /// The next byte of `buf` not yet loaded into `acc`.
    pos: usize,
    /// The next bits to read, most significant first; `nbits` of them are
    /// loaded (bits below those may hold later bits of `buf` already).
    acc: u64,
    nbits: u32,
    /// Samples not yet produced.
    left: u32,
    t: i64,
    delta: i64,
    v: u64,
    lead: u32,
    trail: u32,
    first: bool,
    inline: bool,
    /// Samples with `t <= lo` are skipped; `None` skips nothing.
    lo: Option<i64>,
}

impl Iter<'_> {
    /// Loads bytes into `acc` until it holds at least 57 bits, or every
    /// byte of the buffer.
    #[inline]
    fn fill(&mut self) {
        if self.nbits >= 57 {
            return;
        }
        if let Some(w) = self.buf.get(self.pos..self.pos + 8) {
            let w = u64::from_be_bytes([w[0], w[1], w[2], w[3], w[4], w[5], w[6], w[7]]);
            // Whole bytes taken; the rest of `w` lands below them and is
            // loaded again, identically, next time.
            let bytes = (64 - self.nbits) / 8;
            self.acc |= w >> self.nbits;
            self.nbits += bytes * 8;
            self.pos += bytes as usize;
        } else {
            while self.nbits <= 56 && self.pos < self.buf.len() {
                self.acc |= u64::from(self.buf[self.pos]) << (56 - self.nbits);
                self.nbits += 8;
                self.pos += 1;
            }
        }
    }

    /// Drops `n` (at most `nbits`) loaded bits.
    #[inline]
    fn skip(&mut self, n: u32) {
        self.acc <<= n;
        self.nbits -= n;
    }

    /// The next `n` bits (1..=64), most significant first.
    #[inline]
    fn get(&mut self, n: u32) -> u64 {
        self.fill();
        if n <= 56 {
            let v = self.acc >> (64 - n);
            self.skip(n);
            return v;
        }
        let hi = self.acc >> 32;
        self.skip(32);
        self.fill();
        let rest = n - 32;
        let lo = self.acc >> (64 - rest);
        self.skip(rest);
        (hi << rest) | lo
    }

    /// The next sample, before the `lo` filter.
    #[inline]
    fn step(&mut self) -> Option<(i64, u64)> {
        if self.left == 0 {
            return None;
        }
        self.left -= 1;
        if self.inline {
            #[cfg(test)]
            INLINE_STEPS.with(|c| c.set(c.get() + 1));
            if self.first {
                self.first = false;
            } else {
                self.t = self.t.wrapping_add(self.delta);
            }
            return Some((self.t, self.v));
        }
        // The time's prefix and, but for the 64-bit form, its value, from
        // the loaded bits.
        self.fill();
        let p = self.acc;
        let dod: i64 = match p.leading_ones() {
            0 => {
                self.skip(1);
                0
            }
            1 => {
                self.skip(2 + 14);
                sign_extend((p << 2) >> 50, 14)
            }
            2 => {
                self.skip(3 + 17);
                sign_extend((p << 3) >> 47, 17)
            }
            3 => {
                self.skip(4 + 20);
                sign_extend((p << 4) >> 44, 20)
            }
            _ => {
                self.skip(4);
                self.get(64) as i64
            }
        };
        self.delta = self.delta.wrapping_add(dod);
        self.t = self.t.wrapping_add(self.delta);
        if self.first {
            self.v = self.get(64);
            self.first = false;
            return Some((self.t, self.v));
        }
        self.fill();
        let p = self.acc;
        if p >> 63 == 0 {
            self.skip(1);
        } else if (p >> 62) & 1 == 0 {
            self.skip(2);
            let width = 64 - self.lead - self.trail;
            self.v ^= self.get(width) << self.trail;
        } else {
            // `11`, 5 bits of leading zeros, 6 bits of width (0 is 64).
            let lead = ((p >> 57) & 31) as u32;
            let width = match ((p >> 51) & 63) as u32 {
                0 => 64,
                w => w,
            };
            self.skip(13);
            self.lead = lead;
            self.trail = 64 - lead - width;
            self.v ^= self.get(width) << self.trail;
        }
        Some((self.t, self.v))
    }
}

/// The low `bits` bits of `v` as a two's complement number.
#[inline]
fn sign_extend(v: u64, bits: u32) -> i64 {
    let shift = 64 - bits;
    ((v << shift) as i64) >> shift
}

impl Iterator for Iter<'_> {
    type Item = (i64, u64);

    #[inline]
    fn next(&mut self) -> Option<(i64, u64)> {
        loop {
            let e = self.step()?;
            if self.lo.is_none_or(|lo| e.0 > lo) {
                return Some(e);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: i64 = 1_000;
    const T0: i64 = 1_796_336_000_000;

    fn build(samples: &[(i64, u64)]) -> FloatStream {
        let mut s = FloatStream::default();
        for &(t, bits) in samples {
            s.append(t, bits);
        }
        s
    }

    fn xorshift(seed: u64) -> impl FnMut() -> u64 {
        let mut x = seed;
        move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        }
    }

    const NAN_PAYLOAD: u64 = 0x7FF8_0000_0000_0001;
    const STALE: u64 = 0x7FF0_0000_0000_0002;

    /// The X1 patterns, by name.
    fn patterns() -> Vec<(&'static str, Vec<(i64, u64)>)> {
        let constant: Vec<(i64, u64)> = (0..1_000)
            .map(|k| (T0 + k * 30 * S, 5.0f64.to_bits()))
            .collect();
        let mut v = 0.0f64;
        let counter: Vec<(i64, u64)> = (0..1_000)
            .map(|k| {
                v += 0.5 * (1 + k % 7) as f64;
                (T0 + k * 15 * S, v.to_bits())
            })
            .collect();
        let mut next = xorshift(1);
        let gauge: Vec<(i64, u64)> = (0..1_000)
            .map(|k| (T0 + k * 10 * S, f64::from_bits(next()).to_bits()))
            .collect();
        let special = [
            NAN_PAYLOAD,
            STALE,
            f64::INFINITY.to_bits(),
            f64::NEG_INFINITY.to_bits(),
            (-0.0f64).to_bits(),
            0.0f64.to_bits(),
            u64::MAX,
        ];
        let specials: Vec<(i64, u64)> = (0..1_000)
            .map(|k| {
                let bits = if k % 2 == 0 {
                    special[(k as usize / 2) % special.len()]
                } else {
                    (100.0 + k as f64 / 4.0).to_bits()
                };
                (T0 + k * 15 * S, bits)
            })
            .collect();
        let gaps = [1, 15 * S, 9 * 60 * S, 1i64 << 40];
        let mut t = T0;
        let sparse: Vec<(i64, u64)> = (0..1_000)
            .map(|k| {
                if k > 0 {
                    t += gaps[k % gaps.len()];
                }
                (t, (k as f64).to_bits())
            })
            .collect();
        let repeats = vec![(T0, 9), (T0, 9), (T0 + 1, 1), (T0 + 1, 2)];
        vec![
            ("constant", constant),
            ("counter", counter),
            ("gauge", gauge),
            ("specials", specials),
            ("sparse", sparse),
            ("repeats", repeats),
        ]
    }

    /// X3's generator: `count` sorted sequences from one xorshift state.
    fn sequences(count: usize) -> Vec<Vec<(i64, u64)>> {
        let specials = [
            f64::NAN.to_bits(),
            STALE,
            f64::INFINITY.to_bits(),
            f64::NEG_INFINITY.to_bits(),
            (-0.0f64).to_bits(),
            0u64,
            1,
            u64::MAX,
            NAN_PAYLOAD,
        ];
        let mut next = xorshift(0x9E37_79B9_7F4A_7C15);
        (0..count)
            .map(|_| {
                let n = (next() % 200) as usize;
                let mut t = (next() as i64) >> 2;
                let mut v = Vec::with_capacity(n);
                for _ in 0..n {
                    let step = match next() % 6 {
                        0 => 0,
                        1 => 15 * S,
                        2 => (next() % 1_000_000) as i64,
                        3 => -((next() % 1_000) as i64),
                        4 => 8_192 * (next() % 3) as i64,
                        _ => next() as i64,
                    };
                    t = t.wrapping_add(step);
                    let bits = match next() % 6 {
                        0 => specials[(next() % specials.len() as u64) as usize],
                        1 => ((next() >> 40) as f64).to_bits(),
                        2 => (1_000.0 + (next() % 1_000) as f64 / 100.0).to_bits(),
                        _ => next(),
                    };
                    v.push((t, bits));
                }
                v.sort();
                v
            })
            .collect()
    }

    /// **X1**: every pattern reads back exactly, compared as `(i64, u64)`;
    /// evenly spaced patterns keep the flag clear, the sparse one sets it.
    #[test]
    fn x1_every_pattern_reads_back_bit_for_bit() {
        for (name, input) in patterns() {
            let s = build(&input);
            let got: Vec<(i64, u64)> = s.iter().collect();
            assert_eq!(got, input, "{name}");
            assert_eq!(s.len() as usize, input.len(), "{name}");
            match name {
                "constant" | "counter" => assert_eq!(s.irregular, 0, "{name}"),
                "sparse" => assert_eq!(s.irregular, 1, "{name}"),
                _ => {}
            }
        }
    }

    /// **X2**: a delta of delta at each edge of each time bucket.
    #[test]
    fn x2_each_time_bucket_edge_round_trips() {
        let dods: [i64; 12] = [
            -8_193, -8_192, 8_191, 8_192, -65_537, -65_536, 65_535, 65_536, -524_289, -524_288,
            524_287, 524_288,
        ];
        for dod in dods {
            let d = 1_000_000;
            let input = vec![
                (T0, 1),
                (T0 + d, 2),
                (T0 + 2 * d + dod, 3),
                (T0 + 3 * d + 2 * dod, 4),
            ];
            let s = build(&input);
            assert_eq!(s.iter().collect::<Vec<_>>(), input, "dod {dod}");
        }
        let mut t = T0;
        let mut delta = 1_000_000;
        let mut input = vec![(t, 0u64)];
        for (k, dod) in dods.iter().enumerate() {
            delta += dod;
            t += delta;
            input.push((t, k as u64));
        }
        let s = build(&input);
        assert_eq!(
            s.iter().collect::<Vec<_>>(),
            input,
            "every edge in one stream"
        );
    }

    /// **X3**: 20,000 generated sequences round-trip.
    #[test]
    fn x3_generated_sequences_round_trip() {
        let all = sequences(20_000);
        let non_empty = all.iter().filter(|v| !v.is_empty()).count();
        assert!(non_empty >= 19_000, "{non_empty} non-empty");
        let mut bad = 0;
        for v in &all {
            if build(v).iter().collect::<Vec<_>>() != *v {
                bad += 1;
            }
        }
        assert_eq!(bad, 0, "sequences that did not read back");
    }

    /// **X4**: an unchanged evenly spaced series holds no bytes; one change
    /// costs a few hundred bytes over 1,000 samples.
    #[test]
    fn x4_an_unchanged_series_is_inline_and_one_change_is_small() {
        let flat: Vec<(i64, u64)> = (0..1_000)
            .map(|k| (T0 + k * 30 * S, 5.0f64.to_bits()))
            .collect();
        let s = build(&flat);
        assert!(s.is_inline());
        assert!(s.bytes.is_empty());
        assert_eq!(s.bytes.capacity(), 0);
        assert_eq!(s.iter().collect::<Vec<_>>(), flat);

        let once: Vec<(i64, u64)> = (0..1_000)
            .map(|k| {
                (
                    T0 + k * 30 * S,
                    if k < 500 { 5.0f64 } else { 6.0 }.to_bits(),
                )
            })
            .collect();
        let s = build(&once);
        assert!(!s.is_inline());
        assert_eq!(s.len(), 1_000);
        assert!(s.bytes.len() <= 280, "{} bytes", s.bytes.len());
        assert_eq!(s.iter().collect::<Vec<_>>(), once);
    }

    /// The `(lo, hi)` pairs X5 reads, at most 400: every pair among the
    /// neighbours of the first three and last three stamps (each stamp
    /// less 1, itself, plus 1), then pairs spread over every stamp's
    /// neighbours.
    fn pairs(input: &[(i64, u64)]) -> Vec<(i64, i64)> {
        let near = |t: i64| [t.saturating_sub(1), t, t.saturating_add(1)];
        let mut edges: Vec<i64> = input.iter().flat_map(|&(t, _)| near(t)).collect();
        edges.sort();
        edges.dedup();
        if edges.is_empty() {
            return Vec::new();
        }
        let mut ends: Vec<i64> = input
            .iter()
            .take(3)
            .chain(input.iter().rev().take(3))
            .flat_map(|&(t, _)| near(t))
            .collect();
        ends.sort();
        ends.dedup();
        let mut out: Vec<(i64, i64)> = ends
            .iter()
            .flat_map(|&lo| ends.iter().map(move |&hi| (lo, hi)))
            .collect();
        let mut k = 0usize;
        while out.len() < 400 {
            k += 1;
            out.push((
                edges[(k * 7_919) % edges.len()],
                edges[(k * 104_729 + k / 3) % edges.len()],
            ));
        }
        out.truncate(400);
        out
    }

    /// **X5**: `count_in` equals the decoded count at every edge, and an
    /// evenly spaced stream is counted without decoding.
    #[test]
    fn x5_count_in_equals_the_decode_and_a_regular_stream_is_not_decoded() {
        let mut inputs: Vec<Vec<(i64, u64)>> = patterns().into_iter().map(|(_, v)| v).collect();
        inputs.extend(sequences(50));
        let mut regular = 0;
        for input in &inputs {
            let s = build(input);
            let all: Vec<(i64, u64)> = s.iter().collect();
            let cases: Vec<((i64, i64), usize)> = pairs(input)
                .into_iter()
                .map(|(lo, hi)| {
                    (
                        (lo, hi),
                        all.iter().filter(|e| lo < e.0 && e.0 <= hi).count(),
                    )
                })
                .collect();
            let before = FloatStream::iter_calls();
            for ((lo, hi), want) in cases {
                assert_eq!(s.count_in(lo, hi), want, "({lo}, {hi}]");
            }
            if s.irregular == 0 {
                regular += 1;
                assert_eq!(
                    FloatStream::iter_calls(),
                    before,
                    "a regular stream was decoded"
                );
            }
        }
        assert!(regular >= 2, "{regular} regular streams");
        for bits in [(1, 2), (1, 1)] {
            let wide = build(&[(i64::MIN, bits.0), (1, bits.1)]);
            assert_eq!(wide.count_in(0, 1), 1, "the interval past i64::MAX");
            assert_eq!(wide.count_in(i64::MIN, 1), 1);
        }
    }

    /// The X6 and X7 inline streams, by name.
    fn inline_streams() -> Vec<(&'static str, Vec<(i64, u64)>)> {
        vec![
            (
                "1,000 at 30 s",
                (0..1_000).map(|k| (T0 + k * 30 * S, 7)).collect(),
            ),
            ("one sample", vec![(T0, 7)]),
            ("five at one stamp", vec![(T0, 7); 5]),
        ]
    }

    /// **X6**: `iter_after` equals the filter; an inline read starts at its
    /// first sample after `lo` and produces nothing it does not return; a
    /// sample stamped `i64::MIN` is kept.
    #[test]
    fn x6_iter_after_starts_an_inline_read_where_it_returns() {
        let m = build(&[(i64::MIN, 1), (1, 2)]);
        assert_eq!(m.iter().collect::<Vec<_>>(), vec![(i64::MIN, 1), (1, 2)]);

        let los = [
            T0 - 1,
            T0,
            T0 + 899 * 30 * S,
            T0 + 899 * 30 * S + 1,
            T0 + 1_000 * 30 * S,
        ];
        let changed: Vec<(i64, u64)> = (0..1_000)
            .map(|k| (T0 + k * 30 * S, if k < 500 { 7 } else { 8 }))
            .collect();
        let encoded = build(&changed);
        assert!(!encoded.is_inline());
        for lo in los {
            let want: Vec<(i64, u64)> = changed.iter().copied().filter(|e| e.0 > lo).collect();
            assert_eq!(
                encoded.iter_after(lo).collect::<Vec<_>>(),
                want,
                "encoded, lo {lo}"
            );
        }
        for (name, input) in inline_streams() {
            let s = build(&input);
            assert!(s.is_inline(), "{name}");
            for lo in los {
                let want: Vec<(i64, u64)> = input.iter().copied().filter(|e| e.0 > lo).collect();
                let before = FloatStream::inline_steps();
                let got: Vec<(i64, u64)> = s.iter_after(lo).collect();
                let steps = FloatStream::inline_steps() - before;
                assert_eq!(got, want, "{name}, lo {lo}");
                assert_eq!(steps, got.len() as u64, "{name}, lo {lo}: samples produced");
            }
        }
        let s = build(&inline_streams()[0].1);
        let before = FloatStream::inline_steps();
        assert_eq!(s.iter_after(T0 + 899 * 30 * S).count(), 100);
        assert_eq!(FloatStream::inline_steps() - before, 100);
    }

    /// **X7**: an inline trim is arithmetic: no decode, no buffer, no
    /// re-encode.
    #[test]
    fn x7_an_inline_trim_is_arithmetic() {
        let cutoffs = [
            T0,
            T0 + 1,
            T0 + 30 * S,
            T0 + 998 * 30 * S,
            T0 + 999 * 30 * S,
            T0 + 1_000 * 30 * S,
        ];
        for (name, input) in inline_streams() {
            for cutoff in cutoffs {
                let mut s = build(&input);
                assert!(s.is_inline(), "{name}");
                let mut scratch = Vec::new();
                let before = FloatStream::iter_calls();
                let rebuilt = s.trim_before(cutoff, &mut scratch);
                let calls = FloatStream::iter_calls() - before;
                assert!(!rebuilt, "{name}, cutoff {cutoff}: re-encoded");
                assert_eq!(calls, 0, "{name}, cutoff {cutoff}: decoded");
                let want: Vec<(i64, u64)> =
                    input.iter().copied().filter(|e| e.0 >= cutoff).collect();
                assert_eq!(
                    s.iter().collect::<Vec<_>>(),
                    want,
                    "{name}, cutoff {cutoff}"
                );
                assert_eq!(s.len() as usize, want.len(), "{name}, cutoff {cutoff}");
                assert_eq!(s.is_inline(), !want.is_empty(), "{name}, cutoff {cutoff}");
                assert_eq!(s.bytes.capacity(), 0, "{name}, cutoff {cutoff}");
                if want.len() == 1 {
                    assert_eq!(s.last_delta, 0, "{name}, cutoff {cutoff}");
                }
            }
        }
    }
}
