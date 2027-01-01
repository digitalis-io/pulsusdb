//! Numbers as a Parquet file packs them, and the lists of lengths that a
//! page of texts may begin with.

use super::pages::LINES_AT_ONCE;

/// A count, seven bits a byte, the lowest first; and what comes after it.
pub(super) fn count_at(bytes: &[u8]) -> Option<(u64, &[u8])> {
    let mut rest = bytes;
    let mut number: u64 = 0;
    for shift in (0..64).step_by(7) {
        let (byte, after) = rest.split_first()?;
        rest = after;
        let bits = u64::from(byte & 0x7f);
        if bits << shift >> shift != bits {
            return None;
        }
        number |= bits << shift;
        if byte & 0x80 == 0 {
            return Some((number, rest));
        }
    }
    None
}

/// A whole number that may be negative: twice itself, or twice what it is
/// below -1 and one more.
fn signed_at(bytes: &[u8]) -> Option<(i64, &[u8])> {
    let (number, rest) = count_at(bytes)?;
    Some(((number >> 1) as i64 ^ -((number & 1) as i64), rest))
}

/// A list of lengths in the encoding `DELTA_BINARY_PACKED`: a first length,
/// then blocks of what each has more than the one before it.
pub(super) struct Lengths<'a> {
    pub(super) count: usize,
    /// The lengths of a block, and the groups it is packed in.
    block: usize,
    groups: usize,
    rest: &'a [u8],
}

impl<'a> Lengths<'a> {
    /// Of the list only its count is read, which is what it says of itself.
    pub(super) fn at(bytes: &'a [u8]) -> Option<Lengths<'a>> {
        let (block, rest) = count_at(bytes)?;
        let (groups, rest) = count_at(rest)?;
        let (count, rest) = count_at(rest)?;
        Some(Lengths {
            count: count.try_into().ok()?,
            block: block.try_into().ok()?,
            groups: groups.try_into().ok()?,
            rest,
        })
    }

    /// The most that the lengths of one batch of lines can come to, and what
    /// comes after the list. `None` for what is no list of lengths.
    pub(super) fn most_at_once(&self) -> Option<(usize, &'a [u8])> {
        let in_group = self.block.checked_div(self.groups)?;
        let (mut length, mut rest) = signed_at(self.rest)?;
        let mut sums = Sums::default();
        let mut left = self.count;
        if left > 0 {
            sums.add(length)?;
            left -= 1;
        }
        while left > 0 {
            let (least, after) = signed_at(rest)?;
            let (widths, after) = after.split_at_checked(self.groups)?;
            rest = after;
            for width in widths.iter().map(|width| usize::from(*width)) {
                // Groups after the last length are not there.
                if left == 0 {
                    break;
                }
                let size = width.checked_mul(in_group)? / 8;
                let (packed, after) = rest.split_at_checked(size)?;
                rest = after;
                for i in 0..in_group.min(left) {
                    let more = bits(packed, i * width, width)?;
                    length = length.checked_add(least)?.checked_add(more)?;
                    sums.add(length)?;
                    left -= 1;
                }
            }
        }
        // A batch may begin in one thousand lines and end in the next.
        Some((sums.most.saturating_mul(2), rest))
    }
}

/// The number of `width` bits, at most 32, that begins at bit `at`.
fn bits(packed: &[u8], at: usize, width: usize) -> Option<i64> {
    if width > 32 {
        return None;
    }
    let bytes = packed.get(at / 8..(at + width).div_ceil(8))?;
    let number = bytes
        .iter()
        .rev()
        .fold(0_u64, |number, byte| number << 8 | u64::from(*byte));
    Some((number >> (at % 8) & ((1 << width) - 1)) as i64)
}

/// The sums of [`LINES_AT_ONCE`] lengths after another.
#[derive(Default)]
struct Sums {
    added: usize,
    sum: usize,
    most: usize,
}

impl Sums {
    fn add(&mut self, length: i64) -> Option<()> {
        if self.added.is_multiple_of(LINES_AT_ONCE) {
            self.sum = 0;
        }
        self.added += 1;
        self.sum = self.sum.saturating_add(length.try_into().ok()?);
        self.most = self.most.max(self.sum);
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_count_has_64_bits() {
        let of_ten_bytes = |last: u8| {
            let bytes = [[0xff; 9].as_slice(), &[last]].concat();
            count_at(&bytes).map(|(count, _)| count)
        };
        assert_eq!(of_ten_bytes(1), Some(u64::MAX));
        assert_eq!(of_ten_bytes(2), None);
    }

    #[test]
    fn what_a_batch_of_lengths_comes_to() {
        // 5, then 1 and 0 more than the 2 that each has more: 5, 8, 10. The
        // groups after the last length may have any width.
        let list = [0x80, 1, 4, 3, 2 * 5, 2 * 2, 1, 9, 9, 9, 0b01, 0, 0, 0, 0xaa];
        let lengths = Lengths::at(&list).expect("a list");
        assert_eq!(lengths.count, 3);
        assert_eq!(lengths.most_at_once(), Some((2 * 23, &[0xaa][..])));
        let cut = Lengths::at(&list[..12]).expect("a list");
        assert_eq!(cut.most_at_once(), None);

        // 2,000 lengths of 3, and a batch has 1,024 lines.
        let mut list = vec![0x80, 1, 4, 0xd0, 0x0f, 2 * 3];
        list.resize(list.len() + 16 * 5, 0);
        let lengths = Lengths::at(&list).expect("a list");
        assert_eq!(lengths.count, 2000);
        assert_eq!(lengths.most_at_once(), Some((2 * 3 * 1024, &[][..])));
    }
}
