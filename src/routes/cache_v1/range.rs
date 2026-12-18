//! The first version's `Content-Range` header, `bytes <first>-<last>/*`
//! (Eventemper spec, `V1Calls`).

/// A chunk's place in the archive: bytes `first..=last`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ChunkRange {
    pub first: u64,
    pub last: u64,
}

/// Parses `bytes <first>-<last>/<total>`, the total `*` (what
/// `@actions/cache` sends) or a decimal number, which is ignored. Both
/// bounds are decimal digits, `first <= last`. Anything else cannot be
/// read: `None`.
pub(super) fn parse(header: &str) -> Option<ChunkRange> {
    let rest = header.strip_prefix("bytes ")?;
    let (range, total) = rest.split_once('/')?;
    if total != "*" && !is_decimal(total) {
        return None;
    }
    let (first, last) = range.split_once('-')?;
    if !is_decimal(first) || !is_decimal(last) {
        return None;
    }
    let range = ChunkRange {
        first: first.parse().ok()?,
        last: last.parse().ok()?,
    };
    (range.first <= range.last).then_some(range)
}

fn is_decimal(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

impl ChunkRange {
    /// Whether the chunk reaches past an archive of `cache_size` bytes.
    pub(super) const fn reaches_past(self, cache_size: u64) -> bool {
        self.last >= cache_size
    }

    /// The number of bytes the chunk carries, `last - first + 1`.
    pub(super) const fn len(self) -> u64 {
        // `parse` guarantees `first <= last`; the saturation only keeps
        // `0-u64::MAX` from overflowing.
        self.last.saturating_sub(self.first).saturating_add(1)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_the_clients_shapes() {
        assert_eq!(
            parse("bytes 0-99/*"),
            Some(ChunkRange { first: 0, last: 99 })
        );
        assert_eq!(
            parse("bytes 100-199/200"),
            Some(ChunkRange {
                first: 100,
                last: 199
            })
        );
        assert_eq!(parse("bytes 7-7/*"), Some(ChunkRange { first: 7, last: 7 }));
    }

    #[test]
    fn refuses_what_it_cannot_read() {
        for s in [
            "",
            "bytes",
            "bytes 0-99",
            "5-9/*",
            "bytes -1/*",
            "bytes a-b/*",
            "bytes 0-/*",
            "bytes 1/*",
            "bytes 9-5/*",
            "bytes +1-5/*",
            "bytes 0-5/x",
            "bytes 0-5/",
            "bytes  0-5/*",
            "bytes 0-99999999999999999999/*",
        ] {
            assert_eq!(parse(s), None, "{s:?}");
        }
    }

    #[test]
    fn len_counts_both_bounds() {
        assert_eq!(ChunkRange { first: 0, last: 9 }.len(), 10);
        assert_eq!(ChunkRange { first: 7, last: 7 }.len(), 1);
        assert_eq!(
            ChunkRange {
                first: 0,
                last: u64::MAX
            }
            .len(),
            u64::MAX
        );
    }

    #[test]
    fn reaches_past_the_declared_size_at_its_last_byte() {
        let r = ChunkRange { first: 0, last: 9 };
        assert!(!r.reaches_past(10));
        assert!(r.reaches_past(9));
        assert!(r.reaches_past(0));
    }
}
