//! Azure-blob block id parsing for the upload route.

use base64::Engine;

/// Parses an Azure-blob blockid (base64 of a fixed-length buffer) into a
/// chunk index. Mirrors upstream `getChunkIndexFromBlockId` in
/// `routes/devstoreaccount1/upload/[uploadId].put.ts:54-70`.
///
/// - **64-byte buffer (docker buildx):** big-endian `u32` at offset 16.
/// - **48-byte buffer (actions/cache):** UTF-8; first 36 bytes are a
///   UUID, the remainder is a (zero-padded) decimal index.
///
/// Any other length, malformed base64, or a non-numeric tail yields
/// `None` — the caller responds 400 per upstream parity.
pub(super) fn parse_chunk_index(b64: &str) -> Option<u64> {
    let decoded = base64::engine::general_purpose::STANDARD.decode(b64).ok()?;
    match decoded.len() {
        64 => {
            let bytes: [u8; 4] = decoded.get(16..20)?.try_into().ok()?;
            Some(u64::from(u32::from_be_bytes(bytes)))
        }
        48 => {
            let s = std::str::from_utf8(&decoded).ok()?;
            // `trim` tolerates whitespace padding — upstream's
            // `Number.parseInt` does the same implicitly (stops at the
            // first non-digit), so zero-padded and space-padded tails
            // both resolve to the same index.
            s.get(36..)?.trim().parse::<u64>().ok()
        }
        _ => None,
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;

    fn blockid_48(index: u64) -> String {
        // UUID (36 chars) + zero-padded decimal index (12 chars) = 48 bytes.
        // Matches the layout actions/cache emits.
        let uuid = "11111111-2222-3333-4444-555555555555";
        let buf = format!("{uuid}{index:012}");
        assert_eq!(buf.len(), 48);
        base64::engine::general_purpose::STANDARD.encode(buf.as_bytes())
    }

    fn blockid_64(index: u32) -> String {
        // 64-byte buffer with a big-endian u32 at offset 16;
        // matches the layout docker buildx emits.
        let mut buf = [0u8; 64];
        buf[16..20].copy_from_slice(&index.to_be_bytes());
        base64::engine::general_purpose::STANDARD.encode(buf)
    }

    #[test]
    fn parse_48_byte_blockid_returns_decimal_index() {
        assert_eq!(parse_chunk_index(&blockid_48(0)), Some(0));
        assert_eq!(parse_chunk_index(&blockid_48(1)), Some(1));
        assert_eq!(parse_chunk_index(&blockid_48(42)), Some(42));
        assert_eq!(
            parse_chunk_index(&blockid_48(999_999_999_999)),
            Some(999_999_999_999)
        );
    }

    #[test]
    fn parse_64_byte_blockid_returns_big_endian_uint32() {
        assert_eq!(parse_chunk_index(&blockid_64(0)), Some(0));
        assert_eq!(parse_chunk_index(&blockid_64(1)), Some(1));
        assert_eq!(
            parse_chunk_index(&blockid_64(u32::MAX)),
            Some(u64::from(u32::MAX))
        );
    }

    #[test]
    fn parse_rejects_invalid_base64() {
        assert!(parse_chunk_index("%%% not base64 %%%").is_none());
    }

    #[test]
    fn parse_rejects_wrong_length() {
        // 32 bytes — decodes cleanly but is neither 48 nor 64.
        let b64 = base64::engine::general_purpose::STANDARD.encode([0u8; 32]);
        assert!(parse_chunk_index(&b64).is_none());
    }

    #[test]
    fn parse_rejects_non_numeric_tail() {
        let uuid = "11111111-2222-3333-4444-555555555555";
        let buf = format!("{uuid}not-a-num---");
        assert_eq!(buf.len(), 48);
        let b64 = base64::engine::general_purpose::STANDARD.encode(buf.as_bytes());
        assert!(parse_chunk_index(&b64).is_none());
    }

    #[test]
    fn parse_tolerates_whitespace_padding() {
        // Upstream's Number.parseInt stops at the first non-digit, so
        // space-padded tails resolve to the same index as zero-padded.
        let uuid = "11111111-2222-3333-4444-555555555555";
        let buf = format!("{uuid}5           ");
        assert_eq!(buf.len(), 48);
        let b64 = base64::engine::general_purpose::STANDARD.encode(buf.as_bytes());
        assert_eq!(parse_chunk_index(&b64), Some(5));
    }
}
