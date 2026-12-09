//! On-disk format of the state file.
//!
//! The whole durable state of a node (hard state and log) is one file. All
//! integers are little-endian:
//!
//! ```text
//! magic        8 bytes  "RAFTSTAT"
//! version      u32      FORMAT_VERSION
//! node id      u64      owner of the directory
//! length       u64      length of the whole file, checksum included
//! current term u64
//! voted for    u8 tag (0 = none, 1 = some) followed by u64 (0 when none)
//! entry count  u64
//! entries      term u64, index u64, command length u64, command bytes
//! checksum     u32      CRC-32C of every byte before it
//! ```
//!
//! [`decode`] checks the header, the length and the checksum before it
//! interprets any field, so a torn, truncated or bit-flipped file is reported
//! as such instead of being read as some other state.

use raft_core::{HardState, LogEntry, LogIndex, NodeId, Term};

use crate::error::StorageError;

/// First bytes of every state file.
pub const MAGIC: [u8; 8] = *b"RAFTSTAT";

/// Version of the layout written by this crate.
pub const FORMAT_VERSION: u32 = 1;

/// Magic, version, node id and length.
const HEADER_LEN: usize = 8 + 4 + 8 + 8;
/// Smallest possible file: header, hard state, entry count and checksum.
const MIN_LEN: usize = HEADER_LEN + 8 + 1 + 8 + 8 + 4;

/// The durable state of one node, as stored in its state file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stored {
    /// Node the directory belongs to.
    pub id: NodeId,
    /// Current term and vote.
    pub state: HardState,
    /// The whole log.
    pub log: Vec<LogEntry>,
}

/// Serializes `stored` into the bytes of a state file.
pub fn encode(stored: &Stored) -> Vec<u8> {
    let mut out = Vec::with_capacity(MIN_LEN);
    out.extend_from_slice(&MAGIC);
    out.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
    out.extend_from_slice(&stored.id.get().to_le_bytes());
    // Patched below once the length is known.
    out.extend_from_slice(&0u64.to_le_bytes());
    out.extend_from_slice(&stored.state.current_term.get().to_le_bytes());
    match stored.state.voted_for {
        Some(id) => {
            out.push(1);
            out.extend_from_slice(&id.get().to_le_bytes());
        }
        None => {
            out.push(0);
            out.extend_from_slice(&0u64.to_le_bytes());
        }
    }
    out.extend_from_slice(&(stored.log.len() as u64).to_le_bytes());
    for entry in &stored.log {
        out.extend_from_slice(&entry.term.get().to_le_bytes());
        out.extend_from_slice(&entry.index.get().to_le_bytes());
        out.extend_from_slice(&(entry.command.len() as u64).to_le_bytes());
        out.extend_from_slice(&entry.command);
    }
    let len = (out.len() + 4) as u64;
    out[HEADER_LEN - 8..HEADER_LEN].copy_from_slice(&len.to_le_bytes());
    let checksum = crc32c(&out);
    out.extend_from_slice(&checksum.to_le_bytes());
    out
}

/// Parses the bytes of a state file, rejecting anything that is not a
/// complete file written by [`encode`].
pub fn decode(bytes: &[u8]) -> Result<Stored, StorageError> {
    let found = bytes.len() as u64;
    if bytes.len() < MIN_LEN {
        return Err(StorageError::Truncated {
            expected: MIN_LEN as u64,
            found,
        });
    }
    let mut reader = Reader { bytes, pos: 0 };
    if reader.take(8)? != MAGIC {
        return Err(StorageError::BadMagic);
    }
    let version = u32::from_le_bytes(reader.array()?);
    if version != FORMAT_VERSION {
        return Err(StorageError::UnsupportedVersion(version));
    }
    let id = NodeId::new(reader.u64()?);
    let expected = reader.u64()?;
    if found < expected {
        return Err(StorageError::Truncated { expected, found });
    }
    if found > expected {
        return Err(StorageError::TrailingBytes { expected, found });
    }
    let (body, tail) = bytes.split_at(bytes.len() - 4);
    let stored_sum = u32::from_le_bytes(tail.try_into().expect("four bytes"));
    let computed = crc32c(body);
    if stored_sum != computed {
        return Err(StorageError::ChecksumMismatch {
            stored: stored_sum,
            computed,
        });
    }

    let mut reader = Reader {
        bytes: body,
        pos: HEADER_LEN,
    };
    let current_term = Term::new(reader.u64()?);
    let tag = reader.take(1)?[0];
    let raw_vote = reader.u64()?;
    let voted_for = match (tag, raw_vote) {
        (0, 0) => None,
        (1, id) => Some(NodeId::new(id)),
        _ => return Err(StorageError::Malformed("invalid vote tag")),
    };
    let count = reader.u64()?;
    let mut log = Vec::new();
    for _ in 0..count {
        let term = Term::new(reader.u64()?);
        let index = LogIndex::new(reader.u64()?);
        let len = usize::try_from(reader.u64()?)
            .map_err(|_| StorageError::Malformed("command length"))?;
        let command = reader.take(len)?.to_vec();
        log.push(LogEntry {
            term,
            index,
            command,
        });
    }
    if reader.pos != body.len() {
        return Err(StorageError::Malformed("bytes after the last entry"));
    }
    Ok(Stored {
        id,
        state: HardState {
            current_term,
            voted_for,
        },
        log,
    })
}

/// Reads fields in order, failing instead of reading past the end.
struct Reader<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], StorageError> {
        let end = self
            .pos
            .checked_add(len)
            .filter(|&end| end <= self.bytes.len())
            .ok_or(StorageError::Malformed("field runs past the end"))?;
        let field = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(field)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], StorageError> {
        Ok(self.take(N)?.try_into().expect("N bytes"))
    }

    fn u64(&mut self) -> Result<u64, StorageError> {
        Ok(u64::from_le_bytes(self.array()?))
    }
}

/// CRC-32C (Castagnoli), as used by iSCSI and ext4 metadata.
pub fn crc32c(bytes: &[u8]) -> u32 {
    let mut crc = !0u32;
    for &byte in bytes {
        crc = CRC_TABLE[((crc ^ u32::from(byte)) & 0xff) as usize] ^ (crc >> 8);
    }
    !crc
}

const CRC_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 == 1 {
                (crc >> 1) ^ 0x82F6_3B78
            } else {
                crc >> 1
            };
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> Stored {
        Stored {
            id: NodeId::new(3),
            state: HardState {
                current_term: Term::new(7),
                voted_for: Some(NodeId::new(2)),
            },
            log: vec![
                LogEntry {
                    term: Term::new(1),
                    index: LogIndex::new(1),
                    command: b"set x".to_vec(),
                },
                LogEntry {
                    term: Term::new(7),
                    index: LogIndex::new(2),
                    command: Vec::new(),
                },
            ],
        }
    }

    #[test]
    fn crc32c_matches_the_reference_check_value() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    }

    #[test]
    fn encoding_round_trips() {
        let stored = sample();
        assert_eq!(decode(&encode(&stored)).unwrap(), stored);
        let empty = Stored {
            id: NodeId::new(1),
            state: HardState::default(),
            log: Vec::new(),
        };
        assert_eq!(encode(&empty).len(), MIN_LEN);
        assert_eq!(decode(&encode(&empty)).unwrap(), empty);
    }

    #[test]
    fn every_truncation_is_rejected() {
        let bytes = encode(&sample());
        for len in 0..bytes.len() {
            assert!(
                matches!(decode(&bytes[..len]), Err(StorageError::Truncated { .. })),
                "prefix of {len} bytes"
            );
        }
    }

    #[test]
    fn every_single_bit_flip_is_rejected() {
        let bytes = encode(&sample());
        for i in 0..bytes.len() {
            for bit in 0..8 {
                let mut corrupt = bytes.clone();
                corrupt[i] ^= 1 << bit;
                assert!(decode(&corrupt).is_err(), "byte {i} bit {bit}");
            }
        }
    }

    #[test]
    fn a_vote_tag_must_match_its_value() {
        let mut stored = sample();
        stored.state.voted_for = None;
        let mut bytes = encode(&stored);
        // Give "no vote" a non-zero id and fix the checksum.
        bytes[HEADER_LEN + 9] = 5;
        let len = bytes.len();
        let sum = crc32c(&bytes[..len - 4]);
        bytes[len - 4..].copy_from_slice(&sum.to_le_bytes());
        assert!(matches!(
            decode(&bytes),
            Err(StorageError::Malformed("invalid vote tag"))
        ));
    }
}
