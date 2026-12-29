//! nool delta files: the op-difference between two stores, written to a file
//! that the *first* store can apply to reach the converged (union) state.
//!
//! Container layout:
//!
//!   b"nooldelta7\n" ‖ 0xDC delta message (encoding::encode_delta, to EOF)
//!
//! Ops ride as the standard delta wire frames, addressed by (kind, origin),
//! with every value artifact they name (registry values holding object ids)
//! — without those a receiver could store a put but never resolve it. Apply
//! is idempotent: already-known ops deliver zero.

use hashseq::encoding::{Delta, decode_delta, encode_delta};
use hashseq::{HashSeq, Id};
use hashseq::hashweb::DeltaGroup;

pub const MAGIC: &[u8] = b"nooldelta7\n";
/// Earlier formats: before the id change (see `main::SIDECAR_MAGIC`), with
/// the artifacts in the container instead of the delta, with removes of a set
/// of targets, before bundles, and with removes in the order of typing.
const OLD_MAGICS: [&[u8]; 6] =
    [b"nooldelta1\n", b"nooldelta2\n", b"nooldelta3\n", b"nooldelta4\n", b"nooldelta5\n", b"nooldelta6\n"];

/// Delta groups (`HashWeb::deltas_for`) and the artifacts they name
/// (`HashWeb::artifacts_named`) as a delta file.
pub fn encode_file<'a>(
    seq_of: impl Fn(&Id) -> Option<&'a HashSeq>,
    artifacts: &[&[u8]],
    groups: &[DeltaGroup],
) -> Vec<u8> {
    let mut buf = MAGIC.to_vec();
    buf.extend_from_slice(&encode_delta(seq_of, artifacts, groups));
    buf
}

pub fn parse_file(bytes: &[u8]) -> Result<Delta<'_>, String> {
    if OLD_MAGICS.iter().any(|m| bytes.starts_with(m)) {
        return Err("written by an older nool — make it again with this one".into());
    }
    let msg = bytes
        .strip_prefix(MAGIC)
        .ok_or("not a nool delta file (bad magic)")?;
    decode_delta(msg).map_err(|e| format!("{e:?}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use hashseq::encoding::encode_varint;
    use hashseq::value::{KIND_SEQ, object_id};
    use hashseq::{HashNode, HashWeb};

    #[test]
    fn delta_file_roundtrips_and_applies_idempotently() {
        let origin = Id([9u8; 32]);
        let mut a = HashSeq::new(origin);
        a.insert_batch(0, "base\n".chars());
        let mut b = a.clone();
        b.insert_batch(4, " camp".chars());

        // Ops b has that a lacks, shipped as a delta file.
        let missing: Vec<HashNode> = b
            .all_nodes()
            .into_iter()
            .filter(|(id, _)| !a.contains_node(id))
            .map(|(_, n)| n)
            .collect();
        assert!(!missing.is_empty());
        let file = encode_file(|_| Some(&b), &[], &[(KIND_SEQ, origin, missing)]);

        // Typed text rides as one run and comes back as its nodes.
        let delta = parse_file(&file).unwrap();
        assert!(delta.artifacts.is_empty());
        assert_eq!(delta.groups.len(), 1);
        let (kind, from, _) = &delta.groups[0];
        assert_eq!((*kind, *from), (KIND_SEQ, origin));

        // Apply through a temp web wrapping a's state.
        let mut web = HashWeb::new();
        let obj = web.create_seq(origin);
        assert_eq!(obj, object_id(KIND_SEQ, &origin));
        for (id, node) in a.all_nodes() {
            let _ = web.apply_to_with_id(obj, id, node);
        }
        assert_eq!(delta.apply(&mut web), Ok(5));
        assert_eq!(
            web.seq(&obj).unwrap().iter().collect::<String>(),
            "base camp\n"
        );
        // Replay: nothing new.
        assert_eq!(delta.apply(&mut web), Ok(0));
    }

    #[test]
    fn broken_and_older_files_are_refused() {
        // A huge count must not size an allocation, nor a huge length overflow.
        for (n, len) in [(1usize << 60, 0usize), (1, usize::MAX - 1)] {
            let mut file = MAGIC.to_vec();
            file.push(hashseq::encoding::DELTA_TAG);
            encode_varint(n, &mut file);
            encode_varint(len, &mut file);
            assert_eq!(parse_file(&file).unwrap_err(), "UnexpectedEof");
        }
        for old in OLD_MAGICS {
            assert!(parse_file(old).unwrap_err().contains("older nool"));
        }
    }
}
