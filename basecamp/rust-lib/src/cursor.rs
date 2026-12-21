//! Hub-held cursors: caret state anchored in the CRDT, not at an index.
//!
//! A cursor remembers the id of the character immediately LEFT of the caret
//! (`after`, None = document start). Every operation re-derives the current
//! visible position from that anchor at call time, under the space lock —
//! so concurrent remote edits shift the caret with its neighborhood, and a
//! `cursor_insert` always lands relative to what the user last touched
//! (advancing the anchor onto its own last typed character gives typing-run
//! continuity across interleaved remote traffic).
//!
//! All mutations go through the seq's public authoring methods
//! (`insert_batch`/`remove_batch`): what they author is published as the
//! index-based document API's is, by the next diff against the network.

use hashseq::{HashSeq, Id};

pub(crate) struct HubCursor {
    pub obj: Id,
    /// Id of the character the caret sits after; None = document start.
    after: Option<Id>,
    /// Fallback when the anchor character has been removed remotely: the
    /// caret re-anchors at this position, clamped to the document.
    last_pos: usize,
}

impl HubCursor {
    pub(crate) fn at(seq: &HashSeq, obj: Id, idx: usize) -> Result<Self, String> {
        let len = seq.len();
        if idx > len {
            return Err(format!("idx {idx} out of range (len {len})"));
        }
        Ok(Self {
            obj,
            after: if idx == 0 { None } else { seq.id_at(idx - 1) },
            last_pos: idx,
        })
    }

    /// Current caret position, re-derived from the anchor. A removed anchor
    /// heals to `last_pos` (clamped) and re-anchors there.
    pub(crate) fn pos(&mut self, seq: &HashSeq) -> usize {
        let healed = match self.after {
            None => 0,
            Some(ref id) => match seq.position_of(id) {
                Some(p) => {
                    self.last_pos = p + 1;
                    return p + 1;
                }
                None => self.last_pos.min(seq.len()),
            },
        };
        self.re_anchor(seq, healed);
        healed
    }

    fn re_anchor(&mut self, seq: &HashSeq, idx: usize) {
        self.after = if idx == 0 { None } else { seq.id_at(idx - 1) };
        self.last_pos = idx;
    }

    pub(crate) fn move_to(&mut self, seq: &HashSeq, idx: usize) -> Result<(), String> {
        let len = seq.len();
        if idx > len {
            return Err(format!("idx {idx} out of range (len {len})"));
        }
        self.re_anchor(seq, idx);
        Ok(())
    }

    /// Insert at the caret; the caret advances past the inserted text (its
    /// anchor becomes the last inserted character, chaining the next insert
    /// as a continuation of this typing run).
    pub(crate) fn insert(&mut self, seq: &mut HashSeq, text: &str) {
        let count = text.chars().count();
        if count == 0 {
            return;
        }
        let p = self.pos(seq);
        seq.insert_batch(p, text.chars());
        // Under the space lock nothing interleaves: our last char is at
        // p + count - 1 right now.
        self.re_anchor(seq, p + count);
    }

    /// Backspace: remove up to `n` characters left of the caret.
    pub(crate) fn backspace(&mut self, seq: &mut HashSeq, n: usize) {
        let p = self.pos(seq);
        let k = n.min(p);
        if k == 0 {
            return;
        }
        seq.remove_batch(p - k, k);
        self.re_anchor(seq, p - k);
    }

    /// Forward delete: remove up to `n` characters right of the caret. The
    /// anchor (left of the caret) is untouched.
    pub(crate) fn delete(&mut self, seq: &mut HashSeq, n: usize) {
        let p = self.pos(seq);
        let k = n.min(seq.len() - p);
        if k == 0 {
            return;
        }
        seq.remove_batch(p, k);
        self.last_pos = p;
    }
}
