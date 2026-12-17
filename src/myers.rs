//! Match sequences with error tolerance using [Myers' dynamic programming algorithm](https://dl.acm.org/doi/10.1145/316542.316550), with the Rust Bio implementation.

use bio::pattern_matching::myers::{long, Myers};
use itertools::Itertools;

/// Myers (from the Rust Bio crate) can either be short or long, with different implementation.
/// Wrap both `Myers<u64>` and `long::Myers<u64>`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum VarMyers {
    Short(Myers<u64>, usize),
    Long(long::Myers<u64>, usize),
}

impl VarMyers {
    /// Create a new VarMyers, selecting which enum branch based on the length of the sequence.
    pub fn new(seq: &[u8]) -> Self {
        if seq.len() <= 64 {
            VarMyers::Short(Myers::<u64>::new(seq), seq.len())
        } else {
            VarMyers::Long(long::Myers::<u64>::new(seq), seq.len())
        }
    }

    /// Find all matches within a target sequence, below a given edit distance.
    pub fn find_all_end(&self, seq: &[u8], edit_dist: usize) -> Vec<(usize, usize)> {
        match self {
            VarMyers::Short(s, _) => s
                .find_all_end(seq, edit_dist as u8)
                .map(|(e, d)| (e, d as usize))
                .collect_vec(),
            VarMyers::Long(l, _) => l.find_all_end(seq, edit_dist as usize).collect_vec(),
        }
    }

    pub fn len(&self) -> usize {
        match self {
            VarMyers::Short(_, n) => *n,
            VarMyers::Long(_, n) => *n,
        }
    }

    fn find_start_at(&self, seq: &[u8], end: usize, edit_dist: usize) -> usize {
        let window_start = end.saturating_sub(self.len() + edit_dist);

        let window = &seq[window_start..end];
        let last = window.len() - 1;

        let start = match self {
            VarMyers::Short(myers, _) => {
                let mut myers = myers.clone();
                let mut matches = myers.find_all_lazy(window, edit_dist as u8);
                matches.by_ref().for_each(drop);
                matches.hit_at(last).map(|(start, _)| start)
            }
            VarMyers::Long(myers, _) => {
                let mut myers = myers.clone();
                let mut matches = myers.find_all_lazy(window, edit_dist);
                matches.by_ref().for_each(drop);
                matches.hit_at(last).map(|(start, _)| start)
            }
        };

        // the end came from a successful search, so this should always succeed
        window_start + start.expect("couldn't trace back a Myers hit?!")
    }

    /// Find all disjoint matches within a target sequence, below a given edit distance.
    pub fn find_all_disjoint(&self, seq: &[u8], edit_dist: usize) -> Vec<(usize, usize, usize)> {
        // bio clamps the distance to pattern length
        let m = self.len();
        let k = edit_dist.min(m);

        let mut matches = self.find_all_end(seq, edit_dist);

        matches.sort_by_key(|(_, dist)| *dist);

        let (min_len, max_len) = (m - k, m + k);

        let mut best: Vec<(usize, usize, usize)> = vec![];

        for (end, dist) in &matches {
            let mut start: Option<usize> = None;

            if best.iter().any(|(kept_start, kept_end, _)| {
                if *end <= *kept_start {
                    // candidate finishes before the kept match begins; disjoint
                    return false;
                }

                if end.saturating_sub(min_len) < *kept_end {
                    // even the latest possible start is inside the kept match; overlapping
                    return true;
                }

                if end.saturating_sub(max_len) >= *kept_end {
                    // even the earliest possible start is after the kept match: disjoint
                    return false;
                }

                // can't tell from the bounds; trace back (at most one per candidate)
                let start = *start.get_or_insert_with(|| self.find_start_at(seq, *end, *dist));

                if start < *kept_end {
                    return true;
                }

                false
            }) {
                // collides with something; skip
                continue;
            }

            let start = start.unwrap_or_else(|| self.find_start_at(seq, *end, *dist));
            best.push((start, *end, *dist));
        }

        best
    }
}
