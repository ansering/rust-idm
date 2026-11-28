use serde::{Deserialize, Serialize};

/// A resumable range with absolute, zero-based byte offsets.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Segment {
    pub index: u32,
    pub start_byte: u64,
    /// Inclusive end, matching HTTP Range semantics.
    pub end_byte: u64,
    /// Next byte to write. Starts at start_byte and advances to end_byte + 1.
    pub current_byte: u64,
    pub status: SegmentStatus,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SegmentStatus {
    Pending,
    Downloading,
    Paused,
    Completed,
    Failed,
}

impl Segment {
    pub(crate) fn new(index: usize, start_byte: u64, end_byte: u64) -> Self {
        Self {
            index: index as u32,
            start_byte,
            current_byte: start_byte,
            end_byte,
            status: SegmentStatus::Pending,
        }
    }

    pub fn remaining(&self) -> u64 {
        self.end_byte
            .saturating_add(1)
            .saturating_sub(self.current_byte)
    }
}

pub(crate) fn initial(
    total: Option<u64>,
    ranged: bool,
    connections: usize,
    minimum: u64,
) -> Vec<Segment> {
    let Some(size) = total else {
        return vec![Segment::new(0, 0, u64::MAX)];
    };
    if size == 0 {
        return Vec::new();
    }
    let count = if ranged && size > minimum.saturating_mul(2) {
        (size / minimum).min(connections as u64)
    } else {
        1
    };
    let width = size / count;
    let extra = size % count;
    let mut start = 0;
    (0..count)
        .map(|i| {
            let next = start + width + u64::from(i < extra);
            let segment = Segment::new(i as usize, start, next - 1);
            start = next;
            segment
        })
        .collect()
}

/// Called only by the writer, between chunk commits.
pub(crate) fn take_work(segments: &mut Vec<Segment>, minimum: u64, split: bool) -> Option<usize> {
    if let Some(i) = segments
        .iter()
        .position(|s| s.status == SegmentStatus::Pending)
    {
        return Some(i);
    }
    if !split {
        return None;
    }
    let index = segments.len();
    let donor = segments
        .iter_mut()
        .filter(|s| s.status == SegmentStatus::Downloading && s.remaining() / 2 >= minimum)
        .max_by_key(|s| s.remaining())?;
    let midpoint = donor.current_byte + donor.remaining() / 2;
    let stolen = Segment::new(index, midpoint, donor.end_byte);
    donor.end_byte = midpoint - 1;
    segments.push(stolen);
    Some(index)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splitting_uses_the_unwritten_tail_only() {
        let mut segments = vec![Segment::new(0, 0, 999)];
        segments[0].current_byte = 600;
        segments[0].status = SegmentStatus::Downloading;
        assert_eq!(take_work(&mut segments, 200, true), Some(1));
        assert_eq!((segments[0].current_byte, segments[0].end_byte), (600, 799));
        assert_eq!((segments[1].current_byte, segments[1].end_byte), (800, 999));
        segments[1].status = SegmentStatus::Downloading;
        assert_eq!(take_work(&mut segments, 200, true), None);
    }

    #[test]
    fn initial_segments_respect_size_and_connection_limits() {
        assert_eq!(initial(Some(512), true, 8, 256).len(), 1);
        let parts = initial(Some(1300), true, 32, 256);
        assert_eq!(parts.len(), 5);
        assert!(parts.iter().all(|s| s.remaining() >= 256));
        assert_eq!(initial(Some(1300), true, 2, 256).len(), 2);
        assert_eq!(initial(None, false, 8, 256).len(), 1);
    }
}
