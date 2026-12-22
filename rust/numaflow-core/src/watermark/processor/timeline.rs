//! OffsetTimeline is to store the watermark and offset records. It will always be sorted by watermark
//! from highest to lowest. The timeline will be used to determine the event time for the input offset.
//! Each processor will use this timeline to store the watermark and offset records per input partition.

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::fmt;

use tracing::{debug, error};

use crate::watermark::wmb::WMB;

/// OffsetTimeline is to store the watermark to the offset records. Our list is sorted by event time
/// from highest to lowest.
pub(crate) struct OffsetTimeline {
    /// [WMB]s stored from highest to lowest, by watermark and by offset, for fetching the appropriate
    /// WM based on the input offset. A [WMB] is kept until every offset that needs it has been read,
    /// see [Self::prune]. Otherwise the offsets of a backlog would be older than the whole timeline
    /// and have no watermark.
    watermarks: VecDeque<WMB>, // no need to use BTreeSet since it is already sorted
    /// Max number of entries, so that a backlog which keeps growing cannot use unbounded memory.
    /// See [Self::thin_out].
    capacity: usize,
}

impl OffsetTimeline {
    pub(crate) fn new(capacity: usize) -> Self {
        OffsetTimeline {
            watermarks: VecDeque::new(),
            capacity,
        }
    }

    /// Put inserts the WMB into list. It ensures that the list will remain sorted after the insert.
    pub(crate) fn put(&mut self, node: WMB) {
        let Some(element_node) = self.watermarks.front_mut() else {
            self.watermarks.push_front(node);
            return;
        };

        // Different cases:
        // 1. Watermark is the same but the offset is larger - valid case, since data is moving forward we should store the larger offset
        // 2. Watermark is the same but the offset is smaller - valid case, because of race conditions in the previous processor, we can ignore
        // 3. Watermark is larger and the offset is larger - valid case, data is moving forward we should store the larger offset and watermark
        // 4. Watermark is larger but the offset is smaller - invalid case, watermark is monotonically increasing for offset
        // 5. Watermark is smaller - invalid case, watermark is monotonically increasing per partition and per processor
        // 6. Watermark is greater but the offset is the same - valid case, we use same ctrl message to update the watermark, store the new watermark
        match (
            node.watermark.cmp(&element_node.watermark),
            node.offset.cmp(&element_node.offset),
        ) {
            (Ordering::Equal, Ordering::Greater) => {
                // The oldest entry of a watermark serves the lookups and the newest one is the head,
                // so the ones in between are not needed.
                if self
                    .watermarks
                    .get(1)
                    .is_some_and(|w| w.watermark == node.watermark)
                {
                    self.watermarks.pop_front();
                }
                self.watermarks.push_front(node);
            }
            (Ordering::Equal, _) => {
                debug!(
                    "Watermark the same but input offset smaller than the existing offset - skipping"
                );
            }
            (Ordering::Greater, Ordering::Greater) => {
                self.watermarks.push_front(node);
            }
            (Ordering::Greater, Ordering::Less) => {
                error!("The new input offset should never be smaller than the existing offset");
            }
            (Ordering::Less, _) => {
                debug!(
                    "Watermark should not regress, current: {:?}, new: {:?}",
                    element_node, node
                );
            }
            (Ordering::Greater, Ordering::Equal) => {
                debug!(?node, "Idle Watermark detected");
                element_node.watermark = node.watermark;
            }
        }

        if self.watermarks.len() > self.capacity {
            self.thin_out();
        }
    }

    /// Drops every other entry, except the head and the oldest one. An offset whose entry is dropped
    /// falls back to an older one, so its watermark can only get lower, which is always safe.
    /// Dropping the oldest entries instead would leave the offsets being read without a watermark.
    fn thin_out(&mut self) {
        let last = self.watermarks.len().saturating_sub(1);
        let mut index = 0;
        self.watermarks.retain(|_| {
            let keep = index % 2 == 0 || index == last;
            index += 1;
            keep
        });
    }

    /// Drops the entries that are only needed by offsets up to `ack_floor`, which are all acked and
    /// will not be read again. The newest entry at or below `ack_floor` is kept, because it is the
    /// one that the next offsets need.
    pub(crate) fn prune(&mut self, ack_floor: i64) {
        let oldest_needed = self.watermarks.partition_point(|w| w.offset > ack_floor);
        self.watermarks.truncate(oldest_needed + 1);
    }

    /// Keeps only the newest `len` entries.
    pub(crate) fn truncate(&mut self, len: usize) {
        self.watermarks.truncate(len);
    }

    /// GetHeadOffset returns the offset of the head WMB.
    pub(crate) fn get_head_offset(&self) -> i64 {
        self.watermarks.front().map_or(-1, |w| w.offset)
    }

    /// GetHeadWatermark returns the watermark of the head WMB.
    pub(crate) fn get_head_watermark(&self) -> i64 {
        self.watermarks.front().map_or(-1, |w| w.watermark)
    }

    /// GetHeadWMB returns the head WMB.
    pub(crate) fn get_head_wmb(&self) -> Option<WMB> {
        self.watermarks.front().copied()
    }

    /// GetEventTime returns the event time of the nearest WMB that has an offset less than the input offset.
    pub(crate) fn get_event_time(&self, input_offset: i64) -> i64 {
        // The reader of a backlog looks for the oldest entries, so do not scan from the head.
        let index = self
            .watermarks
            .partition_point(|w| w.offset >= input_offset);
        self.watermarks.get(index).map_or(-1, |w| w.watermark)
    }

    /// Returns the entries in the timeline, from highest to lowest watermark.
    pub(crate) fn entries(&self) -> &VecDeque<WMB> {
        &self.watermarks
    }
}

impl fmt::Debug for OffsetTimeline {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "OffsetTimeline {{ capacity: {}, watermarks: {:?} }}",
            self.capacity, self.watermarks
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::watermark::wmb::WMB;

    #[tokio::test]
    async fn test_put_offsets_in_order() {
        let mut timeline = OffsetTimeline::new(10);
        let wmb1 = WMB {
            watermark: 100,
            offset: 1,
            idle: false,
            partition: 0,
            processor_count: None,
        };
        let wmb2 = WMB {
            watermark: 200,
            offset: 2,
            idle: false,
            partition: 0,
            processor_count: None,
        };
        let wmb3 = WMB {
            watermark: 250,
            offset: 3,
            idle: false,
            partition: 0,
            processor_count: None,
        };
        let wmb4 = WMB {
            watermark: 250,
            offset: 4,
            idle: false,
            partition: 0,
            processor_count: None,
        };
        let wmb5 = WMB {
            watermark: 300,
            offset: 5,
            idle: false,
            partition: 0,
            processor_count: None,
        };

        timeline.put(wmb1);
        timeline.put(wmb2);
        timeline.put(wmb3);
        timeline.put(wmb4);
        timeline.put(wmb5);

        let head_offset = timeline.get_head_offset();
        assert_eq!(head_offset, 5);

        let head_watermark = timeline.get_head_watermark();
        assert_eq!(head_watermark, 300);

        let head_wmb = timeline.get_head_wmb();
        assert!(head_wmb.is_some());
        assert_eq!(head_wmb.expect("failed to acquire lock").watermark, 300);

        let event_time = timeline.get_event_time(3);
        assert_eq!(event_time, 200);
    }

    #[tokio::test]
    async fn test_put_out_of_order_offsets() {
        let mut timeline = OffsetTimeline::new(10);
        let wmb1 = WMB {
            watermark: 50,
            offset: 62,
            idle: false,
            partition: 0,
            processor_count: None,
        };
        let wmb2 = WMB {
            watermark: 100,
            offset: 65,
            idle: false,
            partition: 0,
            processor_count: None,
        };
        let wmb3 = WMB {
            watermark: 200,
            offset: 63, // out of order should not be considered
            idle: false,
            partition: 0,
            processor_count: None,
        };
        let wmb4 = WMB {
            watermark: 250,
            offset: 70,
            idle: false,
            partition: 0,
            processor_count: None,
        };
        let wmb5 = WMB {
            watermark: 250,
            offset: 80,
            idle: false,
            partition: 0,
            processor_count: None,
        };
        let wmb6 = WMB {
            watermark: 300,
            offset: 86,
            idle: false,
            partition: 0,
            processor_count: None,
        };

        timeline.put(wmb1);
        timeline.put(wmb2);
        timeline.put(wmb3);
        timeline.put(wmb4);
        timeline.put(wmb5);
        timeline.put(wmb6);

        let head_offset = timeline.get_head_offset();
        assert_eq!(head_offset, 86);

        let head_watermark = timeline.get_head_watermark();
        assert_eq!(head_watermark, 300);

        let head_wmb = timeline.get_head_wmb();
        assert!(head_wmb.is_some());
        assert_eq!(head_wmb.expect("failed to acquire lock").watermark, 300);

        let event_time = timeline.get_event_time(65);
        assert_eq!(event_time, 50);
    }

    #[tokio::test]
    async fn test_put_same_watermark_different_offset() {
        let mut timeline = OffsetTimeline::new(10);
        let wmb1 = WMB {
            watermark: 100,
            offset: 1,
            idle: false,
            partition: 0,
            processor_count: None,
        };
        let wmb2 = WMB {
            watermark: 100,
            offset: 2,
            idle: false,
            partition: 0,
            processor_count: None,
        };
        let wmb3 = WMB {
            watermark: 100,
            offset: 3,
            idle: false,
            partition: 0,
            processor_count: None,
        };
        let wmb4 = WMB {
            watermark: 100,
            offset: 4,
            idle: false,
            partition: 0,
            processor_count: None,
        };
        let wmb5 = WMB {
            watermark: 100,
            offset: 5,
            idle: false,
            partition: 0,
            processor_count: None,
        };

        timeline.put(wmb1);
        timeline.put(wmb2);
        timeline.put(wmb3);
        timeline.put(wmb4);
        timeline.put(wmb5);

        // should only consider the largest offset
        let head_offset = timeline.get_head_offset();
        assert_eq!(head_offset, 5);

        let head_watermark = timeline.get_head_watermark();
        assert_eq!(head_watermark, 100);

        let head_wmb = timeline.get_head_wmb();
        assert!(head_wmb.is_some());
        assert_eq!(head_wmb.expect("failed to acquire lock").watermark, 100);

        // only one entry, so should return -1
        let event_time = timeline.get_event_time(5);
        assert_eq!(event_time, 100);
    }

    #[tokio::test]
    async fn test_put_idle_cases() {
        let mut timeline = OffsetTimeline::new(10);
        let wmb1 = WMB {
            watermark: 100,
            offset: 1,
            idle: false,
            partition: 0,
            processor_count: None,
        };
        let wmb2 = WMB {
            watermark: 200,
            offset: 2,
            idle: false,
            partition: 1,
            processor_count: None,
        };
        let wmb3 = WMB {
            watermark: 150,
            offset: 3,
            idle: true,
            partition: 0,
            processor_count: None,
        };

        timeline.put(wmb1);
        timeline.put(wmb2);
        timeline.put(wmb3); // should be ignored since the watermark is smaller than the head

        let head_offset = timeline.get_head_offset();
        assert_eq!(head_offset, 2);

        let head_watermark = timeline.get_head_watermark();
        assert_eq!(head_watermark, 200);

        // valid idle watermark
        let idle_wmb = WMB {
            watermark: 250,
            offset: 4,
            idle: true,
            partition: 0,
            processor_count: None,
        };

        timeline.put(idle_wmb);
        let head_offset = timeline.get_head_offset();
        assert_eq!(head_offset, 4);

        let head_watermark = timeline.get_head_watermark();
        assert_eq!(head_watermark, 250);

        // same watermark but different offset (larger should be stored)
        let idle_wmb = WMB {
            watermark: 250,
            offset: 5,
            idle: true,
            partition: 0,
            processor_count: None,
        };

        timeline.put(idle_wmb);
        let head_offset = timeline.get_head_offset();
        assert_eq!(head_offset, 5);

        let head_watermark = timeline.get_head_watermark();
        assert_eq!(head_watermark, 250);
    }

    fn wmb(watermark: i64, offset: i64) -> WMB {
        WMB {
            watermark,
            offset,
            idle: false,
            partition: 0,
            processor_count: None,
        }
    }

    /// get_event_time when the input offset is smaller than every entry's offset.
    /// No WMB satisfies `w.offset < input_offset`, so the result should be -1.
    #[tokio::test]
    async fn test_get_event_time_offset_smaller_than_all_entries() {
        let mut timeline = OffsetTimeline::new(10);
        timeline.put(wmb(100, 10));
        timeline.put(wmb(200, 20));
        timeline.put(wmb(300, 30));

        assert_eq!(timeline.get_event_time(5), -1);
        assert_eq!(timeline.get_event_time(10), -1);
    }

    /// get_event_time when the input offset is larger than every entry's offset.
    /// The first entry checked (the head, which has the highest watermark) satisfies
    /// `w.offset < input_offset`, so it returns the highest watermark.
    #[tokio::test]
    async fn test_get_event_time_offset_larger_than_all_entries() {
        let mut timeline = OffsetTimeline::new(10);
        timeline.put(wmb(100, 10));
        timeline.put(wmb(200, 20));
        timeline.put(wmb(300, 30));

        // offset=50 is larger than every entry. The iterator finds the head (offset=30)
        // first since the deque is sorted highest-to-lowest, returning watermark=300.
        assert_eq!(timeline.get_event_time(50), 300);
    }

    /// Watermark regression: inserting a WMB with a watermark smaller
    /// than the head should be silently ignored. The timeline remains unchanged.
    #[tokio::test]
    async fn test_watermark_regression_ignored() {
        let mut timeline = OffsetTimeline::new(10);
        timeline.put(wmb(100, 5));
        timeline.put(wmb(200, 10));

        // Try inserting a WMB with a lower watermark — case 5 (Less, _).
        timeline.put(wmb(150, 15));

        // Head should still be the previous head, unchanged.
        assert_eq!(timeline.get_head_watermark(), 200);
        assert_eq!(timeline.get_head_offset(), 10);

        // The regressed entry should not appear anywhere in the timeline.
        // get_event_time(16) should find offset=10 first (the head), returning 200.
        assert_eq!(timeline.get_event_time(16), 200);
    }

    /// Same watermark, smaller offset: the new WMB should be skipped.
    /// The head remains the entry with the larger offset.
    #[tokio::test]
    async fn test_same_watermark_smaller_offset_skipped() {
        let mut timeline = OffsetTimeline::new(10);
        timeline.put(wmb(100, 5));
        timeline.put(wmb(200, 10));

        // Same watermark as head (200), but smaller offset (7) — case (Equal, Less).
        timeline.put(wmb(200, 7));

        // Head should be unchanged.
        assert_eq!(timeline.get_head_watermark(), 200);
        assert_eq!(timeline.get_head_offset(), 10);

        // Also verify equal offset is skipped — case (Equal, Equal).
        timeline.put(wmb(200, 10));
        assert_eq!(timeline.get_head_offset(), 10);

        // The deque should not have grown beyond the original insertions.
        assert_eq!(timeline.entries().len(), 2);
    }

    /// Greater watermark, equal offset: the head WMB's watermark is
    /// mutated in-place without adding a new entry to the deque.
    #[tokio::test]
    async fn test_greater_watermark_equal_offset_in_place_mutation() {
        let mut timeline = OffsetTimeline::new(10);
        timeline.put(wmb(100, 5));
        timeline.put(wmb(200, 10));

        let len_before = timeline.entries().len();

        // Greater watermark (250), same offset (10) — case (Greater, Equal).
        // This should mutate the head's watermark in-place.
        timeline.put(WMB {
            watermark: 250,
            offset: 10,
            idle: false,
            partition: 0,
            processor_count: None,
        });

        // Watermark should be updated.
        assert_eq!(timeline.get_head_watermark(), 250);
        // Offset should remain the same.
        assert_eq!(timeline.get_head_offset(), 10);
        // Deque length should NOT have increased (in-place mutation, no push_front).
        assert_eq!(timeline.entries().len(), len_before);
    }

    /// The entries of a backlog are kept until they are pruned, so the oldest offset still finds its
    /// own watermark.
    #[test]
    fn test_backlog_is_kept_until_pruned() {
        let mut timeline = OffsetTimeline::new(1000);
        for i in 1..=500 {
            timeline.put(wmb(i * 100, i * 10));
        }
        assert_eq!(timeline.entries().len(), 500);
        assert_eq!(timeline.get_event_time(11), 100);

        timeline.prune(2005);
        // 2000 is the newest entry at or below the floor, 2006 is the next offset to be read
        assert_eq!(timeline.entries().len(), 301);
        assert_eq!(timeline.get_event_time(2006), 20_000);
        assert_eq!(timeline.get_event_time(5001), 50_000);
    }

    /// Pruning must not change the watermark of any offset that can still be read.
    #[test]
    fn test_prune_keeps_the_watermark_of_unread_offsets() {
        for ack_floor in -1..=60 {
            let mut timeline = OffsetTimeline::new(100);
            for i in 1..=5 {
                timeline.put(wmb(i * 100, i * 10));
            }
            let read = |timeline: &OffsetTimeline| -> Vec<i64> {
                (ack_floor + 1..=70)
                    .map(|offset| timeline.get_event_time(offset))
                    .collect()
            };
            let before = read(&timeline);
            timeline.prune(ack_floor);
            assert_eq!(read(&timeline), before, "ack floor {ack_floor}");
            assert_eq!(timeline.get_head_offset(), 50, "the head is always kept");
        }
    }

    /// Entries repeating a watermark are merged without changing any lookup, and the head is still
    /// the last entry.
    #[test]
    fn test_same_watermark_entries_are_merged() {
        let mut timeline = OffsetTimeline::new(100);
        timeline.put(wmb(100, 5));
        for offset in 10..=50 {
            timeline.put(wmb(200, offset));
        }
        timeline.put(WMB {
            idle: true,
            ..wmb(200, 51)
        });

        assert_eq!(timeline.entries().len(), 3);
        assert_eq!(timeline.get_event_time(10), 100);
        assert_eq!(timeline.get_event_time(11), 200);
        assert_eq!(timeline.get_event_time(60), 200);
        assert_eq!(
            timeline.get_head_wmb(),
            Some(WMB {
                idle: true,
                ..wmb(200, 51)
            })
        );
    }

    /// When the timeline is full, a lookup may return an older watermark but never a newer one, and
    /// the oldest offset still has one.
    #[test]
    fn test_full_timeline_never_returns_a_higher_watermark() {
        let mut timeline = OffsetTimeline::new(16);
        for i in 1..=1000 {
            timeline.put(wmb(i * 100, i * 10));
            assert!(timeline.entries().len() <= 16);
            assert_eq!(timeline.get_head_offset(), i * 10);
        }

        assert_eq!(timeline.get_event_time(11), 100);
        for offset in 11..=10_010 {
            let exact = (offset - 1) / 10 * 100;
            let watermark = timeline.get_event_time(offset);
            assert!((100..=exact).contains(&watermark), "offset {offset}");
        }
    }
}
