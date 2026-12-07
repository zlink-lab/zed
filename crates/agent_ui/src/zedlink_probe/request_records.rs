//! What became of requests a client may repeat.
//!
//! Requests that change something carry a request id. The bridge remembers the outcome under
//! that id: a client that lost the reply and repeats the request gets the first answer instead
//! of running it twice, and `request.status` can say what happened to it.
//!
//! Only the newest records are kept. Once the table is full, remembering a new request forgets
//! the oldest one. Refusing new requests instead would switch the bridge off for good after
//! enough of them, until Zed restarts. A forgotten request does not run again: clients never
//! resend on their own, and `request.status` reports it as unknown.

use std::collections::{HashMap, VecDeque};

/// Far more than a client repeats or asks about, small enough to never matter for memory.
const CAPACITY: usize = 1024;

pub(super) struct RequestRecords<V> {
    capacity: usize,
    records: HashMap<String, V>,
    /// Request ids in the order they were first remembered, oldest first.
    order: VecDeque<String>,
}

impl<V> Default for RequestRecords<V> {
    fn default() -> Self {
        Self::with_capacity(CAPACITY)
    }
}

impl<V> RequestRecords<V> {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            records: HashMap::new(),
            order: VecDeque::new(),
        }
    }

    pub(super) fn get(&self, request_id: &str) -> Option<&V> {
        self.records.get(request_id)
    }

    pub(super) fn get_mut(&mut self, request_id: &str) -> Option<&mut V> {
        self.records.get_mut(request_id)
    }

    /// Remembers the record of a request, replacing an earlier one with the same id. The newest
    /// record always stays: only older ones are forgotten to make room.
    pub(super) fn insert(&mut self, request_id: String, record: V) {
        if let Some(existing) = self.records.get_mut(&request_id) {
            *existing = record;
            return;
        }
        self.order.push_back(request_id.clone());
        self.records.insert(request_id, record);
        while self.records.len() > self.capacity {
            let Some(oldest) = self.order.pop_front() else {
                break;
            };
            self.records.remove(&oldest);
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.records.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remembers_requests_far_beyond_the_capacity() {
        let mut records = RequestRecords::default();
        for index in 0..CAPACITY * 4 {
            let request_id = format!("request-{index}");
            records.insert(request_id.clone(), index);
            assert_eq!(records.get(&request_id), Some(&index));
        }
        assert_eq!(records.len(), CAPACITY);
        assert_eq!(records.get("request-0"), None);
        let newest = CAPACITY * 4 - 1;
        assert_eq!(records.get(&format!("request-{newest}")), Some(&newest));
    }

    #[test]
    fn forgets_the_oldest_request_first() {
        let mut records = RequestRecords::with_capacity(2);
        records.insert("a".to_string(), 1);
        records.insert("b".to_string(), 2);
        records.insert("c".to_string(), 3);
        assert_eq!(records.get("a"), None);
        assert_eq!(records.get("b"), Some(&2));
        assert_eq!(records.get("c"), Some(&3));
    }

    #[test]
    fn replacing_a_record_keeps_its_place() {
        let mut records = RequestRecords::with_capacity(2);
        records.insert("a".to_string(), 1);
        records.insert("b".to_string(), 2);
        records.insert("a".to_string(), 10);
        assert_eq!(records.len(), 2);
        records.insert("c".to_string(), 3);
        assert_eq!(records.get("a"), None);
        assert_eq!(records.get("b"), Some(&2));
        assert_eq!(records.get("c"), Some(&3));
    }

    #[test]
    fn updates_a_remembered_record_in_place() {
        let mut records = RequestRecords::with_capacity(4);
        records.insert("a".to_string(), 1);
        if let Some(record) = records.get_mut("a") {
            *record = 5;
        }
        assert_eq!(records.get("a"), Some(&5));
        assert_eq!(records.get_mut("missing"), None);
    }
}
