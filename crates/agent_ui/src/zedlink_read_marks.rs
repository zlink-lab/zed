//! ZedLink: keeps the sidebar's unread dots and the phone's read marks in step.
//!
//! The sidebar publishes which threads carry an unread dot; the bridge reports that per
//! thread (`desktop_unread`) so the gateway can mark a thread read on the phone once it is
//! looked at in Zed. A thread read on the phone (`thread.mark_read`) is recorded here and
//! every sidebar drops its dot.

use collections::{HashMap, HashSet};
use gpui::{App, EntityId, Global};

use crate::ThreadId;

const MAX_PHONE_READS: usize = 256;

#[derive(Default)]
pub struct ZedlinkReadMarks {
    /// Sidebar entity → threads with an unread dot in that sidebar.
    unread: HashMap<EntityId, HashSet<ThreadId>>,
    /// Threads read on the phone → sequence of that read.
    phone_reads: HashMap<ThreadId, u64>,
    sequence: u64,
}

impl Global for ZedlinkReadMarks {}

impl ZedlinkReadMarks {
    /// Called by a sidebar after it rebuilt its dots.
    pub fn publish_unread<'a>(
        sidebar: EntityId,
        threads: impl IntoIterator<Item = &'a ThreadId>,
        cx: &mut App,
    ) {
        let threads = threads.into_iter().copied().collect::<HashSet<_>>();
        let unchanged = cx.try_global::<Self>().map_or(threads.is_empty(), |marks| {
            marks
                .unread
                .get(&sidebar)
                .map_or(threads.is_empty(), |known| *known == threads)
        });
        if unchanged {
            return;
        }
        let marks = cx.default_global::<Self>();
        if threads.is_empty() {
            marks.unread.remove(&sidebar);
        } else {
            marks.unread.insert(sidebar, threads);
        }
    }

    pub fn forget_sidebar(sidebar: EntityId, cx: &mut App) {
        if cx
            .try_global::<Self>()
            .is_some_and(|marks| marks.unread.contains_key(&sidebar))
        {
            cx.global_mut::<Self>().unread.remove(&sidebar);
        }
    }

    pub fn is_unread(thread: &ThreadId, cx: &App) -> bool {
        cx.try_global::<Self>().is_some_and(|marks| {
            marks
                .unread
                .values()
                .any(|threads| threads.contains(thread))
        })
    }

    /// The phone read the thread: sidebars drop its dot.
    pub fn read_on_phone(thread: ThreadId, cx: &mut App) {
        let marks = cx.default_global::<Self>();
        marks.sequence += 1;
        let sequence = marks.sequence;
        marks.phone_reads.insert(thread, sequence);
        if marks.phone_reads.len() > MAX_PHONE_READS {
            let floor = sequence.saturating_sub(MAX_PHONE_READS as u64);
            marks.phone_reads.retain(|_, read| *read > floor);
        }
    }

    pub fn sequence(cx: &App) -> u64 {
        cx.try_global::<Self>().map_or(0, |marks| marks.sequence)
    }

    /// Threads read on the phone after `after`.
    pub fn phone_reads_after(after: u64, cx: &App) -> Vec<ThreadId> {
        cx.try_global::<Self>()
            .map(|marks| {
                marks
                    .phone_reads
                    .iter()
                    .filter(|(_, read)| **read > after)
                    .map(|(thread, _)| *thread)
                    .collect()
            })
            .unwrap_or_default()
    }
}
