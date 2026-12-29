//! Uploads that have run out of time, for whoever sends the same file again.

use std::any::Any;
use std::time::{Duration, Instant};

use crate::fork::MadeIn;

/// So many of one file are kept. A `COMMIT` tries four times.
const MOST: usize = 4;
/// One goes after so many times its limit. If the line carries a quarter of the file within the limit, the first one is through by then, also with the
/// others beside it. If it isn't, its connection is probably dead, and it would only take the place of a new one.
const KEPT_FOR: u32 = 16;

/// They go on, because on a slow line, one of them can be through before the next try is. They end with this value. So whoever sends a file again
/// keeps it until it's settled what has become of that file.
///
/// Only sending ends then. What is on its way already can still arrive.
pub struct StillOnTheWay {
    uploads: Vec<(Instant, Box<dyn Any + Send + Sync>)>,
    made_in: MadeIn,
}

impl Default for StillOnTheWay {
    fn default() -> Self {
        Self { uploads: Vec::new(), made_in: MadeIn::this_process() }
    }
}

impl StillOnTheWay {
    /// For a store: `upload` ends when it's dropped. If there are too many, the new one ends at once. The first ones are the furthest.
    pub fn keep(&mut self, upload: impl Any + Send + Sync, limit: Duration) {
        let now = Instant::now();
        self.uploads.retain(|(until, _)| now < *until);
        if self.uploads.len() < MOST {
            self.uploads.push((now + limit * KEPT_FOR, Box::new(upload)));
        }
    }

    pub fn end(&mut self) {
        let uploads = std::mem::take(&mut self.uploads);
        // A forked child doesn't have their threads, and would wait for them.
        if !self.made_in.is_this_process() {
            std::mem::forget(uploads);
        }
    }
}

impl Drop for StillOnTheWay {
    fn drop(&mut self) {
        self.end();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn one_that_is_probably_dead_makes_room_for_a_new_one() {
        let mut on_the_way = StillOnTheWay::default();
        let old = Arc::new(());
        (0..MOST).for_each(|_| on_the_way.keep(Arc::clone(&old), Duration::from_millis(5)));
        let new = Arc::new(());
        on_the_way.keep(Arc::clone(&new), Duration::from_secs(5));
        assert_eq!(Arc::strong_count(&new), 1, "there's no room yet");
        std::thread::sleep(Duration::from_millis(5) * KEPT_FOR);
        on_the_way.keep(Arc::clone(&new), Duration::from_secs(5));
        assert_eq!((Arc::strong_count(&old), Arc::strong_count(&new)), (1, 2));
    }
}
