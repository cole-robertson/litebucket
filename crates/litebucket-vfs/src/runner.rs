//! Run an application against a pinned overlay without holding the store lock.

use std::io;
use std::process::{Command, ExitStatus};

use crate::OverlaySession;

/// Transfers the session to a child process by URL, releasing the file lock first.
///
/// The application must use a LiteBucket-enabled SQLite adapter and route external effects
/// to the transactional outbox. This sets the application contract, not an OS sandbox.
/// Use read-only base credentials and isolate network access for untrusted commands.
pub struct SpeculativeRunner {
    url: String,
}

impl SpeculativeRunner {
    pub fn new(session: OverlaySession) -> Self {
        Self { url: session.url() }
    }

    /// Preserve arguments and stdio exactly as configured. No shell is invoked.
    pub fn run(&self, command: &mut Command) -> io::Result<ExitStatus> {
        command
            .env("DATABASE_URL", &self.url)
            .env("LITEBUCKET_SPECULATIVE", "1")
            .status()
    }
}
