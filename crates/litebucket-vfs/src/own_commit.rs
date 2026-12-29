//! What has become of our last commit? A few changed pages are only worth something on top of it.

use litebucket_cas::{BlockingObjectStore, S3Error};

use crate::ltx::{LTX_HEADER_SIZE, LtxHeader};
use crate::ops::nobody_can_read;
use crate::vfs::VfsError;

/// The first bytes of our last commit. Equal headers are the same file, see [`LtxHeader::mark`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct OwnCommit(pub(crate) LtxHeader);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Found {
    Ours,
    /// Another commit has its number.
    SomebodyElses,
    Gone,
}

impl OwnCommit {
    /// `ps`: the name of the database with its `/`. One small request, and a second one if it isn't ours: an answer can be cut off, or have wrong
    /// bytes. An error means that nobody can read it, or that there was no answer, see [`nobody_can_read`].
    pub(crate) fn look(&self, store: &dyn BlockingObjectStore, ps: &str) -> Result<Found, VfsError> {
        let look = || match store.get_range(&format!("{ps}ltx/{:016x}.ltx", self.0.max_txid), 0, LTX_HEADER_SIZE as u64 - 1) {
            Ok(there) if LtxHeader::decode(&there)? == self.0 => Ok(Found::Ours),
            Ok(_) => Ok(Found::SomebodyElses),
            Err(S3Error::NotFound(_)) => Ok(Found::Gone),
            Err(e) => Err(e.into()),
        };
        match look() {
            Ok(Found::Ours) => Ok(Found::Ours),
            Err(e) if !nobody_can_read(&e) => Err(e),
            _ => look(),
        }
    }
}
