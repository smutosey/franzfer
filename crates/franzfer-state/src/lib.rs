//! Transactional state for Franzfer.
mod backend;
pub use backend::{Backend, ValkeyDiscovery, validate_valkey_address};
mod history;
pub use history::HistoryPolicy;
mod inbox;
mod memory;
pub use memory::sqlite_memory_bytes;
mod pickup;
mod positions;
mod receipts;
mod remote;
mod replay;
pub use replay::ReplayJob;
pub mod retention;
mod transfers;
mod writer;
pub use inbox::{Delivery, InboxStatus};
pub use positions::Partition;
pub use transfers::{CapturedPlan, Transfer};
pub use writer::{Journal, JournalTiming};

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug)]
pub enum Error {
    StalePosition,
    Sql(rusqlite::Error),
    Io(std::io::Error),
    Conflict(&'static str),
    Backend(String),
    Stopped,
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::StalePosition => f.write_str("stale receipt owner or broker offset"),
            Self::Sql(e) => write!(f, "journal SQL: {e}"),
            Self::Io(e) => write!(f, "journal I/O: {e}"),
            Self::Conflict(reason) => f.write_str(reason),
            Self::Backend(reason) => f.write_str(reason),
            Self::Stopped => f.write_str("journal writer stopped"),
        }
    }
}
impl std::error::Error for Error {}
impl From<rusqlite::Error> for Error {
    fn from(e: rusqlite::Error) -> Self {
        Self::Sql(e)
    }
}
impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}
