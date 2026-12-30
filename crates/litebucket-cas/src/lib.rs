mod answer;
pub mod client;
mod clients;
pub mod credentials;
pub mod fork;
pub mod lease;
mod on_the_way;
mod patience;
mod questions;
pub mod settings;
pub mod sigv4;
pub mod stderr;
pub mod store;
#[doc(hidden)]
pub mod threads;

pub use client::{
    BlockingS3Client, DoctorReport, ListedObject, ObjectData, S3Client, S3Config, S3Error,
    S3Metrics, S3MetricsSnapshot,
};
pub use on_the_way::StillOnTheWay;
pub use patience::{Patience, StillOpen};
pub use credentials::{
    AwsCredentials, CredentialProvider, DYNAMIC_IAM_ACCESS_KEY_SENTINEL, DynamicCredentialSource,
    detect_dynamic_source_from_lookup, is_expired_token_error,
};
pub use lease::{BlockingFencedLease, FencedLease, LeaseRecord, LeaseSnapshot, LeaseState};
pub use store::BlockingObjectStore;
