//! The commands of `video`, kept apart from the program so that simulations can run them.

mod client;
mod cluster;
mod error;
mod gateway;
mod link;
mod load;
mod playlist;
mod put;
mod source;
mod watch;

pub use cluster::{cluster_status, table};
pub use error::{
    InvalidPlaylist, LoadError, PutError, Refusal, RequestError, StatusError, WatchError,
};
pub use gateway::{Gateway, Gateways, InvalidGateway};
pub use link::{InvalidLink, VideoLink};
pub use load::{Crowd, Load, Viewed, load, summary};
pub use put::{Progress, Uploaded, put};
pub use watch::{Stall, Watched, watch};
