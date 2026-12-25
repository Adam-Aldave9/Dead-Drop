//! The commands of `reel`, kept apart from the program so that simulations can run them.

mod client;
mod cluster;
mod error;
mod gateway;
mod playlist;
mod put;
mod source;
mod watch;

pub use cluster::{cluster_status, table};
pub use error::{InvalidPlaylist, PutError, Refusal, RequestError, StatusError, WatchError};
pub use gateway::{Gateway, Gateways, InvalidGateway};
pub use put::{Progress, Uploaded, put};
pub use watch::{Stall, Watched, watch};
