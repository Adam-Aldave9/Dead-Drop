use axum::{extract::State, http::StatusCode};

use crate::Gateway;

/// It stays ready while there is no leader, because videos still play then.
pub(crate) async fn show(State(gateway): State<Gateway>) -> StatusCode {
    match gateway.map.confirmed() {
        Some(_) => StatusCode::OK,
        None => StatusCode::SERVICE_UNAVAILABLE,
    }
}
