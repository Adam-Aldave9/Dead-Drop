use axum::{Json, extract::State};
use video_types::api::ClusterStatus;

use crate::{Gateway, error::ApiError};

pub(crate) async fn show(State(gateway): State<Gateway>) -> Result<Json<ClusterStatus>, ApiError> {
    Ok(Json(gateway.cluster.status().await?))
}
