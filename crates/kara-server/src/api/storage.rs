//! Remote storage status, probing, metadata prefetch and WebDAV sync endpoints.
use crate::{
    error::ApiResult,
    remote_storage::StorageCapabilities,
    security::Auth,
    state::AppState,
    storage_sync::{self, StorageStatus, SyncReport},
};
use axum::{Json, extract::State};

pub async fn status(State(app): State<AppState>, auth: Auth) -> ApiResult<Json<StorageStatus>> {
    auth.owner()?;
    Ok(Json(storage_sync::status(&app)))
}

pub async fn probe(
    State(app): State<AppState>,
    auth: Auth,
) -> ApiResult<Json<StorageCapabilities>> {
    auth.owner()?;
    Ok(Json(storage_sync::probe(&app).await?))
}

pub async fn prefetch(State(app): State<AppState>, auth: Auth) -> ApiResult<Json<SyncReport>> {
    auth.owner()?;
    Ok(Json(storage_sync::prefetch(&app).await?))
}

pub async fn sync(State(app): State<AppState>, auth: Auth) -> ApiResult<Json<SyncReport>> {
    auth.owner()?;
    Ok(Json(storage_sync::sync(&app).await?))
}

pub async fn upload(State(app): State<AppState>, auth: Auth) -> ApiResult<Json<SyncReport>> {
    auth.owner()?;
    Ok(Json(storage_sync::upload_missing(&app).await?))
}
