//! Remote storage status, probing, metadata prefetch and WebDAV sync endpoints.
use crate::{
    error::ApiResult,
    remote_storage::StorageCapabilities,
    security::Auth,
    state::AppState,
    storage_sync::{self, StorageStatus, SyncJobStatus},
};
use axum::{Json, extract::State, http::StatusCode};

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

pub async fn job(
    State(app): State<AppState>,
    auth: Auth,
) -> ApiResult<Json<Option<SyncJobStatus>>> {
    auth.owner()?;
    Ok(Json(app.storage_sync.job_status()))
}

pub async fn cancel(State(app): State<AppState>, auth: Auth) -> ApiResult<StatusCode> {
    auth.owner()?;
    app.storage_sync.cancel();
    Ok(StatusCode::NO_CONTENT)
}

pub async fn prefetch(
    State(app): State<AppState>,
    auth: Auth,
) -> ApiResult<(StatusCode, Json<SyncJobStatus>)> {
    auth.owner()?;
    Ok((StatusCode::ACCEPTED, Json(storage_sync::prefetch(&app).await?)))
}

pub async fn sync(
    State(app): State<AppState>,
    auth: Auth,
) -> ApiResult<(StatusCode, Json<SyncJobStatus>)> {
    auth.owner()?;
    Ok((StatusCode::ACCEPTED, Json(storage_sync::sync(&app).await?)))
}

pub async fn upload(
    State(app): State<AppState>,
    auth: Auth,
) -> ApiResult<(StatusCode, Json<SyncJobStatus>)> {
    auth.owner()?;
    Ok((StatusCode::ACCEPTED, Json(storage_sync::upload_missing(&app).await?)))
}

#[derive(serde::Deserialize)]
pub struct ResolveConflict {
    pub song_id: String,
    pub file: String,
    pub keep: String,
}

pub async fn resolve(
    State(app): State<AppState>,
    auth: Auth,
    crate::api::Body(body): crate::api::Body<ResolveConflict>,
) -> ApiResult<StatusCode> {
    auth.owner()?;
    let keep_local = match body.keep.as_str() {
        "local" => true,
        "remote" => false,
        _ => return Err(crate::error::AppError::invalid("keep must be local or remote")),
    };
    storage_sync::resolve_conflict(&app, &body.song_id, &body.file, keep_local).await?;
    Ok(StatusCode::NO_CONTENT)
}
