use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    Json,
};
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};

use crate::auth::ApiKeyAuth;
use crate::db::schema::{PartStatus, UploadStatus};
use crate::error::{AppError, Result};
use crate::AppState;

#[derive(Debug, Serialize)]
pub struct CompleteUploadResponse {
    pub file_id: String,
    pub filename: String,
    pub total_size: i64,
    pub status: String,
    pub phase: String,
    pub final_path: Option<String>,
    pub storage_backend: String,
    pub finalizing_progress_percent: i32,
}

/// Webhook payload sent when upload completes
#[derive(Debug, Serialize, Deserialize)]
pub struct WebhookPayload {
    pub event: String,
    pub file_id: String,
    pub filename: String,
    pub total_size: i64,
    pub final_path: String,
    pub storage_backend: String,
    pub completed_at: String,
}

pub async fn complete_upload(
    State(state): State<AppState>,
    Path(upload_id): Path<String>,
    headers: HeaderMap,
) -> Result<(StatusCode, Json<CompleteUploadResponse>)> {
    let api_key = ApiKeyAuth::extract_api_key(&headers)?;
    ApiKeyAuth::validate(&api_key, &state.config.api_key)?;

    let upload = state.db.get_upload(&upload_id)?;

    match upload.status {
        UploadStatus::Complete => {
            return Ok((StatusCode::OK, Json(build_response(upload))));
        }
        UploadStatus::Finalizing => {
            // Re-trigger if finalization has been stale for >5 minutes (dead task from restart/crash)
            const STALE_THRESHOLD_SECS: i64 = 300;
            if let Ok(true) = state
                .db
                .restart_stale_finalization(&upload_id, STALE_THRESHOLD_SECS)
            {
                tracing::warn!(
                    "Re-triggering stale finalization for upload {} (no progress for >{}s)",
                    upload_id,
                    STALE_THRESHOLD_SECS
                );
                spawn_finalization(&state, &upload_id);
            }
        }
        UploadStatus::Pending | UploadStatus::Failed => {
            if !state.db.all_parts_uploaded(&upload_id)? {
                let uploaded = state.db.count_uploaded_parts(&upload_id)?;
                return Err(AppError::BadRequest(format!(
                    "Not all parts uploaded: {}/{} complete",
                    uploaded, upload.total_parts
                )));
            }

            if state.db.try_start_finalization(&upload_id)? {
                tracing::info!(
                    "Queued upload finalization: id={}, filename={}, parts={}",
                    upload_id,
                    upload.filename,
                    upload.total_parts
                );
                spawn_finalization(&state, &upload_id);
            }
        }
    }

    // Stay on the line while the finalization runs, up to COMPLETE_WAIT_SECS. Assembly is
    // a reflink of parts that are long since on disk, so a 10 GB upload is normally
    // `complete` within a few seconds and gets a 200 with its final path right here. The
    // client then has nothing left to do: no /status polling, and no single failed poll
    // that can turn a finished upload into an error on its side. Anything slower still
    // gets the 202 + poll protocol.
    let current = wait_for_finalization(&state, &upload_id, state.config.complete_wait).await?;
    let status_code = if current.status == UploadStatus::Complete {
        StatusCode::OK
    } else {
        StatusCode::ACCEPTED
    };
    Ok((status_code, Json(build_response(current))))
}

fn spawn_finalization(state: &AppState, upload_id: &str) {
    let state_clone = state.clone();
    let upload_id_clone = upload_id.to_string();
    tokio::spawn(async move {
        run_finalization_task(state_clone, upload_id_clone).await;
    });
}

/// Poll the upload row until it is complete or failed, or `budget` has elapsed. Returns the
/// last row read either way.
async fn wait_for_finalization(
    state: &AppState,
    upload_id: &str,
    budget: Duration,
) -> Result<crate::db::schema::Upload> {
    const POLL_INTERVAL: Duration = Duration::from_millis(200);
    let deadline = Instant::now() + budget;
    loop {
        let current = state.db.get_upload(upload_id)?;
        let terminal = matches!(
            current.status,
            UploadStatus::Complete | UploadStatus::Failed
        );
        let now = Instant::now();
        if terminal || now >= deadline {
            return Ok(current);
        }
        tokio::time::sleep(POLL_INTERVAL.min(deadline - now)).await;
    }
}

fn build_response(upload: crate::db::schema::Upload) -> CompleteUploadResponse {
    let (status, phase, progress) = match upload.status {
        UploadStatus::Complete => ("complete", "complete", 100),
        UploadStatus::Finalizing => ("finalizing", "finalizing", upload.finalizing_progress_percent),
        UploadStatus::Failed => ("failed", "failed", upload.finalizing_progress_percent),
        UploadStatus::Pending => ("pending", "uploading", upload.finalizing_progress_percent),
    };
    CompleteUploadResponse {
        file_id: upload.id,
        filename: upload.filename,
        total_size: upload.total_size,
        status: status.to_string(),
        phase: phase.to_string(),
        final_path: upload.final_path,
        storage_backend: upload.storage_backend,
        finalizing_progress_percent: progress,
    }
}

pub async fn run_finalization_task(state: AppState, upload_id: String) {
    let _permit = match state.finalization_semaphore.clone().acquire_owned().await {
        Ok(permit) => permit,
        Err(e) => {
            tracing::error!(
                "Failed to acquire finalization semaphore for {}: {}",
                upload_id,
                e
            );
            return;
        }
    };

    let upload = match state.db.get_upload(&upload_id) {
        Ok(upload) => upload,
        Err(e) => {
            tracing::error!(
                "Failed to load upload {} for finalization: {}",
                upload_id,
                e
            );
            return;
        }
    };

    if let Err(e) = state.db.update_finalizing_progress(&upload_id, 1) {
        tracing::warn!("Failed to set finalizing progress for {}: {}", upload_id, e);
    }

    let parts = match state.db.get_all_parts(&upload_id) {
        Ok(parts) => parts,
        Err(e) => {
            mark_finalization_failed(&state, &upload_id, &format!("Failed to load parts: {}", e));
            return;
        }
    };

    let total = parts.len().max(1);
    let mut last_progress = 1;
    for (index, part) in parts.iter().enumerate() {
        if part.status != PartStatus::Uploaded {
            mark_finalization_failed(
                &state,
                &upload_id,
                &format!(
                    "Finalization verification failed: part {} is not uploaded",
                    part.part_number
                ),
            );
            return;
        }

        let progress = 1 + (((index + 1) as i32 * 89) / (total as i32));
        // Persist only when the percentage changes: at most 89 writes instead of one per part
        // (1000 for a 10 GB upload).
        if progress != last_progress {
            last_progress = progress;
            if let Err(e) = state.db.update_finalizing_progress(&upload_id, progress) {
                tracing::warn!(
                    "Failed to update finalizing progress for {}: {}",
                    upload_id,
                    e
                );
            }
        }
    }

    if let Err(e) = state.storage.verify_upload_ready(&upload).await {
        mark_finalization_failed(
            &state,
            &upload_id,
            &format!("Finalization verification failed: {}", e),
        );
        return;
    }

    if let Err(e) = state.db.update_finalizing_progress(&upload_id, 10) {
        tracing::warn!(
            "Failed to update finalizing progress for {}: {}",
            upload_id,
            e
        );
    }

    // Heartbeat: increment progress every 5s while finalize_upload runs.
    // This shows the client the server is alive, not stuck.
    let heartbeat_db = state.db.clone();
    let heartbeat_id = upload_id.clone();
    let heartbeat = tokio::spawn(async move {
        let mut progress = 10;
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
            progress = (progress + 1).min(98); // Never reach 100
            let _ = heartbeat_db.update_finalizing_progress(&heartbeat_id, progress);
        }
    });

    let finalize_result = state.storage.finalize_upload(&upload).await;
    heartbeat.abort(); // Kill heartbeat regardless of outcome

    let final_path = match finalize_result {
        Ok(path) => path,
        Err(e) => {
            mark_finalization_failed(&state, &upload_id, &format!("Finalization failed: {}", e));
            return;
        }
    };

    if let Err(e) = state.db.mark_finalization_complete(&upload_id, &final_path) {
        tracing::error!(
            "Failed to mark upload {} complete after finalization: {}",
            upload_id,
            e
        );
        return;
    }

    tracing::info!(
        "Upload {} finalized successfully at {}",
        upload_id,
        final_path
    );

    if let Some(webhook_url) = &upload.webhook_url {
        let payload = WebhookPayload {
            event: "upload.complete".to_string(),
            file_id: upload.id.clone(),
            filename: upload.filename.clone(),
            total_size: upload.total_size,
            final_path: final_path.clone(),
            storage_backend: upload.storage_backend.clone(),
            completed_at: chrono::Utc::now().to_rfc3339(),
        };

        let webhook_url = webhook_url.clone();
        tokio::spawn(async move {
            send_webhook(&webhook_url, &payload).await;
        });
    }
}

fn mark_finalization_failed(state: &AppState, upload_id: &str, message: &str) {
    tracing::error!("{}", message);
    if let Err(e) = state.db.mark_finalization_failed(upload_id, message) {
        tracing::error!(
            "Failed to persist finalization failure for {}: {}",
            upload_id,
            e
        );
    }
}

/// Send webhook notification
async fn send_webhook(url: &str, payload: &WebhookPayload) {
    tracing::info!("Sending webhook to: {}", url);

    let client = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            tracing::error!("Failed to create HTTP client for webhook: {}", e);
            return;
        }
    };

    match client
        .post(url)
        .header("Content-Type", "application/json")
        .header("User-Agent", "ChunkedUploader/2.0")
        .json(payload)
        .send()
        .await
    {
        Ok(response) => {
            if response.status().is_success() {
                tracing::info!("Webhook sent successfully: {} - {}", url, response.status());
            } else {
                tracing::warn!(
                    "Webhook returned non-success status: {} - {}",
                    url,
                    response.status()
                );
            }
        }
        Err(e) => {
            tracing::error!("Failed to send webhook to {}: {}", url, e);
        }
    }
}
