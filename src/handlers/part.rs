use axum::{
    body::Body,
    extract::{Path, State},
    http::{header, HeaderMap},
    Json,
};
use futures::TryStreamExt;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};
use tokio_util::io::StreamReader;

use crate::auth::PartTokenGenerator;
use crate::db::schema::{PartStatus, UploadStatus};
use crate::error::{AppError, Result};
use crate::AppState;

const AUTHORIZATION_HEADER: &str = "Authorization";

#[derive(Debug, Serialize)]
pub struct PartUploadResponse {
    pub upload_id: String,
    pub part_number: i32,
    pub status: String,
    pub checksum_sha256: String,
    pub uploaded_parts: i32,
    pub total_parts: i32,
}

/// `AsyncRead` adapter that hashes and counts every byte flowing through it, so a part
/// can be checksummed while it streams to disk instead of being buffered in memory first.
struct HashingReader<R> {
    inner: R,
    hasher: Sha256,
    bytes: u64,
}

impl<R> HashingReader<R> {
    fn new(inner: R) -> Self {
        Self {
            inner,
            hasher: Sha256::new(),
            bytes: 0,
        }
    }

    fn finish(self) -> (u64, String) {
        (self.bytes, hex::encode(self.hasher.finalize()))
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for HashingReader<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        let poll = Pin::new(&mut this.inner).poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &poll {
            let new_bytes = &buf.filled()[before..];
            this.hasher.update(new_bytes);
            this.bytes += new_bytes.len() as u64;
        }
        poll
    }
}

pub async fn upload_part(
    State(state): State<AppState>,
    Path((upload_id, part_num)): Path<(String, i32)>,
    headers: HeaderMap,
    body: Body,
) -> Result<Json<PartUploadResponse>> {
    // Extract JWT token from Authorization header
    let token = headers
        .get(AUTHORIZATION_HEADER)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .ok_or_else(|| {
            AppError::Unauthorized("Missing or invalid Authorization header".to_string())
        })?;

    // Validate JWT token
    let token_generator = PartTokenGenerator::new(&state.config.jwt_secret);
    let claims = token_generator.validate_token(token)?;

    // Verify token matches the request
    if claims.upload_id != upload_id || claims.part_number != part_num {
        return Err(AppError::Unauthorized(
            "Token does not match upload/part".to_string(),
        ));
    }

    // Get upload record
    let upload = state.db.get_upload(&upload_id)?;

    // Check upload status
    if upload.status != UploadStatus::Pending {
        return Err(AppError::Conflict(format!(
            "Upload is already {}",
            upload.status
        )));
    }

    // Get part record
    let part = state.db.get_part(&upload_id, part_num)?;

    // Validate token hash
    let token_hash = PartTokenGenerator::hash_token(token);
    if token_hash != part.token_hash {
        return Err(AppError::Unauthorized(
            "Invalid token for this part".to_string(),
        ));
    }

    let expected_size = claims.expected_size;
    if expected_size < 0 {
        return Err(AppError::BadRequest(format!(
            "Invalid expected part size {}",
            expected_size
        )));
    }

    // A PUT for a part that is already stored is a retry whose first response the client
    // never saw (its per-attempt timeout fired, the connection dropped, or the browser
    // resent the request). Answer it exactly like the original. A 409 here would be
    // retried three times by the SDK and then fail the whole upload, hours in. The body is
    // drained so the client gets a clean response instead of a reset connection.
    if part.status == PartStatus::Uploaded {
        let drained = drain_body(body, expected_size as u64).await;
        tracing::info!(
            "Part {} of upload {} is already stored; acknowledged the retry ({} bytes drained)",
            part_num,
            upload_id,
            drained
        );
        let uploaded_count = state.db.count_uploaded_parts(&upload_id)?;
        return Ok(Json(PartUploadResponse {
            upload_id,
            part_number: part_num,
            status: "uploaded".to_string(),
            checksum_sha256: part.checksum_sha256.unwrap_or_default(),
            uploaded_parts: uploaded_count,
            total_parts: upload.total_parts,
        }));
    }

    // Cheap early rejection when the client declares a wrong Content-Length; the exact
    // byte count is verified again after streaming.
    if let Some(declared) = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<i64>().ok())
    {
        if declared != expected_size {
            return Err(AppError::BadRequest(format!(
                "Part size mismatch: expected {}, got {}",
                expected_size, declared
            )));
        }
    }

    // Pre-flight: ensure the temp filesystem has room for this part plus a small headroom.
    // Returns 507 Insufficient Storage so the SDK can distinguish "we're full" from a
    // generic 500. Prevents the misleading "stuck at last 1%" symptom that happens when
    // EDQUOT/ENOSPC repeatedly fails the same chunk during the SDK's bounded retries.
    {
        use fs2::available_space;
        const HEADROOM_BYTES: u64 = 16 * 1024 * 1024; // 16 MB
        let temp_path = std::path::Path::new(&state.config.temp_storage_path);
        match available_space(temp_path) {
            Ok(free) => {
                let needed = expected_size as u64 + HEADROOM_BYTES;
                if free < needed {
                    return Err(AppError::InsufficientStorage(format!(
                        "Temp storage low: {} bytes free at {}, need {} (part {} of upload {})",
                        free, state.config.temp_storage_path, needed, part_num, upload_id
                    )));
                }
            }
            Err(e) => {
                tracing::warn!(
                    "Free-space check failed for {}: {} (proceeding without pre-flight)",
                    state.config.temp_storage_path,
                    e
                );
            }
        }
    }

    tracing::info!(
        "Receiving part {} for upload {} ({} bytes expected)",
        part_num,
        upload_id,
        expected_size
    );

    // Stream the request body straight to storage while hashing it. The body is never
    // materialised in memory; `take` caps the read at expected+1 bytes so an oversized
    // body is detected without buffering or writing it in full. The backend verifies the
    // byte count itself and stores nothing unless it is exactly right, so a bad body can
    // never disturb a good copy of the part written by another request.
    let stream = body.into_data_stream().map_err(std::io::Error::other);
    let reader = StreamReader::new(stream).take(expected_size as u64 + 1);
    let mut hashing = HashingReader::new(reader);

    state
        .storage
        .store_part_stream(&upload, part_num, &mut hashing, expected_size as u64)
        .await?;
    let (received, checksum) = hashing.finish();

    if received != expected_size as u64 {
        // The backend accepted a byte count it was told to reject: a backend bug, not a
        // client error, and not something to paper over with a retryable 4xx.
        return Err(AppError::Internal(format!(
            "Storage accepted {} bytes for part {} of upload {} but {} were expected",
            received, part_num, upload_id, expected_size
        )));
    }

    tracing::info!(
        "Stored part {} for upload {} ({} bytes, checksum: {})",
        part_num,
        upload_id,
        received,
        &checksum[..16]
    );

    // Update part status in database
    state
        .db
        .update_part_status(&upload_id, part_num, PartStatus::Uploaded, Some(&checksum))?;

    // Get updated counts
    let uploaded_count = state.db.count_uploaded_parts(&upload_id)?;

    Ok(Json(PartUploadResponse {
        upload_id,
        part_number: part_num,
        status: "uploaded".to_string(),
        checksum_sha256: checksum,
        uploaded_parts: uploaded_count,
        total_parts: upload.total_parts,
    }))
}

/// Read and discard a request body, capped at `limit + 1` bytes. Used to acknowledge a
/// duplicate part upload without leaving unread bytes on the connection.
async fn drain_body(body: Body, limit: u64) -> u64 {
    let stream = body.into_data_stream().map_err(std::io::Error::other);
    let mut reader = StreamReader::new(stream).take(limit + 1);
    let mut sink = tokio::io::sink();
    tokio::io::copy(&mut reader, &mut sink).await.unwrap_or(0)
}
