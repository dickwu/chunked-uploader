use async_trait::async_trait;
use bytes::Bytes;
use std::path::{Path, PathBuf};
use tokio::fs;
use tokio::io::{AsyncRead, AsyncWriteExt, BufReader, BufWriter};

use super::StorageBackend;
use crate::db::schema::Upload;
use crate::error::{AppError, Result};

/// Buffer size used when streaming part data to/from disk. Per-request memory stays
/// flat (~1 MiB) regardless of CHUNK_SIZE_MB instead of holding whole parts on the heap.
const IO_BUF_SIZE: usize = 1024 * 1024;

pub struct LocalStorage {
    // Temp storage for parts (local SSD - fast I/O)
    parts_path: PathBuf,
    // Final storage for assembled files
    final_path: PathBuf,
}

impl LocalStorage {
    pub fn new(final_storage_path: &str, temp_storage_path: &str) -> Result<Self> {
        let parts_path = PathBuf::from(temp_storage_path).join("parts");
        let final_path = PathBuf::from(final_storage_path);

        tracing::info!("Initializing LocalStorage...");
        tracing::info!("  Parts: {}", parts_path.display());
        tracing::info!("  Final storage: {}", final_path.display());

        // Create directories
        std::fs::create_dir_all(&parts_path)
            .map_err(|e| AppError::Storage(format!("Failed to create parts directory: {}", e)))?;

        std::fs::create_dir_all(&final_path)
            .map_err(|e| AppError::Storage(format!("Failed to create files directory: {}", e)))?;

        // Test write permissions (only for local paths - these won't hang)
        Self::verify_write_permission(&parts_path, "parts")?;
        Self::verify_write_permission(&final_path, "final")?;

        tracing::info!("LocalStorage initialized:");
        tracing::info!("  ✓ Parts: {}", parts_path.display());
        tracing::info!("  ✓ Files: {}", final_path.display());

        Ok(Self {
            parts_path,
            final_path,
        })
    }

    /// Verify write permission by creating and deleting a test file
    fn verify_write_permission(path: &PathBuf, name: &str) -> Result<()> {
        use std::io::Write;

        let test_file = path.join(".write_test");

        let mut file = std::fs::File::create(&test_file).map_err(|e| {
            AppError::Storage(format!(
                "No write permission for {} directory {}: {}",
                name,
                path.display(),
                e
            ))
        })?;

        file.write_all(b"test").map_err(|e| {
            AppError::Storage(format!("Failed write test in {} directory: {}", name, e))
        })?;

        drop(file);
        std::fs::remove_file(&test_file).ok();

        Ok(())
    }

    fn get_part_path(&self, upload_id: &str, part_number: i32) -> PathBuf {
        self.parts_path
            .join(upload_id)
            .join(format!("part_{:06}", part_number))
    }

    fn get_upload_parts_dir(&self, upload_id: &str) -> PathBuf {
        self.parts_path.join(upload_id)
    }

    fn get_final_file_path(
        &self,
        upload_id: &str,
        filename: &str,
        target_path: Option<&str>,
    ) -> PathBuf {
        // Sanitize filename to prevent path traversal
        let safe_filename = Path::new(filename)
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("unnamed");

        let final_filename = format!("{}_{}", upload_id, safe_filename);

        // Use custom path if provided
        match target_path {
            Some(path) => {
                // Sanitize path (remove leading slashes, prevent traversal)
                let clean_path: String = path
                    .trim_matches('/')
                    .chars()
                    .filter(|c| {
                        c.is_alphanumeric() || *c == '/' || *c == '.' || *c == '-' || *c == '_'
                    })
                    .collect();

                if clean_path.is_empty() {
                    self.final_path.join(&final_filename)
                } else {
                    self.final_path.join(&clean_path).join(&final_filename)
                }
            }
            None => self.final_path.join(&final_filename),
        }
    }

    fn get_assembled_temp_path(final_path: &Path) -> PathBuf {
        let file_name = final_path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("assembled");

        final_path.with_file_name(format!(".{}.assembling", file_name))
    }
}

#[async_trait]
impl StorageBackend for LocalStorage {
    async fn store_part(&self, upload: &Upload, part_number: i32, data: Bytes) -> Result<String> {
        // In-memory entry point kept for API compatibility; the streaming path does the work.
        let mut reader: &[u8] = &data;
        self.store_part_stream(upload, part_number, &mut reader)
            .await
    }

    async fn store_part_stream(
        &self,
        upload: &Upload,
        part_number: i32,
        reader: &mut (dyn AsyncRead + Send + Unpin),
    ) -> Result<String> {
        let upload_id = &upload.id;
        let part_path = self.get_part_path(upload_id, part_number);

        // Parts go to local temp storage (fast SSD) - use normal async I/O
        if let Some(parent) = part_path.parent() {
            fs::create_dir_all(parent).await.map_err(|e| {
                AppError::Storage(format!("Failed to create upload directory: {}", e))
            })?;
        }

        let file = fs::File::create(&part_path)
            .await
            .map_err(|e| AppError::Storage(format!("Failed to create part file: {}", e)))?;
        let mut writer = BufWriter::with_capacity(IO_BUF_SIZE, file);

        // Stream straight from the request body to disk: ~1 MiB of buffering per request
        // instead of a whole part (50 MB by default) on the heap.
        let write_result = async {
            let n = tokio::io::copy(&mut *reader, &mut writer).await?;
            writer.flush().await?;
            Ok::<u64, std::io::Error>(n)
        }
        .await;

        let written = match write_result {
            Ok(n) => n,
            Err(e) => {
                drop(writer);
                let _ = fs::remove_file(&part_path).await;
                return Err(AppError::Storage(format!(
                    "Failed to write part data: {}",
                    e
                )));
            }
        };

        tracing::debug!(
            "Stored part {} for upload {} ({} bytes) at {:?}",
            part_number,
            upload_id,
            written,
            part_path
        );

        Ok(part_path.to_string_lossy().to_string())
    }

    async fn discard_part(&self, upload_id: &str, part_number: i32) -> Result<()> {
        let part_path = self.get_part_path(upload_id, part_number);
        match fs::remove_file(&part_path).await {
            Ok(()) => {
                tracing::debug!("Discarded part {} for upload {}", part_number, upload_id);
                Ok(())
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(AppError::Storage(format!(
                "Failed to discard part {} for upload {}: {}",
                part_number, upload_id, e
            ))),
        }
    }

    async fn read_part(&self, upload_id: &str, part_number: i32) -> Result<Bytes> {
        let part_path = self.get_part_path(upload_id, part_number);

        // Parts are on local temp storage - use async I/O
        let data = fs::read(&part_path).await.map_err(|e| {
            AppError::Storage(format!(
                "Failed to read part {} for upload {}: {}",
                part_number, upload_id, e
            ))
        })?;

        Ok(Bytes::from(data))
    }

    async fn assemble_parts(
        &self,
        upload_id: &str,
        filename: &str,
        total_parts: i32,
        target_path: Option<&str>,
    ) -> Result<String> {
        let final_path = self.get_final_file_path(upload_id, filename, target_path);
        let parts_path = self.parts_path.clone();
        let upload_id_owned = upload_id.to_string();

        // Create target directory if needed
        if let Some(parent) = final_path.parent() {
            fs::create_dir_all(parent).await.map_err(|e| {
                AppError::Storage(format!("Failed to create target directory: {}", e))
            })?;
        }

        let temp_assembled = Self::get_assembled_temp_path(&final_path);
        if temp_assembled.exists() {
            fs::remove_file(&temp_assembled).await.map_err(|e| {
                AppError::Storage(format!(
                    "Failed to remove stale temp assembled file {}: {}",
                    temp_assembled.display(),
                    e
                ))
            })?;
        }

        tracing::info!(
            "Assembling {} parts for upload {} to {:?} via staging file {:?}",
            total_parts,
            upload_id,
            final_path,
            temp_assembled
        );

        // Assemble to a staging file beside the destination so the final rename stays on one device.
        let temp_file = fs::File::create(&temp_assembled).await.map_err(|e| {
            AppError::Storage(format!("Failed to create temp assembled file: {}", e))
        })?;
        let mut writer = BufWriter::with_capacity(IO_BUF_SIZE, temp_file);

        // Stream each part into the staging file (constant memory, no per-part fs::read).
        for part_num in 0..total_parts {
            let part_path = parts_path
                .join(&upload_id_owned)
                .join(format!("part_{:06}", part_num));

            let part_file = fs::File::open(&part_path).await.map_err(|e| {
                AppError::Storage(format!(
                    "Failed to open part {} during assembly: {}",
                    part_num, e
                ))
            })?;
            let mut part_reader = BufReader::with_capacity(IO_BUF_SIZE, part_file);

            let copied = tokio::io::copy_buf(&mut part_reader, &mut writer)
                .await
                .map_err(|e| {
                    AppError::Storage(format!(
                        "Failed to append part {} to temp assembled file: {}",
                        part_num, e
                    ))
                })?;

            tracing::debug!("Assembled part {} ({} bytes)", part_num, copied);
        }

        writer.flush().await.map_err(|e| {
            AppError::Storage(format!("Failed to flush temp assembled file: {}", e))
        })?;
        let temp_file = writer.into_inner();
        // Make the staged bytes durable before the rename so a crash/power loss cannot leave
        // a truncated file under the final name.
        temp_file.sync_all().await.map_err(|e| {
            AppError::Storage(format!("Failed to sync temp assembled file: {}", e))
        })?;
        drop(temp_file);

        // Move the staged file into place.
        fs::rename(&temp_assembled, &final_path)
            .await
            .map_err(|e| AppError::Storage(format!("Failed to move assembled file: {}", e)))?;

        // Clean up parts directory
        self.delete_parts(upload_id).await?;

        tracing::info!(
            "Assembled {} parts into {:?} for upload {}",
            total_parts,
            final_path,
            upload_id
        );

        Ok(final_path.to_string_lossy().to_string())
    }

    async fn delete_parts(&self, upload_id: &str) -> Result<()> {
        let parts_dir = self.get_upload_parts_dir(upload_id);

        if parts_dir.exists() {
            // Parts are on local temp storage - use async I/O
            fs::remove_dir_all(&parts_dir).await.map_err(|e| {
                AppError::Storage(format!("Failed to delete parts directory: {}", e))
            })?;
            tracing::debug!("Deleted parts directory for upload {}", upload_id);
        }

        Ok(())
    }

    async fn delete_file(&self, path: &str) -> Result<()> {
        let file_path = PathBuf::from(path);

        if file_path.exists() {
            // All files are local - use async I/O
            fs::remove_file(&file_path)
                .await
                .map_err(|e| AppError::Storage(format!("Failed to delete file {}: {}", path, e)))?;
            tracing::debug!("Deleted file {:?}", file_path);
        }

        Ok(())
    }

    fn backend_type(&self) -> &'static str {
        "local"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::schema::{Upload, UploadStatus};
    use bytes::Bytes;
    use uuid::Uuid;

    fn test_upload(upload_id: &str, target_path: Option<&str>) -> Upload {
        Upload {
            id: upload_id.to_string(),
            filename: "clip.mp4".to_string(),
            total_size: 11,
            chunk_size: 6,
            total_parts: 2,
            status: UploadStatus::Pending,
            storage_backend: "local".to_string(),
            target_path: target_path.map(str::to_string),
            final_path: None,
            checksum_sha256: None,
            webhook_url: None,
            finalization_started_at: None,
            finalization_updated_at: None,
            finalization_error: None,
            finalizing_progress_percent: 0,
            created_at: 0,
            updated_at: 0,
            expires_at: 0,
        }
    }

    fn test_root() -> PathBuf {
        std::env::temp_dir().join(format!("chunked-uploader-local-{}", Uuid::new_v4()))
    }

    #[tokio::test]
    async fn assemble_parts_uses_destination_staging_file() {
        let root = test_root();
        let final_root = root.join("final");
        let temp_root = root.join("temp");

        let storage =
            LocalStorage::new(final_root.to_str().unwrap(), temp_root.to_str().unwrap()).unwrap();
        let upload = test_upload("upload-123", Some("sermons/2026"));

        let expected_final = storage.get_final_file_path(
            &upload.id,
            &upload.filename,
            upload.target_path.as_deref(),
        );
        let staged_final = LocalStorage::get_assembled_temp_path(&expected_final);

        assert_eq!(staged_final.parent(), expected_final.parent());
        assert_ne!(staged_final.parent(), Some(storage.parts_path.as_path()));

        storage
            .store_part(&upload, 0, Bytes::from_static(b"hello "))
            .await
            .unwrap();
        storage
            .store_part(&upload, 1, Bytes::from_static(b"world"))
            .await
            .unwrap();

        let final_path = storage
            .assemble_parts(
                &upload.id,
                &upload.filename,
                upload.total_parts,
                upload.target_path.as_deref(),
            )
            .await
            .unwrap();

        assert_eq!(final_path, expected_final.to_string_lossy());
        assert_eq!(fs::read(&expected_final).await.unwrap(), b"hello world");
        assert!(!staged_final.exists());
        assert!(!storage.get_upload_parts_dir(&upload.id).exists());

        let _ = fs::remove_dir_all(&root).await;
    }

    #[tokio::test]
    async fn store_part_stream_writes_exact_bytes_and_discard_is_idempotent() {
        let root = test_root();
        let storage = LocalStorage::new(
            root.join("final").to_str().unwrap(),
            root.join("temp").to_str().unwrap(),
        )
        .unwrap();
        let upload = test_upload("upload-stream", None);

        // Larger than the I/O buffer so several copy iterations are exercised.
        let payload: Vec<u8> = (0..(3 * IO_BUF_SIZE + 123)).map(|i| (i % 251) as u8).collect();
        let mut reader: &[u8] = &payload;

        let stored = storage
            .store_part_stream(&upload, 0, &mut reader)
            .await
            .unwrap();
        assert_eq!(fs::read(&stored).await.unwrap(), payload);

        storage.discard_part(&upload.id, 0).await.unwrap();
        assert!(!Path::new(&stored).exists());
        // Second discard of a missing part must not fail.
        storage.discard_part(&upload.id, 0).await.unwrap();

        let _ = fs::remove_dir_all(&root).await;
    }
}
