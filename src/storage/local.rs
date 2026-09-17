use async_trait::async_trait;
use bytes::Bytes;
use std::path::{Path, PathBuf};
use tokio::fs;
use std::os::unix::io::AsRawFd;
use tokio::io::{AsyncRead, AsyncWriteExt, BufWriter};

use super::{part_size_mismatch, StorageBackend};
use crate::db::schema::Upload;
use crate::error::{AppError, Result};
use uuid::Uuid;

/// Buffer size used when streaming part data to/from disk. Per-request memory stays
/// flat (~1 MiB) regardless of CHUNK_SIZE_MB instead of holding whole parts on the heap.
const IO_BUF_SIZE: usize = 1024 * 1024;

/// Clone the whole `src` file into `dst` at `dest_offset` without moving data (XFS/btrfs
/// reflink through the FICLONERANGE ioctl). Fails with EINVAL/EOPNOTSUPP/EXDEV when the
/// filesystem or the offsets do not qualify; callers then fall back to a regular copy.
#[cfg(target_os = "linux")]
fn clone_file_into(
    src: &std::fs::File,
    dst: &std::fs::File,
    dest_offset: u64,
) -> std::io::Result<()> {
    let arg = libc::file_clone_range {
        src_fd: src.as_raw_fd() as i64,
        src_offset: 0,
        src_length: 0, // 0 = up to the end of the source file
        dest_offset,
    };
    // SAFETY: both descriptors are open files owned by the caller and `arg` is a valid
    // `file_clone_range` for the FICLONERANGE ioctl.
    let rc = unsafe {
        libc::ioctl(
            dst.as_raw_fd(),
            libc::FICLONERANGE,
            &arg as *const libc::file_clone_range,
        )
    };
    if rc == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

#[cfg(not(target_os = "linux"))]
fn clone_file_into(
    _src: &std::fs::File,
    _dst: &std::fs::File,
    _dest_offset: u64,
) -> std::io::Result<()> {
    Err(std::io::Error::from(std::io::ErrorKind::Unsupported))
}

/// Concatenate `part_000000..part_{total_parts-1}` from `parts_dir` into `staging` and fsync it.
/// Each part is reflinked when possible (no data copied, so a 10 GB assembly takes about a
/// second on XFS) and otherwise copied with `std::io::copy`, which uses copy_file_range on
/// Linux. Returns (bytes assembled, parts that were reflinked).
fn assemble_blocking(
    parts_dir: &Path,
    staging: &Path,
    total_parts: i32,
) -> std::io::Result<(u64, i32)> {
    use std::io::{Seek, SeekFrom};

    let mut dst = std::fs::File::create(staging)?;
    let mut offset: u64 = 0;
    let mut cloned = 0;

    for part_num in 0..total_parts {
        let part_path = parts_dir.join(format!("part_{:06}", part_num));
        let mut src = std::fs::File::open(&part_path).map_err(|e| {
            std::io::Error::new(e.kind(), format!("part {}: {}", part_num, e))
        })?;
        let len = src.metadata()?.len();

        if clone_file_into(&src, &dst, offset).is_ok() {
            cloned += 1;
        } else {
            dst.seek(SeekFrom::Start(offset))?;
            let copied = std::io::copy(&mut src, &mut dst)?;
            if copied != len {
                return Err(std::io::Error::other(format!(
                    "part {}: copied {} of {} bytes",
                    part_num, copied, len
                )));
            }
        }
        offset += len;
    }

    // Make the staged bytes durable before the rename so a crash/power loss cannot leave a
    // truncated file under the final name.
    dst.sync_all()?;
    Ok((offset, cloned))
}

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
        let expected = data.len() as u64;
        let mut reader: &[u8] = &data;
        self.store_part_stream(upload, part_number, &mut reader, expected)
            .await
    }

    async fn store_part_stream(
        &self,
        upload: &Upload,
        part_number: i32,
        reader: &mut (dyn AsyncRead + Send + Unpin),
        expected_size: u64,
    ) -> Result<String> {
        let upload_id = &upload.id;
        let part_path = self.get_part_path(upload_id, part_number);

        // Parts go to local temp storage (fast SSD) - use normal async I/O
        if let Some(parent) = part_path.parent() {
            fs::create_dir_all(parent).await.map_err(|e| {
                AppError::Storage(format!("Failed to create upload directory: {}", e))
            })?;
        }

        // Every request writes its own private file and renames it into place only once
        // the byte count is right. Retried or duplicate PUTs for the same part (a client
        // whose first attempt timed out while the server was still receiving it) therefore
        // never truncate or delete bytes another request is writing, and a body that dies
        // half-way never leaves a short `part_NNNNNN` behind for finalization to trip on.
        let tmp_path = part_path.with_file_name(format!(
            "part_{:06}.tmp-{}",
            part_number,
            Uuid::new_v4().simple()
        ));

        let file = fs::File::create(&tmp_path)
            .await
            .map_err(|e| AppError::Storage(format!("Failed to create part file: {}", e)))?;
        let mut writer = BufWriter::with_capacity(IO_BUF_SIZE, file);

        // Stream straight from the request body to disk: ~1 MiB of buffering per request
        // instead of a whole part on the heap.
        let write_result = async {
            let n = tokio::io::copy(&mut *reader, &mut writer).await?;
            writer.flush().await?;
            Ok::<u64, std::io::Error>(n)
        }
        .await;
        drop(writer);

        let written = match write_result {
            Ok(n) => n,
            Err(e) => {
                let _ = fs::remove_file(&tmp_path).await;
                return Err(AppError::Storage(format!(
                    "Failed to write part data: {}",
                    e
                )));
            }
        };

        if written != expected_size {
            let _ = fs::remove_file(&tmp_path).await;
            return Err(part_size_mismatch(expected_size, written));
        }

        if let Err(e) = fs::rename(&tmp_path, &part_path).await {
            let _ = fs::remove_file(&tmp_path).await;
            return Err(AppError::Storage(format!(
                "Failed to move part {} of upload {} into place: {}",
                part_number, upload_id, e
            )));
        }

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

        // Assemble to a staging file beside the destination so the final rename stays on one
        // device. Runs on the blocking pool; see `assemble_blocking` for the reflink fast path.
        let parts_dir = self.get_upload_parts_dir(upload_id);
        let staging = temp_assembled.clone();
        let (assembled_bytes, cloned_parts) = tokio::task::spawn_blocking(move || {
            assemble_blocking(&parts_dir, &staging, total_parts)
        })
        .await
        .map_err(|e| AppError::Storage(format!("Assembly task failed: {}", e)))?
        .map_err(|e| AppError::Storage(format!("Failed to assemble parts: {}", e)))?;

        // Move the staged file into place.
        fs::rename(&temp_assembled, &final_path)
            .await
            .map_err(|e| AppError::Storage(format!("Failed to move assembled file: {}", e)))?;

        // Clean up parts directory
        self.delete_parts(upload_id).await?;

        tracing::info!(
            "Assembled {} parts into {:?} for upload {} ({} bytes, {} parts via reflink)",
            total_parts,
            final_path,
            upload_id,
            assembled_bytes,
            cloned_parts
        );

        Ok(final_path.to_string_lossy().to_string())
    }

    async fn cleanup_incomplete_upload(&self, upload: &Upload) -> Result<()> {
        self.delete_parts(&upload.id).await?;

        // A finalization that failed part-way leaves `.{id}_{name}.assembling` next to the
        // destination; nothing else ever removes it once the upload is given up on.
        let final_path =
            self.get_final_file_path(&upload.id, &upload.filename, upload.target_path.as_deref());
        let staging = Self::get_assembled_temp_path(&final_path);
        match fs::remove_file(&staging).await {
            Ok(()) => tracing::info!(
                "Removed stale staging file {:?} of upload {}",
                staging,
                upload.id
            ),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => tracing::warn!(
                "Failed to remove stale staging file {:?} of upload {}: {}",
                staging,
                upload.id,
                e
            ),
        }
        Ok(())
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

    #[test]
    fn assemble_blocking_concatenates_parts_in_order_and_reports_size() {
        let root = test_root();
        let parts_dir = root.join("parts");
        std::fs::create_dir_all(&parts_dir).unwrap();
        // First part is block-aligned in size, the last one is not — both paths must agree.
        let parts: Vec<Vec<u8>> = vec![vec![1u8; 8192], vec![2u8; 4096], vec![3u8; 5]];
        for (i, p) in parts.iter().enumerate() {
            std::fs::write(parts_dir.join(format!("part_{:06}", i)), p).unwrap();
        }
        let staging = root.join(".out.assembling");

        let (bytes, cloned) = assemble_blocking(&parts_dir, &staging, parts.len() as i32).unwrap();

        let expected: Vec<u8> = parts.concat();
        assert_eq!(bytes, expected.len() as u64);
        assert!(cloned >= 0 && cloned <= parts.len() as i32);
        assert_eq!(std::fs::read(&staging).unwrap(), expected);
        let _ = std::fs::remove_dir_all(&root);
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
            .store_part_stream(&upload, 0, &mut reader, payload.len() as u64)
            .await
            .unwrap();
        assert_eq!(fs::read(&stored).await.unwrap(), payload);
        // No private temp file may survive a successful store.
        let leftovers: Vec<_> = std::fs::read_dir(storage.get_upload_parts_dir(&upload.id))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .filter(|n| n.contains(".tmp-"))
            .collect();
        assert!(leftovers.is_empty(), "temp files left behind: {:?}", leftovers);

        storage.discard_part(&upload.id, 0).await.unwrap();
        assert!(!Path::new(&stored).exists());
        // Second discard of a missing part must not fail.
        storage.discard_part(&upload.id, 0).await.unwrap();

        let _ = fs::remove_dir_all(&root).await;
    }

    #[tokio::test]
    async fn short_or_oversized_part_bodies_leave_nothing_behind() {
        let root = test_root();
        let storage = LocalStorage::new(
            root.join("final").to_str().unwrap(),
            root.join("temp").to_str().unwrap(),
        )
        .unwrap();
        let upload = test_upload("upload-sizes", None);
        let part_path = storage.get_part_path(&upload.id, 3);

        // A good copy of the part is already on disk (say, from the client's first attempt).
        storage
            .store_part(&upload, 3, Bytes::from_static(b"good!!"))
            .await
            .unwrap();

        let mut short: &[u8] = b"abc";
        let err = storage
            .store_part_stream(&upload, 3, &mut short, 6)
            .await
            .unwrap_err();
        assert!(matches!(err, AppError::BadRequest(ref m) if m.contains("got 3")), "{err}");

        let mut long: &[u8] = b"abcdefg";
        let err = storage
            .store_part_stream(&upload, 3, &mut long, 6)
            .await
            .unwrap_err();
        assert!(matches!(err, AppError::BadRequest(ref m) if m.contains("more than 6")), "{err}");

        // The rejected bodies neither replaced nor removed the good part, and left no temp files.
        assert_eq!(fs::read(&part_path).await.unwrap(), b"good!!");
        let names: Vec<_> = std::fs::read_dir(storage.get_upload_parts_dir(&upload.id))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().to_string())
            .collect();
        assert_eq!(names, vec!["part_000003".to_string()]);

        let _ = fs::remove_dir_all(&root).await;
    }

    #[tokio::test]
    async fn cleanup_removes_parts_and_stale_staging_file() {
        let root = test_root();
        let storage = LocalStorage::new(
            root.join("final").to_str().unwrap(),
            root.join("temp").to_str().unwrap(),
        )
        .unwrap();
        let upload = test_upload("upload-stale", None);
        storage
            .store_part(&upload, 0, Bytes::from_static(b"hello "))
            .await
            .unwrap();
        let final_path = storage.get_final_file_path(&upload.id, &upload.filename, None);
        let staging = LocalStorage::get_assembled_temp_path(&final_path);
        fs::write(&staging, b"partial").await.unwrap();

        storage.cleanup_incomplete_upload(&upload).await.unwrap();

        assert!(!staging.exists());
        assert!(!storage.get_upload_parts_dir(&upload.id).exists());
        // Idempotent: nothing left to remove is not an error.
        storage.cleanup_incomplete_upload(&upload).await.unwrap();

        let _ = fs::remove_dir_all(&root).await;
    }
}
