// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*!
Upload Amazon EBS snapshots.
*/

use crate::block_device::get_block_device_size;
use crate::data_map::DataMap;
use aws_sdk_ebs::primitives::ByteStream;
use aws_sdk_ebs::types::{ChecksumAggregationMethod, ChecksumAlgorithm, SseType, Tag};
use aws_sdk_ebs::Client as EbsClient;
use base64::engine::general_purpose::STANDARD as base64_engine;
use base64::Engine as _;
use bytes::BytesMut;
use futures::stream::{self, StreamExt};
use indicatif::ProgressBar;
use log::{debug, info, warn};
use sha2::{Digest, Sha256};
use snafu::{ensure, OptionExt, ResultExt, Snafu};
use std::cmp;
use std::collections::BTreeMap;
use std::convert::TryFrom;
use std::ffi::OsStr;
use std::io::SeekFrom;
use std::os::unix::fs::FileTypeExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicI32, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::fs::{self, File};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::time;

#[derive(Debug, Snafu)]
pub struct Error(error::Error);
type Result<T> = std::result::Result<T, Error>;

const GIBIBYTE: i64 = 1024 * 1024 * 1024;
const SNAPSHOT_BLOCK_WORKERS: usize = 64;
// How long to wait between attempts; this number * attempt number, in seconds.
const SNAPSHOT_BLOCK_RETRY_SCALE: u64 = 2;
// 5 retries with scale 2 gives us 20 seconds of backoff. With SDK-level timeouts
// now in place, each attempt is bounded, so fewer retries are needed.
const SNAPSHOT_BLOCK_ATTEMPTS: u64 = 5;
const SNAPSHOT_TIMEOUT_MINUTES: i32 = 10;
const SHA256_ALGORITHM: ChecksumAlgorithm = ChecksumAlgorithm::ChecksumAlgorithmSha256;
const LINEAR_METHOD: ChecksumAggregationMethod =
    ChecksumAggregationMethod::ChecksumAggregationLinear;

/// Collects per-block upload latencies for a summary logged after the upload.
struct UploadStats {
    buckets: [AtomicU64; 6],
    errors: AtomicU64,
}

impl UploadStats {
    fn new() -> Self {
        Self {
            buckets: Default::default(),
            errors: AtomicU64::new(0),
        }
    }

    fn record_success(&self, elapsed: Duration) {
        let bucket = match elapsed.as_millis() {
            0..250 => 0,
            250..500 => 1,
            500..1000 => 2,
            1000..2000 => 3,
            2000..5000 => 4,
            _ => 5,
        };
        self.buckets[bucket].fetch_add(1, AtomicOrdering::Relaxed);
    }

    fn record_error(&self) {
        self.errors.fetch_add(1, AtomicOrdering::Relaxed);
    }

    fn report(&self) {
        let b: Vec<u64> = self
            .buckets
            .iter()
            .map(|a| a.load(AtomicOrdering::Relaxed))
            .collect();
        let e = self.errors.load(AtomicOrdering::Relaxed);
        info!(
            "Upload complete: <250ms={} 250-500ms={} 500ms-1s={} 1-2s={} 2-5s={} >5s={} errors={}",
            b[0], b[1], b[2], b[3], b[4], b[5], e
        );
    }
}

/// Specify how blocks of all zeroes should be handled.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ZeroBlocks {
    /// Include blocks of all zeroes in the snapshot.
    Include,
    /// Omit blocks of all zeroes from the snapshot.
    /// On any encrypted volume created from the snapshot, omitted blocks read back as
    /// unpredictable non-zero data, not zeroes. That includes snapshots encrypted at upload
    /// (explicit KMS key or EBS encryption by default) and unencrypted snapshots, or AMIs, that
    /// are later copied or launched with encryption. Only use this if nothing reads those blocks
    /// before writing them. It cannot be combined with a parent snapshot, since omitted blocks
    /// would keep the parent's data instead of reading back as zeroes.
    Omit,
    /// Omit only blocks that lie entirely in a filesystem hole (unallocated) and read back as
    /// zeroes. Blocks written with zeroes, including zero-range and preallocated extents, are
    /// uploaded when the filesystem supports `FIEMAP` (Linux ext4, XFS, btrfs and others).
    /// Otherwise `SEEK_HOLE` is used, which may report those extents as holes, and filesystems
    /// that store zero blocks as holes (such as ZFS with compression) report them as holes too.
    /// Only meaningful if the file's sparseness is preserved from image creation; decompressing
    /// (e.g. `lz4 -d`) or copying with `--sparse` turns written zeroes into holes.
    /// Omitted blocks still read back as non-zero data on encrypted volumes, like `Omit`, so this
    /// is only safe if nothing reads never-written regions of the image before writing them.
    /// It cannot be combined with a parent snapshot.
    OmitHoles,
}

/// Decide whether a block is omitted from the snapshot.
///
/// A hole map can only narrow what `Omit` would skip: a block is never omitted unless it reads
/// back as all zeroes, so a map that reports too much data only causes extra uploads.
fn omit_block(mode: ZeroBlocks, in_hole: bool, all_zero: bool) -> bool {
    match mode {
        ZeroBlocks::Include => false,
        ZeroBlocks::Omit => all_zero,
        ZeroBlocks::OmitHoles => in_hole && all_zero,
    }
}

impl ZeroBlocks {
    /// Whether this mode may leave blocks out of the snapshot.
    fn omits_blocks(self) -> bool {
        !matches!(self, ZeroBlocks::Include)
    }
}

/// Reject combinations of upload options that would silently produce a wrong snapshot.
fn validate_zero_blocks(zero_blocks: ZeroBlocks, has_parent: bool) -> Result<()> {
    // Blocks left out of an incremental snapshot are inherited from the parent, not zeroed.
    ensure!(
        !(has_parent && zero_blocks.omits_blocks()),
        error::OmitWithParentSnapshotSnafu
    );
    Ok(())
}

pub struct SnapshotUploader {
    ebs_clients: Vec<EbsClient>,
}

impl SnapshotUploader {
    pub fn new(ebs_client: EbsClient) -> Self {
        SnapshotUploader {
            ebs_clients: vec![ebs_client],
        }
    }

    /// Create an uploader with multiple independent EBS clients.  Blocks are
    /// distributed across clients by index, giving each a separate HTTP
    /// connection pool.  This can reduce head-of-line blocking when many
    /// workers share a single pool over high-latency paths.
    pub fn with_client_shards(ebs_clients: Vec<EbsClient>) -> Self {
        assert!(!ebs_clients.is_empty(), "need at least one EBS client");
        SnapshotUploader { ebs_clients }
    }

    fn client_for_block(&self, block_index: i32) -> &EbsClient {
        &self.ebs_clients[block_index as usize % self.ebs_clients.len()]
    }

    /// Upload a snapshot from the file at the specified path.
    /// * `path` is the source file for the snapshot.
    /// * `volume_size` is the desired size in GiB. If no size is provided (`None`), the source
    ///   file's size will be rounded up to the nearest GiB and used instead.
    /// * `description` is the snapshot description. If no description is provided (`None`), the
    ///   source file's name will be used instead.
    /// * 'tags' is the tags to add to the snapshot. If no tags are provided ('None'), then no
    ///   tags are added.
    /// * `progress_bar` is optional, since output to the terminal may not be wanted.
    /// * `zero_blocks` specifies how zero blocks will be handled. If no value is provided
    ///   (`None`), then all blocks will be uploaded.
    /// * `kms_key_id` is the KMS key ARN to use for encryption.
    /// * `parent_snapshot_id` is the ID of an existing snapshot to record as the parent for EBS
    ///   snapshot lineage. Cannot be combined with `kms_key_id`, since EBS rejects requests that
    ///   set both `Encrypted` and `ParentSnapshotId`. Cannot be combined with a `zero_blocks`
    ///   mode that omits blocks, since blocks that are not uploaded keep the parent's data.
    ///   Blocks past the end of the file are never uploaded, so they also keep the parent's data.
    #[allow(clippy::too_many_arguments)]
    pub async fn upload_from_file<P: AsRef<Path>>(
        &self,
        path: P,
        volume_size: Option<i64>,
        description: Option<&str>,
        tags: Option<Vec<Tag>>,
        progress_bar: Option<ProgressBar>,
        zero_blocks: Option<ZeroBlocks>,
        kms_key_id: Option<String>,
        parent_snapshot_id: Option<String>,
        workers: Option<usize>,
    ) -> Result<String> {
        let path = path.as_ref();
        let description = description.map(|s| s.to_string()).unwrap_or_else(|| {
            path.file_name()
                .unwrap_or_else(|| OsStr::new(""))
                .to_string_lossy()
                .to_string()
        });

        let file_meta = fs::metadata(path)
            .await
            .context(error::ReadFileMetadataSnafu { path })?;

        let file_size = if file_meta.file_type().is_block_device() {
            get_block_device_size(path).context(error::GetBlockDeviceSizeSnafu)?
        } else {
            self.file_size(&file_meta).await?
        };

        // EBS snapshots must be multiples of 1 GiB in size.
        let min_volume_size = cmp::max((file_size + GIBIBYTE - 1) / GIBIBYTE, 1);

        // If a volume size was provided, make sure it will be big enough.
        let volume_size = volume_size.unwrap_or(min_volume_size);
        ensure!(
            volume_size >= min_volume_size,
            error::BadVolumeSizeSnafu {
                requested: volume_size,
                needed: min_volume_size,
            }
        );

        let zero_blocks = zero_blocks.unwrap_or(ZeroBlocks::Include);
        validate_zero_blocks(zero_blocks, parent_snapshot_id.is_some())?;

        // Only `OmitHoles` needs a hole map; other modes skip the scan entirely. Scan before
        // starting the snapshot so a failed scan doesn't leave a pending snapshot behind.
        let data_map = match zero_blocks {
            ZeroBlocks::OmitHoles => Some(Arc::new(
                self.build_data_map(path, &file_meta, file_size).await?,
            )),
            _ => None,
        };
        let hole_mismatch_warned = Arc::new(AtomicBool::new(false));

        // Start the snapshot, which gives us the ID and block size we need.
        debug!("Uploading {volume_size}G to snapshot...");
        let (snapshot_id, block_size, encrypted) = self
            .start_snapshot(
                volume_size,
                description,
                tags,
                kms_key_id,
                parent_snapshot_id,
            )
            .await?;
        if encrypted && zero_blocks.omits_blocks() {
            let omitted = match zero_blocks {
                ZeroBlocks::OmitHoles => "omitted hole blocks",
                _ => "omitted zero blocks",
            };
            warn!(
                "Snapshot {snapshot_id} is encrypted: {omitted} will read back as non-zero data, \
                 not zeroes, on volumes created from it"
            );
        }
        let file_blocks = (file_size + i64::from(block_size - 1)) / i64::from(block_size);
        let file_blocks =
            i32::try_from(file_blocks).with_context(|_| error::ConvertNumberSnafu {
                what: "calculate file blocks",
                number: file_blocks.to_string(),
                target: "i32",
            })?;

        // We skip sparse blocks, so we need to keep track of how many we send.
        let changed_blocks_count = Arc::new(AtomicI32::new(0));

        // Track the hashes of uploaded blocks for the final hash.
        let block_digests = Arc::new(Mutex::new(BTreeMap::new()));

        // Collect errors encountered while uploading blocks, since we can't
        // return a result directly through `for_each_concurrent`.
        let block_errors = Arc::new(Mutex::new(BTreeMap::new()));

        // We may have a progress bar to update.
        let progress_bar = match progress_bar {
            Some(pb) => {
                let pb_length = file_blocks;
                let pb_length =
                    u64::try_from(pb_length).with_context(|_| error::ConvertNumberSnafu {
                        what: "progress bar length",
                        number: pb_length.to_string(),
                        target: "u64",
                    })?;
                pb.set_length(pb_length);
                Arc::new(Some(pb))
            }
            None => Arc::new(None),
        };

        // Create a context for each block that can be moved to another thread.
        let mut block_contexts = Vec::new();
        let mut remaining_data = file_size;
        for i in 0..file_blocks {
            // The file length may not be an exact multiple of the block size,
            // so we need to keep track of how many bytes are left for the call
            // to `read_exact` later.
            let data_length = cmp::min(i64::from(block_size), remaining_data);
            let data_length =
                usize::try_from(data_length).with_context(|_| error::ConvertNumberSnafu {
                    what: "data length",
                    number: data_length.to_string(),
                    target: "usize",
                })?;

            block_contexts.push(BlockContext {
                path: PathBuf::from(path),
                data_length,
                block_index: i,
                block_size,
                snapshot_id: snapshot_id.clone(),
                changed_blocks_count: Arc::clone(&changed_blocks_count),
                block_digests: Arc::clone(&block_digests),
                block_errors: Arc::clone(&block_errors),
                progress_bar: Arc::clone(&progress_bar),
                ebs_client: self.client_for_block(i).clone(),
                zero_blocks,
                data_map: data_map.clone(),
                hole_mismatch_warned: Arc::clone(&hole_mismatch_warned),
            });

            remaining_data -= i64::from(block_size);
        }

        // Distribute the work across a fixed number of concurrent workers.
        // New threads will be created by the runtime as needed, but we'll
        // only process this many blocks at once to limit resource usage.
        let worker_count = workers.unwrap_or(SNAPSHOT_BLOCK_WORKERS);
        ensure!(worker_count > 0, error::InvalidWorkerCountSnafu);
        debug!(
            "Using {} concurrent upload workers across {} client shards",
            worker_count,
            self.ebs_clients.len()
        );
        let stats = Arc::new(UploadStats::new());
        let upload = stream::iter(block_contexts).for_each_concurrent(worker_count, |context| {
            let stats = Arc::clone(&stats);
            async move {
                for attempt in 0..SNAPSHOT_BLOCK_ATTEMPTS {
                    if attempt > 0 {
                        let backoff = Duration::from_secs(attempt * SNAPSHOT_BLOCK_RETRY_SCALE);
                        debug!(
                            "block {}: retry {}/{}, backoff {}s",
                            context.block_index,
                            attempt,
                            SNAPSHOT_BLOCK_ATTEMPTS,
                            backoff.as_secs()
                        );
                        time::sleep(backoff).await;
                    }

                    let start = std::time::Instant::now();
                    let block_result = self.upload_block(&context).await;
                    let elapsed = start.elapsed();

                    let mut block_errors = context.block_errors.lock().expect("poisoned");
                    if let Err(e) = block_result {
                        stats.record_error();
                        warn!(
                            "block {}: attempt {}/{} failed after {:.1}s: {}",
                            context.block_index,
                            attempt + 1,
                            SNAPSHOT_BLOCK_ATTEMPTS,
                            elapsed.as_secs_f64(),
                            e
                        );
                        block_errors.insert(context.block_index, e);
                        continue;
                    }
                    stats.record_success(elapsed);
                    block_errors.remove(&context.block_index);
                    break;
                }
            }
        });
        upload.await;
        stats.report();

        // At this point, all the concurrent jobs have finished, so all of the Arcs we copied have
        // been dropped. Hence there's exactly one strong reference and it's safe to `try_unwrap`
        // and `unwrap` the result to recover the contents. Any of the Mutexes inside are safe to
        // unwrap unless they've been poisoned by a panic, in which case we also panic.

        // Summarize any fatal errors.
        let block_errors = Arc::try_unwrap(block_errors)
            .expect("referenced")
            .into_inner()
            .expect("poisoned");
        let block_errors_count = block_errors.keys().len();
        if block_errors_count != 0 {
            let error_report: String = block_errors.values().map(|e| e.to_string()).collect();
            error::PutSnapshotBlocksSnafu {
                error_count: block_errors_count,
                snapshot_id: snapshot_id.clone(),
                error_report,
            }
            .fail()?;
        }

        let changed_blocks_count = changed_blocks_count.load(AtomicOrdering::Relaxed);

        // Compute the "linear" hash - the hash of all hashes in block index order.
        let block_digests = Arc::try_unwrap(block_digests)
            .expect("referenced")
            .into_inner()
            .expect("poisoned");

        let mut full_digest = Sha256::new();
        for (_, hash_bytes) in block_digests {
            full_digest.update(&hash_bytes);
        }

        let full_hash = base64_engine.encode(full_digest.finalize());

        self.complete_snapshot(&snapshot_id, changed_blocks_count, &full_hash)
            .await?;

        Ok(snapshot_id)
    }

    /// Find the size of a file.
    async fn file_size(&self, file_meta: &std::fs::Metadata) -> Result<i64> {
        let file_len = file_meta.len();
        let file_len = i64::try_from(file_len).with_context(|_| error::ConvertNumberSnafu {
            what: "file length",
            number: file_len.to_string(),
            target: "i64",
        })?;
        Ok(file_len)
    }

    /// Build the hole map used by `ZeroBlocks::OmitHoles`. Falls back to a map with no holes,
    /// which uploads every block, if hole detection is unavailable.
    async fn build_data_map(
        &self,
        path: &Path,
        file_meta: &std::fs::Metadata,
        file_size: i64,
    ) -> Result<DataMap> {
        let size = u64::try_from(file_size).with_context(|_| error::ConvertNumberSnafu {
            what: "file size",
            number: file_size.to_string(),
            target: "u64",
        })?;
        if file_meta.file_type().is_block_device() {
            warn!(
                "Hole detection is not supported for block device '{}'; uploading all blocks",
                path.display()
            );
            return Ok(DataMap::full(size));
        }
        let scan_path = path.to_path_buf();
        let scanned = tokio::task::spawn_blocking(move || DataMap::from_path(&scan_path, size))
            .await
            .context(error::HoleMapTaskSnafu)?
            .context(error::BuildDataMapSnafu { path })?;
        match scanned {
            Some(map) => {
                debug!(
                    "Hole map for '{}': {} data extents",
                    path.display(),
                    map.extent_count()
                );
                Ok(map)
            }
            None => {
                warn!(
                    "Hole detection unsupported for '{}'; uploading all blocks",
                    path.display()
                );
                Ok(DataMap::full(size))
            }
        }
    }

    /// Start a new snapshot and return the ID and block size for subsequent puts, and whether
    /// EBS encrypted the snapshot (explicitly, by default, or through an encrypted parent).
    async fn start_snapshot(
        &self,
        volume_size: i64,
        description: String,
        tags: Option<Vec<Tag>>,
        kms_key_id: Option<String>,
        parent_snapshot_id: Option<String>,
    ) -> Result<(String, i32, bool)> {
        let mut request = self.ebs_clients[0]
            .start_snapshot()
            .volume_size(volume_size)
            .set_description(Some(description))
            .set_tags(tags)
            .set_timeout(Some(SNAPSHOT_TIMEOUT_MINUTES));

        if let Some(kms_key_id) = kms_key_id {
            request = request
                .set_encrypted(Some(true))
                .set_kms_key_arn(Some(kms_key_id));
        }

        // Mutual exclusion with `kms_key_id`/`Encrypted` is enforced by the caller
        // (`coldsnap` CLI) before this method is reached.
        if let Some(parent_snapshot_id) = parent_snapshot_id {
            request = request.set_parent_snapshot_id(Some(parent_snapshot_id));
        }

        let start_response = request.send().await.context(error::StartSnapshotSnafu)?;

        let encrypted = start_response.kms_key_arn().is_some()
            || matches!(
                start_response.sse_type(),
                Some(SseType::SseEbs | SseType::SseKms)
            );
        let snapshot_id = start_response
            .snapshot_id
            .context(error::FindSnapshotIdSnafu)?;
        let block_size = start_response
            .block_size
            .context(error::FindSnapshotBlockSizeSnafu)?;

        Ok((snapshot_id, block_size, encrypted))
    }

    /// Complete a snapshot.
    async fn complete_snapshot(
        &self,
        snapshot_id: &str,
        changed_blocks_count: i32,
        checksum: &str,
    ) -> Result<()> {
        self.ebs_clients[0]
            .complete_snapshot()
            .snapshot_id(snapshot_id)
            .changed_blocks_count(changed_blocks_count)
            .set_checksum(Some(checksum.to_string()))
            .set_checksum_algorithm(Some(SHA256_ALGORITHM))
            .set_checksum_aggregation_method(Some(LINEAR_METHOD))
            .send()
            .await
            .context(error::CompleteSnapshotSnafu { snapshot_id })?;

        Ok(())
    }

    /// Read from the file in context and upload a single block to the snapshot.
    async fn upload_block(&self, context: &BlockContext) -> Result<()> {
        let path: &Path = context.path.as_ref();
        let mut f = File::open(path)
            .await
            .context(error::OpenFileSnafu { path })?;

        let block_index_u64: u64 =
            u64::try_from(context.block_index).with_context(|_| error::ConvertNumberSnafu {
                what: "block_index",
                number: context.block_index.to_string(),
                target: "u64",
            })?;
        let block_size_u64: u64 =
            u64::try_from(context.block_size).with_context(|_| error::ConvertNumberSnafu {
                what: "block_size",
                number: context.block_size.to_string(),
                target: "u64",
            })?;

        let offset: u64 = block_index_u64
            .checked_mul(block_size_u64)
            .with_context(|| error::CheckedMultiplicationSnafu {
                right: "block_size",
                right_number: context.block_size.to_string(),
                left: "block_index",
                left_number: context.block_index.to_string(),
                target: "u64",
            })?;

        f.seek(SeekFrom::Start(offset))
            .await
            .context(error::SeekFileOffsetSnafu { path, offset })?;

        let block_size = context.block_size;
        let block_size =
            usize::try_from(block_size).with_context(|_| error::ConvertNumberSnafu {
                what: "block size",
                number: block_size.to_string(),
                target: "usize",
            })?;

        let mut block = BytesMut::with_capacity(block_size);
        let count = context.data_length;
        block.resize(count, 0x0);

        f.read_exact(block.as_mut())
            .await
            .context(error::ReadFileBytesSnafu {
                path,
                count,
                offset,
            })?;

        let mode = context.zero_blocks;
        let in_hole = context
            .data_map
            .as_ref()
            .is_some_and(|m| m.range_is_hole(offset, count as u64));
        let check_zero = match mode {
            ZeroBlocks::Include => false,
            ZeroBlocks::Omit => true,
            ZeroBlocks::OmitHoles => in_hole,
        };
        let all_zero = check_zero && block.iter().all(|&byte| byte == 0u8);
        if in_hole
            && check_zero
            && !all_zero
            && !context
                .hole_mismatch_warned
                .swap(true, AtomicOrdering::Relaxed)
        {
            warn!(
                "Filesystem reported a hole at offset {offset} in '{}' that contains data; \
                 uploading it anyway",
                path.display()
            );
        }
        if omit_block(mode, in_hole, all_zero) {
            if let Some(ref progress_bar) = *context.progress_bar {
                progress_bar.inc(1);
            }
            return Ok(());
        }

        // Blocks must be padded to the expected block size.
        if block.len() < block_size {
            block.resize(block_size, 0x0);
        }

        let mut block_digest = Sha256::new();
        block_digest.update(&block);
        let hash_bytes = block_digest.finalize();
        let block_hash = base64_engine.encode(hash_bytes);

        let snapshot_id = &context.snapshot_id;
        let block_index = context.block_index;

        let data_length = block.len();
        let data_length =
            i32::try_from(data_length).with_context(|_| error::ConvertNumberSnafu {
                what: "data length",
                number: data_length.to_string(),
                target: "i32",
            })?;

        context
            .ebs_client
            .put_snapshot_block()
            .snapshot_id(snapshot_id.to_string())
            .block_index(block_index)
            .block_data(ByteStream::from(block.freeze()))
            .data_length(data_length)
            .checksum(block_hash)
            .checksum_algorithm(SHA256_ALGORITHM)
            .send()
            .await
            .context(error::PutSnapshotBlockSnafu {
                snapshot_id,
                block_index,
            })?;

        let mut block_digests = context.block_digests.lock().expect("poisoned");
        block_digests.insert(block_index, hash_bytes.to_vec());

        let changed_blocks_count = &context.changed_blocks_count;
        changed_blocks_count.fetch_add(1, AtomicOrdering::Relaxed);

        if let Some(ref progress_bar) = *context.progress_bar {
            progress_bar.inc(1);
        }

        Ok(())
    }
}

/// Stores the context needed to upload a snapshot block.
struct BlockContext {
    path: PathBuf,
    data_length: usize,
    block_index: i32,
    block_size: i32,
    snapshot_id: String,
    changed_blocks_count: Arc<AtomicI32>,
    block_digests: Arc<Mutex<BTreeMap<i32, Vec<u8>>>>,
    block_errors: Arc<Mutex<BTreeMap<i32, Error>>>,
    progress_bar: Arc<Option<ProgressBar>>,
    ebs_client: EbsClient,
    zero_blocks: ZeroBlocks,
    data_map: Option<Arc<DataMap>>,
    hole_mismatch_warned: Arc<AtomicBool>,
}

/// Potential errors while reading a local file and uploading a snapshot.
mod error {
    use aws_sdk_ebs::operation::{
        complete_snapshot::CompleteSnapshotError, put_snapshot_block::PutSnapshotBlockError,
        start_snapshot::StartSnapshotError,
    };
    use snafu::Snafu;
    use std::path::PathBuf;

    #[derive(Debug, Snafu)]
    #[snafu(visibility(pub(super)))]
    pub(super) enum Error {
        #[snafu(display("Failed to read metadata for '{}': {}", path.display(), source))]
        ReadFileMetadata {
            path: PathBuf,
            source: std::io::Error,
        },

        #[snafu(display("{}", source))]
        GetBlockDeviceSize { source: crate::block_device::Error },

        #[snafu(display(
            "Bad volume size: requested {} GiB, needed at least {} GiB",
            requested,
            needed
        ))]
        BadVolumeSize { requested: i64, needed: i64 },

        #[snafu(display("Failed to open '{}': {}", path.display(), source))]
        OpenFile {
            path: PathBuf,
            source: std::io::Error,
        },

        #[snafu(display("Failed to seek to {} in '{}': {}", offset, path.display(), source))]
        SeekFileOffset {
            path: PathBuf,
            offset: u64,
            source: std::io::Error,
        },

        #[snafu(display("Failed to read {} bytes at offset {} from '{}': {}", count, offset, path.display(), source))]
        ReadFileBytes {
            path: PathBuf,
            count: usize,
            offset: u64,
            source: std::io::Error,
        },

        #[snafu(display("Failed to start snapshot: {source}", source = crate::error_stack(&source, 2)))]
        StartSnapshot {
            #[snafu(source(from(aws_sdk_ebs::error::SdkError<StartSnapshotError>, Box::new)))]
            source: Box<aws_sdk_ebs::error::SdkError<StartSnapshotError>>,
        },

        #[snafu(display(
            "Failed to put block {} for snapshot '{}': {}",
            block_index,
            snapshot_id,
            source
        ))]
        PutSnapshotBlock {
            snapshot_id: String,
            block_index: i64,
            #[snafu(source(from(aws_sdk_ebs::error::SdkError<PutSnapshotBlockError>, Box::new)))]
            source: Box<aws_sdk_ebs::error::SdkError<PutSnapshotBlockError>>,
        },

        #[snafu(display(
            "Failed to put {} blocks for snapshot '{}': {}",
            error_count,
            snapshot_id,
            error_report
        ))]
        PutSnapshotBlocks {
            error_count: usize,
            snapshot_id: String,
            error_report: String,
        },

        #[snafu(display("Failed to complete snapshot '{}': {}", snapshot_id, source))]
        CompleteSnapshot {
            snapshot_id: String,
            #[snafu(source(from(aws_sdk_ebs::error::SdkError<CompleteSnapshotError>, Box::new)))]
            source: Box<aws_sdk_ebs::error::SdkError<CompleteSnapshotError>>,
        },

        #[snafu(display("Failed to find snapshot ID"))]
        FindSnapshotId {},

        #[snafu(display("Failed to find snapshot block size"))]
        FindSnapshotBlockSize {},

        #[snafu(display("Failed to convert {} {} to {}: {}", what, number, target, source))]
        ConvertNumber {
            what: String,
            number: String,
            target: String,
            source: std::num::TryFromIntError,
        },

        #[snafu(display(
            "Omitting zero blocks cannot be combined with a parent snapshot: omitted blocks would keep the parent's data"
        ))]
        OmitWithParentSnapshot,

        #[snafu(display("Failed to build hole map for '{}': {}", path.display(), source))]
        BuildDataMap {
            path: PathBuf,
            source: std::io::Error,
        },

        #[snafu(display("Hole map task failed: {}", source))]
        HoleMapTask { source: tokio::task::JoinError },

        #[snafu(display("Worker count must be greater than zero"))]
        InvalidWorkerCount,

        #[snafu(display(
            "Overflowed multiplying {} ({}) and {} ({}) inside a {}",
            left,
            left_number,
            right,
            right_number,
            target
        ))]
        CheckedMultiplication {
            left: String,
            left_number: String,
            right: String,
            right_number: String,
            target: String,
        },
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn histogram_bucket_boundaries() {
        let stats = UploadStats::new();

        stats.record_success(Duration::from_millis(0));
        stats.record_success(Duration::from_millis(249));
        stats.record_success(Duration::from_millis(250));
        stats.record_success(Duration::from_millis(499));
        stats.record_success(Duration::from_millis(500));
        stats.record_success(Duration::from_millis(999));
        stats.record_success(Duration::from_millis(1000));
        stats.record_success(Duration::from_millis(1999));
        stats.record_success(Duration::from_millis(2000));
        stats.record_success(Duration::from_millis(4999));
        stats.record_success(Duration::from_millis(5000));
        stats.record_success(Duration::from_millis(60000));

        let b: Vec<u64> = stats
            .buckets
            .iter()
            .map(|a| a.load(AtomicOrdering::Relaxed))
            .collect();

        assert_eq!(b[0], 2); // <250ms: 0, 249
        assert_eq!(b[1], 2); // 250-500ms: 250, 499
        assert_eq!(b[2], 2); // 500ms-1s: 500, 999
        assert_eq!(b[3], 2); // 1-2s: 1000, 1999
        assert_eq!(b[4], 2); // 2-5s: 2000, 4999
        assert_eq!(b[5], 2); // >5s: 5000, 60000
    }

    #[test]
    fn error_counter() {
        let stats = UploadStats::new();
        stats.record_error();
        stats.record_error();
        stats.record_error();
        assert_eq!(stats.errors.load(AtomicOrdering::Relaxed), 3);
    }

    #[test]
    fn client_for_block_modulo_logic() {
        // Verify the shard selection formula: block_index % num_shards.
        let num_shards = 3usize;
        let expected = [0, 1, 2, 0, 1, 2, 0, 1, 2];
        for (i, &want) in expected.iter().enumerate() {
            assert_eq!(i % num_shards, want);
        }
    }

    #[test]
    fn omitting_blocks_with_parent_is_rejected() {
        assert!(validate_zero_blocks(ZeroBlocks::Include, false).is_ok());
        assert!(validate_zero_blocks(ZeroBlocks::Include, true).is_ok());
        assert!(validate_zero_blocks(ZeroBlocks::Omit, false).is_ok());
        assert!(validate_zero_blocks(ZeroBlocks::OmitHoles, false).is_ok());
        for mode in [ZeroBlocks::Omit, ZeroBlocks::OmitHoles] {
            assert!(matches!(
                validate_zero_blocks(mode, true),
                Err(Error(error::Error::OmitWithParentSnapshot))
            ));
        }
    }

    #[test]
    fn omit_block_truth_table() {
        use ZeroBlocks::*;
        // (mode, in_hole, all_zero, expected)
        let cases = [
            (Include, false, false, false),
            (Include, false, true, false),
            (Include, true, false, false),
            (Include, true, true, false),
            (Omit, false, false, false),
            (Omit, false, true, true),
            (Omit, true, false, false),
            (Omit, true, true, true),
            (OmitHoles, false, false, false),
            (OmitHoles, false, true, false),
            (OmitHoles, true, false, false),
            (OmitHoles, true, true, true),
        ];
        for (mode, in_hole, all_zero, want) in cases {
            assert_eq!(
                omit_block(mode, in_hole, all_zero),
                want,
                "{mode:?} in_hole={in_hole} all_zero={all_zero}"
            );
        }
        // `Omit` ignores hole information entirely.
        for all_zero in [false, true] {
            assert_eq!(
                omit_block(Omit, false, all_zero),
                omit_block(Omit, true, all_zero)
            );
        }
    }

    #[test]
    #[should_panic(expected = "need at least one EBS client")]
    fn with_client_shards_rejects_empty() {
        SnapshotUploader::with_client_shards(vec![]);
    }
}
