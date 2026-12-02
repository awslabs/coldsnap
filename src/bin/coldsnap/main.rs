// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

/*!
`coldsnap` is a command-line interface that uses the Amazon EBS direct APIs to upload and download
snapshots.
*/

use argh::FromArgs;
use aws_config::default_provider::credentials::DefaultCredentialsChain;
use aws_config::default_provider::region::DefaultRegionChain;
use aws_config::retry::RetryConfig;
use aws_config::timeout::TimeoutConfig;
use aws_sdk_ebs::types::Tag;
use aws_sdk_ebs::Client as EbsClient;
use aws_sdk_ec2::Client as Ec2Client;
use aws_types::app_name::AppName;
use aws_types::region::Region;
use aws_types::SdkConfig;
use coldsnap::{
    CheckpointBehavior, SnapshotDownloader, SnapshotUploader, SnapshotWaiter, UploadZeroBlocks,
    WaitParams,
};
use env_logger::{Builder, Env};
use indicatif::{ProgressBar, ProgressStyle};
use log::{debug, LevelFilter};
use snafu::{ensure, ResultExt};
use std::path::PathBuf;
use std::time::Duration;

type Result<T> = std::result::Result<T, error::Error>;

#[tokio::main]
// Returning a Result from main makes it print a Debug representation of the error, but with Snafu
// we have nice Display representations of the error, so we wrap "main" (run) and print any error.
// https://github.com/shepmaster/snafu/issues/110
async fn main() {
    if let Err(e) = run().await {
        eprintln!("{e}");
        std::process::exit(1);
    }
}

async fn run() -> Result<()> {
    let args: Args = argh::from_env();
    init_logger(args.verbose);

    let client_config = build_client_config(args.region, args.profile, args.endpoint).await;

    match args.subcommand {
        SubCommand::Download(download_args) => {
            let client = EbsClient::new(&client_config);
            let downloader = SnapshotDownloader::new(client);
            ensure!(
                download_args.file.file_name().is_some(),
                error::ValidateFilenameSnafu {
                    path: download_args.file
                }
            );
            ensure!(
                download_args.force || !download_args.file.exists(),
                error::FileExistsSnafu {
                    path: download_args.file
                }
            );

            let progress_bar = build_progress_bar(download_args.no_progress, "Downloading");
            let checkpoint = match (download_args.checkpoint, download_args.keep_checkpoint) {
                (false, _) => None,
                (true, false) => Some(CheckpointBehavior::Enable),
                (true, true) => Some(CheckpointBehavior::EnableAndKeep),
            };
            ensure!(
                download_args.workers != Some(0),
                error::InvalidWorkerCountSnafu
            );

            debug!(
                "Downloading snapshot {} to {}",
                download_args.snapshot_id,
                download_args.file.display()
            );
            downloader
                .download_to_file(
                    &download_args.snapshot_id,
                    &download_args.file,
                    progress_bar?,
                    checkpoint,
                    download_args.workers,
                )
                .await
                .context(error::DownloadSnapshotSnafu)?;
        }

        SubCommand::Upload(upload_args) => {
            ensure!(
                upload_args.workers != Some(0),
                error::InvalidWorkerCountSnafu
            );
            ensure!(
                upload_args.client_shards != Some(0),
                error::InvalidClientShardsSnafu
            );

            let num_shards = upload_args.client_shards.unwrap_or(1);
            let uploader = if num_shards <= 1 {
                SnapshotUploader::new(EbsClient::new(&client_config))
            } else {
                debug!("Creating {} EBS client shards", num_shards);
                let clients = (0..num_shards)
                    .map(|_| EbsClient::new(&client_config))
                    .collect();
                SnapshotUploader::with_client_shards(clients)
            };
            ensure!(
                upload_args.file.file_name().is_some(),
                error::ValidateFilenameSnafu {
                    path: upload_args.file
                }
            );
            ensure!(
                upload_args.file.exists(),
                error::FileDoesNotExistSnafu {
                    path: upload_args.file
                }
            );
            ensure!(
                !(upload_args.parent_snapshot_id.is_some() && upload_args.kms_key_id.is_some()),
                error::ParentAndKmsSnafu
            );

            let progress_bar = build_progress_bar(upload_args.no_progress, "Uploading");
            let zero_blocks =
                resolve_zero_blocks(upload_args.omit_zero_blocks, upload_args.detect_holes)?;

            debug!("Uploading {}", upload_args.file.display());
            let snapshot_id = uploader
                .upload_from_file(
                    &upload_args.file,
                    upload_args.volume_size,
                    upload_args.description.as_deref(),
                    Some(upload_args.tag),
                    progress_bar?,
                    zero_blocks,
                    upload_args.kms_key_id,
                    upload_args.parent_snapshot_id,
                    upload_args.workers,
                )
                .await
                .context(error::UploadSnapshotSnafu)?;
            println!("{snapshot_id}");
            if upload_args.wait {
                debug!(
                    "{} uploaded as snapshot {}, waiting for snapshot to be ready...",
                    snapshot_id,
                    upload_args.file.display()
                );
                let client = Ec2Client::new(&client_config);
                let waiter = SnapshotWaiter::new(client);
                waiter
                    .wait_for_completed(&snapshot_id)
                    .await
                    .context(error::WaitSnapshotSnafu)?;
            }
        }

        SubCommand::Wait(wait_args) => {
            let client = Ec2Client::new(&client_config);
            let waiter = SnapshotWaiter::new(client);
            let wait_params = WaitParams::new(
                wait_args.desired_status,
                wait_args.successes_required,
                wait_args.max_attempts,
                wait_args.seconds_between_attempts,
            );
            debug!(
                "Waiting for snapshot {} to reach '{}'...",
                wait_args.snapshot_id, wait_params.state
            );
            waiter
                .wait(wait_args.snapshot_id, wait_params)
                .await
                .context(error::WaitSnapshotSnafu)?;
        }
    }
    Ok(())
}

/// Create a progress bar to show status of snapshot blocks, if wanted.
fn build_progress_bar(no_progress: bool, verb: &str) -> Result<Option<ProgressBar>> {
    if no_progress {
        return Ok(None);
    }
    let progress_bar = ProgressBar::new(0);
    progress_bar.set_style(
        ProgressStyle::default_bar()
            .template(&["  ", verb, "  [{bar:50.white/black}] {pos}/{len} ({eta})"].concat())
            .context(error::ProgressBarTemplateSnafu)?
            .progress_chars("=> "),
    );
    Ok(Some(progress_bar))
}

/// Create a config to build an AWS SDK client
async fn build_client_config(
    region: Option<String>,
    profile: Option<String>,
    endpoint: Option<String>,
) -> SdkConfig {
    let app_name =
        AppName::new(format!("coldsnap-{}", env!("CARGO_PKG_VERSION"))).expect("valid app name");
    let mut config = aws_config::from_env().app_name(app_name);

    config = match (region, &profile) {
        (Some(region), Some(profile)) => {
            let region = Region::new(region);
            config.region(region.clone()).credentials_provider(
                DefaultCredentialsChain::builder()
                    .profile_name(profile)
                    .region(region.clone())
                    .build()
                    .await,
            )
        }
        (Some(region), None) => {
            let region = Region::new(region);
            config.region(region.clone()).credentials_provider(
                DefaultCredentialsChain::builder()
                    .region(region.clone())
                    .build()
                    .await,
            )
        }
        (None, Some(profile)) => {
            let region = DefaultRegionChain::builder()
                .profile_name(profile)
                .build()
                .region()
                .await;
            config.region(region.clone()).credentials_provider(
                DefaultCredentialsChain::builder()
                    .profile_name(profile)
                    .region(region.clone())
                    .build()
                    .await,
            )
        }
        (None, None) => config,
    };

    if let Some(endpoint) = &endpoint {
        config = config.endpoint_url(endpoint);
    }

    // The AWS SDK does not set response or per-attempt timeouts by default.
    // Without these, a request that sends its body but never receives a response
    // will block the worker indefinitely.
    config = config
        .timeout_config(
            TimeoutConfig::builder()
                .read_timeout(Duration::from_secs(12))
                .operation_attempt_timeout(Duration::from_secs(20))
                .operation_timeout(Duration::from_secs(120))
                .build(),
        )
        // Disable SDK-level retries; coldsnap already has its own per-block retry
        // loop with backoff.  Layering SDK retries on top of that leads to excessive
        // total attempts and unpredictable wall-clock time.
        .retry_config(RetryConfig::standard().with_max_attempts(1));

    config.load().await
}

/// Initializes the logger and sets logging level based on input.
fn init_logger(verbose: bool) {
    let log_level = if verbose {
        LevelFilter::Debug
    } else {
        LevelFilter::Info
    };

    // Set the default for everything to "error" unless RUST_LOG has been set to something else.
    Builder::from_env(Env::default().default_filter_or("error"))
        .format_timestamp(None)
        .format_target(false)
        // Set our own logging to what has been requested.
        .filter(Some("coldsnap"), log_level)
        .init();
}

#[derive(FromArgs, PartialEq, Debug)]
/// Work with snapshots through the Amazon EBS direct APIs.
struct Args {
    #[argh(subcommand)]
    subcommand: SubCommand,

    #[argh(option)]
    /// the region to use
    region: Option<String>,

    #[argh(option)]
    /// overrides the endpoint resolver used for all AWS Services
    endpoint: Option<String>,

    #[argh(option)]
    /// the profile to use
    profile: Option<String>,

    #[argh(switch)]
    /// enable verbose logging output
    verbose: bool,
}

#[derive(FromArgs, PartialEq, Debug)]
#[argh(subcommand)]
enum SubCommand {
    Download(DownloadArgs),
    Upload(UploadArgs),
    Wait(WaitArgs),
}

#[derive(FromArgs, PartialEq, Debug)]
#[argh(subcommand, name = "download")]
/// Download an EBS snapshot into a local file.
struct DownloadArgs {
    #[argh(positional)]
    snapshot_id: String,

    #[argh(positional)]
    file: PathBuf,

    #[argh(switch)]
    /// overwrite an existing file
    force: bool,

    #[argh(switch)]
    /// disable the progress bar
    no_progress: bool,

    #[argh(switch)]
    /// enable checkpointing for resumable downloads
    checkpoint: bool,

    #[argh(switch)]
    /// keep checkpoint files after successful download (for debugging)
    keep_checkpoint: bool,

    #[argh(option)]
    /// number of concurrent download workers (default: 64)
    workers: Option<usize>,
}

/// Turn a user-specified tag string into a Tag object. Tags must start with 'KEY=' and
/// denote the tag value with ',Value='.
fn tag_from_str(input: &str) -> std::result::Result<Tag, String> {
    const KEY_DELIMITER: &str = "Key=";
    const VALUE_DELIMITER: &str = ",Value=";

    if !input.starts_with(KEY_DELIMITER) {
        return Err(format!("Tag inputs must start with '{KEY_DELIMITER}'").to_string());
    }

    if !input.contains(VALUE_DELIMITER) {
        return Err(
            format!("Tag inputs must contain value entry with '{VALUE_DELIMITER}'").to_string(),
        );
    }

    //We have already validated the input contains both delimiters so there is no panic risk for unwrapping directly.
    let (key, val) = input
        .split_once(KEY_DELIMITER)
        .unwrap()
        .1
        .split_once(VALUE_DELIMITER)
        .unwrap();

    if key.is_empty() {
        return Err("Tag inputs must contain a non-empty key entry".to_string());
    }
    Ok(Tag::builder().key(key).value(val).build())
}

/// Map the mutually exclusive zero-block CLI switches to an upload mode.
fn resolve_zero_blocks(omit: bool, detect_holes: bool) -> Result<Option<UploadZeroBlocks>> {
    match (omit, detect_holes) {
        (true, true) => error::ConflictingZeroBlockModesSnafu.fail(),
        (true, false) => Ok(Some(UploadZeroBlocks::Omit)),
        (false, true) => Ok(Some(UploadZeroBlocks::OmitHoles)),
        (false, false) => Ok(None),
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn resolve_zero_blocks_modes() {
        assert_eq!(resolve_zero_blocks(false, false).unwrap(), None);
        assert_eq!(
            resolve_zero_blocks(true, false).unwrap(),
            Some(UploadZeroBlocks::Omit)
        );
        assert_eq!(
            resolve_zero_blocks(false, true).unwrap(),
            Some(UploadZeroBlocks::OmitHoles)
        );
        assert!(matches!(
            resolve_zero_blocks(true, true),
            Err(error::Error::ConflictingZeroBlockModes)
        ));
    }

    #[test]
    fn valid_tag_inputs() {
        for input in [
            "Key=A,Value=",
            "Key=A,Value=B",
            "Key=A C,Value=D C",
            "Key=Key=,Value=Value=",
            "Key=A1+-=._:/@,,Value=B1+-=._:/@,",
        ] {
            assert!(tag_from_str(input).is_ok());
        }
    }

    #[test]
    fn invalid_tag_inputs() {
        for input in [
            "Key=A",
            ",Value=B",
            "Key=,Value=B",
            "Kay=A,Value=B",
            "Key=A,value=B",
            "Kay=A,Key=A,Value=B",
        ] {
            assert!(tag_from_str(input).is_err());
        }
    }
}

#[derive(FromArgs, PartialEq, Debug)]
#[argh(subcommand, name = "upload")]
/// Upload a local file into an EBS snapshot.
struct UploadArgs {
    #[argh(positional)]
    file: PathBuf,

    #[argh(option)]
    /// the size of the volume
    volume_size: Option<i64>,

    #[argh(option)]
    /// the description for the snapshot
    description: Option<String>,

    #[argh(option, from_str_fn(tag_from_str))]
    /// a tag for the snapshot
    tag: Vec<Tag>,

    #[argh(option)]
    /// KMS key ARN to use for encryption.
    kms_key_id: Option<String>,

    #[argh(option)]
    /// ID of an existing snapshot to record as the parent for EBS snapshot lineage; cannot be combined with --kms-key-id, --omit-zero-blocks or --detect-holes
    parent_snapshot_id: Option<String>,

    #[argh(switch)]
    /// disable the progress bar
    no_progress: bool,

    #[argh(switch)]
    /// wait for snapshot to be in "completed" state
    wait: bool,

    #[argh(switch)]
    /// omit blocks of all zeros when uploading; omitted blocks read back as non-zero data on encrypted volumes created from the snapshot
    omit_zero_blocks: bool,

    #[argh(switch)]
    /// omit only filesystem holes (FIEMAP, else SEEK_HOLE); written zero blocks are uploaded. Requires the image's original sparseness; mutually exclusive with --omit-zero-blocks and --parent-snapshot-id
    detect_holes: bool,

    #[argh(option)]
    /// number of concurrent upload workers (default: 64)
    workers: Option<usize>,

    #[argh(option)]
    /// number of independent EBS clients for higher-concurrency uploads (default: 1)
    client_shards: Option<usize>,
}

/// Turn a user-specified duration in seconds into a Duration object, for argh parsing.
fn seconds_from_str(input: &str) -> std::result::Result<Duration, String> {
    let seconds: u64 = input
        .parse()
        .map_err(|e: std::num::ParseIntError| e.to_string())?;
    Ok(Duration::from_secs(seconds))
}

#[derive(FromArgs, PartialEq, Debug)]
#[argh(subcommand, name = "wait")]
/// Wait for an EBS snapshot to be in a desired state.
struct WaitArgs {
    #[argh(positional)]
    /// the ID of the snapshot to wait for
    snapshot_id: String,

    #[argh(option)]
    /// the desired status to wait for, like "completed"
    desired_status: Option<String>,

    #[argh(option)]
    /// the number of successful checks in a row to consider the wait completed
    successes_required: Option<u8>,

    #[argh(option)]
    /// check at most this many times before giving up
    max_attempts: Option<u8>,

    #[argh(option, from_str_fn(seconds_from_str))]
    /// wait this many seconds between queries to check snapshot status
    seconds_between_attempts: Option<Duration>,
}

/// Potential errors during `coldsnap` execution.
mod error {
    use snafu::Snafu;

    #[derive(Debug, Snafu)]
    #[snafu(visibility(pub(super)))]
    pub(super) enum Error {
        #[snafu(display("Failed to download snapshot: {}", source))]
        DownloadSnapshot { source: coldsnap::DownloadError },

        #[snafu(display("Refusing to overwrite existing file '{}' without --force", path.display()))]
        FileExists { path: std::path::PathBuf },

        #[snafu(display("Snapshot source file '{}' does not exist", path.display()))]
        FileDoesNotExist { path: std::path::PathBuf },

        #[snafu(display("Failed to parse progress style template: {}", source))]
        ProgressBarTemplate {
            source: indicatif::style::TemplateError,
        },

        #[snafu(display("Failed to upload snapshot: {}", source))]
        UploadSnapshot { source: coldsnap::UploadError },

        #[snafu(display("Failed to validate filename '{}'", path.display()))]
        ValidateFilename { path: std::path::PathBuf },

        #[snafu(display("Failed to wait for snapshot: {}", source))]
        WaitSnapshot { source: coldsnap::WaitError },

        #[snafu(display("--workers must be greater than zero"))]
        InvalidWorkerCount,

        #[snafu(display("--client-shards must be greater than zero"))]
        InvalidClientShards,

        #[snafu(display("--parent-snapshot-id and --kms-key-id cannot be used together (EBS StartSnapshot rejects Encrypted + ParentSnapshotId)"))]
        ParentAndKms,

        #[snafu(display("--omit-zero-blocks and --detect-holes cannot be used together"))]
        ConflictingZeroBlockModes,
    }
}
