use anyhow::Result;
use clap::Parser;

mod cli;
mod config;
mod error;
mod server;
mod storage;

#[derive(Parser)]
#[command(
    name = "pcloudfs",
    version,
    about = "Multi-cloud object storage on pCloud with S3 API, WebDAV, and NFS",
    long_about = "pCloudFS is an object storage service like MinIO that uses pCloud \
                   accounts as the backing store. Objects are distributed across \
                   multiple pCloud accounts accessed via OAuth tokens. The service \
                   exposes S3-compatible, WebDAV, and NFS interfaces."
)]
enum Cli {
    /// Start the pCloudFS daemon
    Serve(cli::serve::ServeArgs),
    /// Initialize config and database
    Init(cli::init::InitArgs),
    /// Validate configuration and check all accounts
    Check,
    /// Manage configuration
    Config(cli::config_cmd::ConfigArgs),
    /// Manage pCloud accounts
    Account(cli::account_cmd::AccountArgs),
    /// Manage buckets
    Bucket(cli::bucket_cmd::BucketArgs),
    /// Manage objects
    Object(cli::object_cmd::ObjectArgs),
    /// Manage shard distribution
    Shard(cli::shard_cmd::ShardArgs),
    /// Show daemon health and account stats
    Status,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "pcloudfs=info".into()),
        )
        .init();

    let cli = Cli::parse();

    match cli {
        Cli::Serve(args) => cli::serve::run(args).await?,
        Cli::Init(args) => cli::init::run(args)?,
        Cli::Check => cli::status::run_check().await?,
        Cli::Config(args) => cli::config_cmd::run(args)?,
        Cli::Account(args) => cli::account_cmd::run(args).await?,
        Cli::Bucket(args) => cli::bucket_cmd::run(args).await?,
        Cli::Object(args) => cli::object_cmd::run(args).await?,
        Cli::Shard(args) => cli::shard_cmd::run(args).await?,
        Cli::Status => cli::status::run_status().await?,
    }

    Ok(())
}
