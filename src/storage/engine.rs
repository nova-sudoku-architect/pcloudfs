use std::sync::Arc;

use chrono::Utc;
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use crate::config::Config;
use crate::storage::pcloud::shard::ShardManager;

use super::metadata::MetadataDb;
use super::pcloud::client::PCloudClient;

/// Object metadata returned by head_object
#[derive(Debug, Clone)]
pub struct ObjectInfo {
    pub key: String,
    pub size: i64,
    pub etag: String,
    pub last_modified: String,
    pub content_type: Option<String>,
    pub account_email: String,
    pub remote_path: String,
}

/// Shard status info
#[derive(Debug, Clone)]
pub struct ShardStatus {
    pub email: String,
    pub object_count: i64,
    pub used_bytes: i64,
    pub total_bytes: i64,
}

use super::metadata::BucketRecord;

/// The core storage engine
#[derive(Clone)]
pub struct StorageEngine {
    meta: MetadataDb,
    shard_manager: Arc<Mutex<ShardManager>>,
}

impl StorageEngine {
    pub fn new(cfg: &Config, meta: MetadataDb) -> anyhow::Result<Self> {
        let shard_manager = ShardManager::new(&cfg.storage.accounts, &meta);
        Ok(Self {
            meta,
            shard_manager: Arc::new(Mutex::new(shard_manager)),
        })
    }

    /// Put an object into the storage
    pub async fn put_object(
        &self,
        bucket: &str,
        key: &str,
        data: &[u8],
    ) -> anyhow::Result<ObjectInfo> {
        // Ensure bucket exists
        if !self.meta.bucket_exists(bucket)? {
            anyhow::bail!("Bucket does not exist: {}", bucket);
        }

        // Compute ETag (SHA256 of content)
        let etag = hex::encode(Sha256::digest(data));

        // Pick a pCloud account via shard manager
        let mut shard = self.shard_manager.lock().await;
        let account = shard.select_account(data.len() as i64)?;
        let remote_path = format!("{}/{}/{}", account.mount_prefix, bucket, key);

        // Upload to pCloud
        let token = account.resolve_token()?;
        let client = PCloudClient::new(&account.email, &token);
        let (remote_path_actual, _) = client.upload(&remote_path, data).await?;

        // Record in metadata
        let now = Utc::now().format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
        self.meta.put_object(
            bucket,
            key,
            data.len() as i64,
            &etag,
            &now,
            &account.email,
            &remote_path_actual,
            None,
        )?;
        shard.record_usage(&account.email, data.len() as i64);

        Ok(ObjectInfo {
            key: key.to_string(),
            size: data.len() as i64,
            etag,
            last_modified: now,
            content_type: None,
            account_email: account.email.clone(),
            remote_path: remote_path_actual,
        })
    }

    /// Get an object's data
    pub async fn get_object(&self, bucket: &str, key: &str) -> anyhow::Result<Vec<u8>> {
        let obj = self
            .meta
            .get_object(bucket, key)?
            .ok_or_else(|| anyhow::anyhow!("Object not found: {}/{}", bucket, key))?;

        let account = self.find_account(&obj.account_email)?;
        let token = account.resolve_token()?;
        let client = PCloudClient::new(&account.email, &token);
        client.download(&obj.remote_path).await
    }

    /// Head an object (get metadata without data)
    pub async fn head_object(&self, bucket: &str, key: &str) -> anyhow::Result<ObjectInfo> {
        let obj = self
            .meta
            .get_object(bucket, key)?
            .ok_or_else(|| anyhow::anyhow!("Object not found: {}/{}", bucket, key))?;
        Ok(ObjectInfo {
            key: obj.key,
            size: obj.size,
            etag: obj.etag,
            last_modified: obj.last_modified,
            content_type: obj.content_type,
            account_email: obj.account_email,
            remote_path: obj.remote_path,
        })
    }

    /// Delete an object
    pub async fn delete_object(&self, bucket: &str, key: &str) -> anyhow::Result<()> {
        let obj = self
            .meta
            .get_object(bucket, key)?
            .ok_or_else(|| anyhow::anyhow!("Object not found: {}/{}", bucket, key))?;

        let account = self.find_account(&obj.account_email)?;
        let token = account.resolve_token()?;
        let client = PCloudClient::new(&account.email, &token);
        client.delete(&obj.remote_path).await?;

        self.meta.delete_object(bucket, key)?;
        Ok(())
    }

    // ---- Bucket operations (used by server modules) ----

    pub async fn bucket_exists(&self, name: &str) -> anyhow::Result<bool> {
        self.meta.bucket_exists(name)
    }

    pub async fn create_bucket(&self, name: &str) -> anyhow::Result<()> {
        if !self.meta.bucket_exists(name)? {
            self.meta.create_bucket(name)?;
        }
        Ok(())
    }

    pub async fn delete_bucket(&self, name: &str) -> anyhow::Result<()> {
        // Also delete all objects from pCloud
        let objects = self.meta.list_objects(name, None, 10000)?;
        for obj in &objects {
            if let Ok(acct) = self.find_account(&obj.account_email) {
                if let Ok(token) = acct.resolve_token() {
                    let client = PCloudClient::new(&acct.email, &token);
                    let _ = client.delete(&obj.remote_path).await;
                }
            }
        }
        self.meta.delete_all_objects(name)?;
        self.meta.delete_bucket(name)?;
        Ok(())
    }

    pub async fn list_all_buckets(&self) -> anyhow::Result<Vec<BucketRecord>> {
        self.meta.list_buckets()
    }

    /// List objects in a bucket with optional prefix filter
    pub async fn list_objects(
        &self,
        bucket: &str,
        prefix: Option<&str>,
        max_keys: i64,
    ) -> anyhow::Result<Vec<ObjectInfo>> {
        let records = self.meta.list_objects(bucket, prefix, max_keys)?;
        Ok(records
            .into_iter()
            .map(|r| ObjectInfo {
                key: r.key,
                size: r.size,
                etag: r.etag,
                last_modified: r.last_modified,
                content_type: r.content_type,
                account_email: r.account_email,
                remote_path: r.remote_path,
            })
            .collect())
    }

    /// Get shard status for all accounts
    pub async fn shard_status(&self) -> anyhow::Result<Vec<ShardStatus>> {
        let shard = self.shard_manager.lock().await;
        let mut statuses = Vec::new();
        for acct in shard.accounts() {
            let obj_count = self.meta.count_objects_for_account(&acct.email)?;
            let total_size = self.meta.account_total_size(&acct.email)?;
            let quota = acct.quota_gb.unwrap_or(10) as i64 * 1_073_741_824;
            statuses.push(ShardStatus {
                email: acct.email.clone(),
                object_count: obj_count,
                used_bytes: total_size,
                total_bytes: quota,
            });
        }
        Ok(statuses)
    }

    fn find_account(&self, email: &str) -> anyhow::Result<crate::config::AccountConfig> {
        let shard = self.shard_manager.try_lock()
            .map_err(|_| anyhow::anyhow!("Lock contention"))?;
        shard
            .accounts()
            .iter()
            .find(|a| a.email == email)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("Account not configured: {}", email))
    }
}

/// Object entry returned by list operations
#[derive(Debug, Clone)]
pub struct ObjectEntry {
    pub key: String,
    pub size: i64,
    pub etag: String,
    pub last_modified: String,
}
