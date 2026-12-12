//! The `assets` block of `app.json` (payday's `config.AssetsConfig`): where the
//! files rows refer to are kept, and how much of one is taken.
//!
//! ```json
//! "assets": {
//!   "dir": "/var/lib/app/assets",
//!   "path": "/assets/",
//!   "max_upload_size": 67108864,
//!   "max_embedded_size": 65536,
//!   "redirect_ttl_ms": 300000,
//!   "upload_ttl_ms": 300000
//! }
//! ```
//!
//! Neither `dir` nor a store the app hands in ([Config::on]) is a deployment
//! that keeps no files. There is no `database`: this server keeps no files in
//! the app's database, and a block that asks it to is refused.
use super::{Options, Store};
use serde::Deserialize;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The directory the files are kept in: a flob store on the disk.
    #[serde(default)]
    pub dir: Option<String>,
    /// payday's `assets.database`, which this server refuses.
    #[serde(default)]
    pub database: bool,
    /// Where the files are served, and so the start of every `ref.url`.
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub max_upload_size: i64,
    #[serde(default)]
    pub max_embedded_size: i64,
    #[serde(default)]
    pub redirect_ttl_ms: i64,
    #[serde(default)]
    pub upload_ttl_ms: i64,
}

impl Config {
    /// The store this block names, in `dir`, and `None` for none.
    pub fn store(&self) -> Result<Option<Arc<Store>>, String> {
        if self.database {
            return Err("assets.database: this server keeps no files in the app's database; name a directory in `assets.dir`, or hand the store in".into());
        }
        let Some(dir) = self.dir.as_deref().filter(|d| !d.is_empty()) else {
            self.check()?;
            return Ok(None);
        };
        #[cfg(all(unix, not(target_arch = "wasm32")))]
        {
            self.on(Arc::new(flob::FsStores::new(dir))).map(Some)
        }
        #[cfg(not(all(unix, not(target_arch = "wasm32"))))]
        {
            Err(format!(
                "assets.dir {dir}: this build keeps no files in a directory"
            ))
        }
    }

    /// A store on `stores` with what the rest of this block says: what an
    /// app hands its files to when they are kept somewhere this block cannot
    /// name -- a bucket, or memory.
    pub fn on(&self, stores: Arc<dyn flob::Stores>) -> Result<Arc<Store>, String> {
        self.check()?;
        let ms = |v: i64| (v > 0).then(|| Duration::from_millis(v as u64));
        Store::new(
            stores,
            Options {
                path: self.path.clone(),
                upload_limit: self.max_upload_size as u64,
                embedded_limit: self.max_embedded_size as u64,
                redirect_ttl: ms(self.redirect_ttl_ms),
                upload_ttl: ms(self.upload_ttl_ms),
            },
        )
        .map(Arc::new)
        .map_err(|e| format!("assets: {e}"))
    }

    /// Refuses what is below zero, which the store would read as its default.
    fn check(&self) -> Result<(), String> {
        let below = |key: &str, v: i64, default: String| {
            Err(format!(
                "assets.{key}: {v} is less than nothing; zero is the default, {default}"
            ))
        };
        if self.max_upload_size < 0 {
            return below(
                "max_upload_size",
                self.max_upload_size,
                super::DEFAULT_UPLOAD_LIMIT.to_string(),
            );
        }
        if self.max_embedded_size < 0 {
            return below(
                "max_embedded_size",
                self.max_embedded_size,
                super::DEFAULT_EMBEDDED_LIMIT.to_string(),
            );
        }
        if self.redirect_ttl_ms < 0 {
            return below(
                "redirect_ttl_ms",
                self.redirect_ttl_ms,
                super::DEFAULT_REDIRECT_TTL.as_millis().to_string(),
            );
        }
        if self.upload_ttl_ms < 0 {
            return below(
                "upload_ttl_ms",
                self.upload_ttl_ms,
                super::DEFAULT_UPLOAD_TTL.as_millis().to_string(),
            );
        }
        Ok(())
    }
}
