//! The `assets` block of `app.json` (payday's `config.AssetsConfig`): where the
//! files rows refer to are kept, and how much of one is taken.
//!
//! ```json
//! "assets": {
//!   "dir": "/var/lib/app/assets",
//!   "path": "/files/",
//!   "max_upload_size": 67108864,
//!   "max_embedded_size": 65536,
//!   "redirect_ttl_ms": 300000,
//!   "upload_ttl_ms": 300000,
//!   "upload_through_server": false
//! }
//! ```
//!
//! `"database": true` (feature `assets-sql`) keeps the files in the app's own
//! database instead, in flob's SQL tables beside the app's -- the tables Go
//! flob writes, so a payday app and this server read one another's -- made
//! as the server opens the database ([Config::store_in]). It is for small
//! files in an app that has a database and no disk to promise: the bytes are
//! in the database's backups and replication, and count toward each.
//! `max_upload_size` is the largest file the tables take as well as the
//! largest upload, and `max_open_conns` how many connections the files hold
//! to the database at once.
//!
//! Neither `dir`, `database` nor a store the app hands in ([Config::on]) is
//! a deployment that keeps no files.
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
    /// The files are kept in the app's own database, in tables of their own
    /// beside the app's ([Config::store_in]). Not with `dir`.
    #[serde(default)]
    pub database: bool,
    /// Under `database`, the most connections the files hold to the database
    /// at once: an upload or a download past it waits for one to come back.
    /// Zero is [DEFAULT_MAX_OPEN_CONNS].
    #[serde(default)]
    pub max_open_conns: i64,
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
    /// Files go up through this server where a bucket signs no upload or did
    /// not answer. Unsaid, the upload is refused, and so is the start on a
    /// bucket that says it will not. A bucket that signs is sent them directly
    /// either way, and a directory or a database takes them here without it.
    #[serde(default)]
    pub upload_through_server: bool,
}

/// The connections the files of `database: true` hold at once by default:
/// a few, beside the app's own, so that many uploads at once wait their turn
/// rather than take every connection the database has.
pub const DEFAULT_MAX_OPEN_CONNS: usize = 8;

impl Config {
    /// The store this block names, in `dir`, and `None` for none: for a
    /// process that has no database to keep files in. One that has uses
    /// [Config::store_in], which reads `database` as well.
    pub fn store(&self) -> Result<Option<Arc<Store>>, String> {
        if self.database {
            return Err("assets.database: the files are kept in the app's database, and this process opened the store with no database to keep them in".into());
        }
        self.dir_store()
    }

    /// The store this block names, given how to connect to the app's
    /// database (`paydirt_store::files_connector`, which opens a connection
    /// as the app's own are opened): in `dir`, in that database when
    /// `database` says so, and `None` for neither.
    ///
    /// The database's tables are made here, as the app's are made as the
    /// server opens its database; tables of a layout this build does not
    /// know are refused, and the server with them does not start.
    #[cfg(all(feature = "assets-sql", not(target_arch = "wasm32")))]
    pub async fn store_in(
        &self,
        connect: Option<flob::SqlConnector>,
    ) -> Result<Option<Arc<Store>>, String> {
        if !self.database {
            return self.dir_store();
        }
        if let Some(dir) = self.dir.as_deref().filter(|d| !d.is_empty()) {
            return Err(format!(
                "assets.dir and assets.database: the files are kept in {dir} or in the app's database, and not both"
            ));
        }
        self.check()?;
        let Some(connect) = connect else {
            return Err("assets.database: the files are kept in the app's database, and the store was opened with none".into());
        };
        if self.max_open_conns < 0 {
            return Err(format!(
                "assets.max_open_conns: {} is less than nothing; zero is the default, {DEFAULT_MAX_OPEN_CONNS}",
                self.max_open_conns
            ));
        }
        // The upload's limit is the tables': a second number would be a file
        // that is uploaded and then refused.
        let limit = match self.max_upload_size {
            0 => super::DEFAULT_UPLOAD_LIMIT,
            n => n as u64,
        };
        let open = match self.max_open_conns {
            0 => DEFAULT_MAX_OPEN_CONNS,
            n => n as usize,
        };
        let mut c = flob::SqlConfig::new(move || connect());
        c.max_blob_size = Some(limit);
        c.max_open = Some(open);
        let stores = flob::SqlStores::new(c).map_err(|e| format!("assets.database: {e}"))?;
        stores.init().await.map_err(|e| match e {
            flob::Error::SqlNotInitialized(_) => format!(
                "assets.database: the files' tables are not this build's ({e}); they are made as the server opens the database, and these are of a layout it does not know"
            ),
            e => format!("assets.database: the files' tables: {e}"),
        })?;
        self.on(Arc::new(stores)).map(Some)
    }

    /// The store of `dir`, and `None` for none.
    fn dir_store(&self) -> Result<Option<Arc<Store>>, String> {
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
                upload_through_server: self.upload_through_server,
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
