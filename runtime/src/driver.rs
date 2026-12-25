use crate::{Fault, Result};
use diesel::Connection as _;
#[cfg(any(feature = "postgres", feature = "sqlite"))]
use diesel::connection::{AnsiTransactionManager, TransactionManager as _};
use diesel::{
    connection::SimpleConnection,
    prelude::*,
    result::{DatabaseErrorKind, Error},
    sql_types::*,
};
use paydirt_model::Dialect;

#[derive(Debug, Clone)]
pub(crate) enum Bind {
    Text(String),
    Bytes(Vec<u8>),
    Integer(i32),
    Big(i64),
    Float(f64),
    Bool(bool),
}

#[derive(Default)]
pub(crate) struct Query {
    pub sql: String,
    pub args: Vec<Bind>,
}
impl Query {
    pub fn new(sql: impl Into<String>) -> Self {
        Self {
            sql: sql.into(),
            args: Vec::new(),
        }
    }
    pub fn param(&mut self, value: Bind, d: Dialect) -> String {
        self.args.push(value);
        match d {
            Dialect::Postgres => format!("${}", self.args.len()),
            Dialect::Sqlite => format!("?{}", self.args.len()),
        }
    }
}
#[derive(QueryableByName)]
struct Row {
    #[diesel(sql_type=Text)]
    value: String,
}

impl From<Error> for Fault {
    fn from(e: Error) -> Self {
        match e {
            Error::NotFound => Self::missing(),
            Error::DatabaseError(DatabaseErrorKind::UniqueViolation, _) => {
                Self::conflict("key already exists")
            }
            Error::DatabaseError(DatabaseErrorKind::ForeignKeyViolation, _) => {
                Self::precondition("referenced row missing or in use")
            }
            Error::DatabaseError(DatabaseErrorKind::SerializationFailure, _) => {
                Self::aborted("write raced another transaction")
            }
            // A store the server lost, or could not reach: the driver's words
            // name its address and its user, so they are the log's.
            Error::DatabaseError(
                DatabaseErrorKind::ClosedConnection | DatabaseErrorKind::UnableToSendCommand,
                info,
            ) => Self::unavailable(info.message().to_owned()).answered(crate::UNREACHABLE),
            e => Self::internal(e.to_string()),
        }
    }
}
pub(crate) trait Driver {
    fn dialect(&self) -> Dialect;
    fn exec(&mut self, query: Query) -> Result<usize>;
    fn rows(&mut self, query: Query) -> Result<Vec<String>>;
    fn batch(&mut self, sql: &str) -> Result<()>;
}
/// The driver of a call the relations sent on undecided, to be refused by
/// the store's validation ([crate::relation::Verdict::invalid]): a row read
/// or write it reaches fails, its cause logged.
pub(crate) struct Undecided<'a>(pub &'a mut dyn Driver);
impl Undecided<'_> {
    fn reached<T>(&self, q: &Query) -> Result<T> {
        paydirt::log::say(&format!(
            "level=ERROR msg=\"relations: a call sent to be refused by validation reached a row\" sql={:?}",
            q.sql
        ));
        Err(Fault::internal(crate::relation::UNDECIDED_ROW))
    }
}
impl Driver for Undecided<'_> {
    fn dialect(&self) -> Dialect {
        self.0.dialect()
    }
    fn exec(&mut self, query: Query) -> Result<usize> {
        self.reached(&query)
    }
    fn rows(&mut self, query: Query) -> Result<Vec<String>> {
        self.reached(&query)
    }
    fn batch(&mut self, sql: &str) -> Result<()> {
        self.0.batch(sql)
    }
}
#[allow(unused_macros)]
macro_rules! bound {
    ($query:expr,$backend:ty) => {{
        let mut sql = diesel::sql_query($query.sql).into_boxed::<$backend>();
        for arg in $query.args {
            sql = match arg {
                Bind::Text(v) => sql.bind::<Text, _>(v),
                Bind::Bytes(v) => sql.bind::<Binary, _>(v),
                Bind::Integer(v) => sql.bind::<Integer, _>(v),
                Bind::Big(v) => sql.bind::<BigInt, _>(v),
                Bind::Float(v) => sql.bind::<Double, _>(v),
                Bind::Bool(v) => sql.bind::<Bool, _>(v),
            };
        }
        sql
    }};
}
#[allow(unused_macros)]
macro_rules! driver {
    ($conn:ty,$backend:ty,$dialect:expr) => {
        impl Driver for $conn {
            fn dialect(&self) -> Dialect {
                $dialect
            }
            fn exec(&mut self, q: Query) -> Result<usize> {
                Ok(bound!(q, $backend).execute(self)?)
            }
            fn rows(&mut self, q: Query) -> Result<Vec<String>> {
                Ok(bound!(q, $backend)
                    .load::<Row>(self)?
                    .into_iter()
                    .map(|r| r.value)
                    .collect())
            }
            fn batch(&mut self, sql: &str) -> Result<()> {
                Ok(self.batch_execute(sql)?)
            }
        }
    };
}
#[cfg(feature = "postgres")]
driver!(PgConnection, diesel::pg::Pg, Dialect::Postgres);
#[cfg(feature = "sqlite")]
driver!(SqliteConnection, diesel::sqlite::Sqlite, Dialect::Sqlite);

/// How the files of `assets.database: true` connect to the app's database
/// (`paydirt::asset::Config::store_in`): each connection opened as
/// [Connection::open] opens the app's own -- SQLite's foreign keys and busy
/// timeout, PostgreSQL's options as the URL says them, `search_path` among
/// them -- so the files' tables are made and read where the app's are.
#[cfg(feature = "assets-sql")]
pub fn files_connector(url: &str) -> paydirt::asset::flob::SqlConnector {
    let url = url.to_owned();
    std::sync::Arc::new(move || match Connection::open(&url) {
        #[cfg(feature = "postgres")]
        Ok(Connection::Postgres(c)) => Ok(c.into()),
        #[cfg(feature = "sqlite")]
        Ok(Connection::Sqlite(c)) => Ok(c.into()),
        #[allow(unreachable_patterns)]
        Ok(_) => Err(diesel::ConnectionError::BadConnection(
            "no compiled database driver".into(),
        )),
        Err(e) => Err(diesel::ConnectionError::BadConnection(e.to_string())),
    })
}

/// [Connection::discard]: the transactions diesel counts, which an unwinding
/// one leaves counted, and then one begun by a statement, which it does not.
#[cfg(any(feature = "postgres", feature = "sqlite"))]
fn discard<C>(db: &mut C) -> bool
where
    C: diesel::Connection<TransactionManager = AnsiTransactionManager>,
{
    loop {
        let status = AnsiTransactionManager::transaction_manager_status_mut(db);
        match status.transaction_depth() {
            Ok(Some(_)) if AnsiTransactionManager::rollback_transaction(db).is_ok() => {}
            Ok(None) => break,
            _ => return false,
        }
    }
    // Refused where there is none, which is what is asked for.
    let _ = db.batch_execute("ROLLBACK");
    db.batch_execute("BEGIN").is_ok() && db.batch_execute("ROLLBACK").is_ok()
}

pub enum Connection {
    #[cfg(feature = "postgres")]
    Postgres(PgConnection),
    #[cfg(feature = "sqlite")]
    Sqlite(SqliteConnection),
}
impl Connection {
    pub fn open(url: &str) -> Result<Self> {
        #[cfg(feature = "postgres")]
        if url.starts_with("postgres://") || url.starts_with("postgresql://") {
            return PgConnection::establish(url)
                .map(Self::Postgres)
                .map_err(|e| Fault::unavailable(e.to_string()).answered(crate::UNREACHABLE));
        }
        #[cfg(feature = "sqlite")]
        if !url.contains("://") || url.starts_with("sqlite://") {
            let mut db = SqliteConnection::establish(url.strip_prefix("sqlite://").unwrap_or(url))
                .map_err(|e| Fault::internal(e.to_string()))?;
            db.batch_execute("PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000;")?;
            return Ok(Self::Sqlite(db));
        }
        Err(Fault::invalid(format!(
            "no compiled database driver for scheme {}",
            url.split(':').next().unwrap_or("")
        )))
    }
    /// Whether the database answers, asked with a statement that reads no row.
    pub fn ping(&mut self) -> Result<()> {
        self.driver()?.batch("SELECT 1")
    }
    /// Rolls back whatever is open on the connection, and says whether it
    /// takes a transaction again.
    pub(crate) fn discard(&mut self) -> bool {
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(c) => discard(c),
            #[cfg(feature = "sqlite")]
            Self::Sqlite(c) => discard(c),
            #[cfg(not(any(feature = "postgres", feature = "sqlite")))]
            _ => false,
        }
    }
    pub(crate) fn driver(&mut self) -> Result<&mut dyn Driver> {
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(c) => Ok(c),
            #[cfg(feature = "sqlite")]
            Self::Sqlite(c) => Ok(c),
            #[cfg(not(any(feature = "postgres", feature = "sqlite")))]
            _ => Err(Fault::internal("no database feature enabled")),
        }
    }
    pub(crate) fn transaction<T>(
        &mut self,
        f: impl FnOnce(&mut dyn Driver) -> Result<T>,
    ) -> Result<T> {
        match self {
            #[cfg(feature = "postgres")]
            Self::Postgres(c) => c.transaction(|db| f(db)),
            #[cfg(feature = "sqlite")]
            Self::Sqlite(c) => c.immediate_transaction(|db| f(db)),
            #[cfg(not(any(feature = "postgres", feature = "sqlite")))]
            _ => {
                let _ = f;
                Err(Fault::internal("no database feature enabled"))
            }
        }
    }
}
