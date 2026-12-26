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
#[cfg(feature = "postgres")]
use std::{collections::BTreeSet, sync::Mutex};

#[cfg(feature = "postgres")]
fn is_postgres(url: &str) -> bool {
    url.starts_with("postgres://") || url.starts_with("postgresql://")
}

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
/// [crate::Store::open] opens the app's own -- SQLite's foreign keys and busy
/// timeout, PostgreSQL's options as the URL says them, `search_path` among
/// them -- so the files' tables are made and read where the app's are.
#[cfg(feature = "assets-sql")]
pub fn files_connector(url: &str) -> paydirt::asset::flob::SqlConnector {
    let url = url.to_owned();
    std::sync::Arc::new(move || match Connection::first(&url) {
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

/// The PostgreSQL databases this process has reached, by their URLs.
#[cfg(feature = "postgres")]
static REACHED: Mutex<BTreeSet<String>> = Mutex::new(BTreeSet::new());

#[cfg(feature = "postgres")]
fn unavailable(cause: String) -> Fault {
    Fault::unavailable(cause).answered(crate::UNREACHABLE)
}

/// Whether what libpq said of a connection it could not make is that nothing
/// answered, or a server that is starting or stopping. It gives no code, so its
/// words are read: a paragraph for every address it tried, each of which has
/// to have reached nothing. What is not known here is an answer, as is a
/// starting server's message in a language that is not English (`lc_messages`).
/// libpq's own words are English, in a process that sets no locale.
#[cfg(feature = "postgres")]
fn unreached(said: &str) -> bool {
    let detail = |l: &&str| {
        l.trim().is_empty()
            || ["\t", "DETAIL:  ", "HINT:  "]
                .iter()
                .any(|v| l.starts_with(v))
    };
    let mut attempts = said.lines().filter(|l| !detail(l)).peekable();
    attempts.peek().is_some() && attempts.all(reached_nothing)
}
#[cfg(feature = "postgres")]
fn reached_nothing(attempt: &str) -> bool {
    // `connection to server at "db" (10.0.0.1), port 5432 failed: `, and what
    // libpq said in its place before 14.
    let why = match attempt.strip_prefix("connection to server ") {
        Some(at) => at.split_once(" failed: ").map_or("", |(_, why)| why),
        None => attempt
            .strip_prefix("could not connect to server: ")
            .unwrap_or(attempt),
    };
    if why.starts_with("could not translate host name ") {
        return paydirt::reach::unasked(why);
    }
    // 57P03, whatever of these it is: starting up, not yet accepting
    // connections, shutting down, in recovery mode.
    why.starts_with("FATAL:  the database system is ")
        || [
            "timeout expired",
            "connection timeout expired",
            "server closed the connection unexpectedly",
            "SSL connection has been closed unexpectedly",
            "SSL SYSCALL error: EOF detected",
            "SSL error: unexpected eof while reading",
        ]
        .contains(&why)
        || refused(why)
}
/// Whether `why` is the operating system's word for a connection nothing took,
/// alone or after what libpq was doing with it.
#[cfg(feature = "postgres")]
fn refused(why: &str) -> bool {
    let doing = [
        "could not receive data from server: ",
        "could not send data to server: ",
        "could not send startup packet: ",
        "could not send SSL negotiation packet: ",
        "could not send GSSAPI negotiation packet: ",
        "SSL SYSCALL error: ",
    ];
    let why = doing
        .iter()
        .find_map(|v| why.strip_prefix(v))
        .unwrap_or(why);
    // The words are strerror's, as the standard library's are.
    (1..=133)
        .map(std::io::Error::from_raw_os_error)
        .filter(|e| paydirt::reach::refusal(e.kind()))
        .any(|e| {
            e.to_string()
                .rsplit_once(" (os error ")
                .is_some_and(|(said, _)| said == why)
        })
}

pub enum Connection {
    #[cfg(feature = "postgres")]
    Postgres(PgConnection),
    #[cfg(feature = "sqlite")]
    Sqlite(SqliteConnection),
}
impl Connection {
    /// [Connection::open], which waits a moment for a PostgreSQL that does not
    /// answer if this process has not reached it before ([paydirt::reach]). One
    /// it has is lost, and is not waited for. SQLite has nothing to wait for.
    pub(crate) fn first(url: &str) -> Result<Self> {
        #[cfg(feature = "postgres")]
        if is_postgres(url) && !REACHED.lock().unwrap().contains(url) {
            let db = paydirt::reach::blocking("db", || {
                PgConnection::establish(url).map_err(|e| {
                    let said = e.to_string();
                    paydirt::reach::Failed {
                        unreached: unreached(&said),
                        said,
                    }
                })
            })
            .map_err(|e| unavailable(e.said))?;
            REACHED.lock().unwrap().insert(url.to_owned());
            return Ok(Self::Postgres(db));
        }
        Self::open(url)
    }
    pub fn open(url: &str) -> Result<Self> {
        #[cfg(feature = "postgres")]
        if is_postgres(url) {
            return PgConnection::establish(url)
                .map(Self::Postgres)
                .map_err(|e| unavailable(e.to_string()));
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

#[cfg(all(test, feature = "postgres"))]
#[path = "../../tests/refusing/mod.rs"]
mod refusing;

#[cfg(all(test, feature = "postgres"))]
mod tests {
    use super::{
        refusing::{self, Address, Does::*, at, logged, when},
        *,
    };
    use std::sync::Arc;

    fn said(url: &str) -> String {
        PgConnection::establish(url).err().unwrap().to_string()
    }

    /// Which refusals of a connection are of nothing there, from what libpq
    /// says at addresses that refuse, hang up or answer.
    #[test]
    fn an_answer_is_told_from_nothing_there() {
        let starting = Postgres("57P03", "the database system is starting up");
        let password = Postgres("28P01", "password authentication failed");
        let database = Postgres("3D000", "database \"app\" does not exist");
        for (what, params, does, nothing) in [
            ("refused", "", None, true),
            ("refused", "?sslmode=disable", None, true),
            ("reset", "", Some(Reset), true),
            ("reset", "?sslmode=disable", Some(Reset), true),
            ("closed", "", Some(HangUp), true),
            ("closed", "?sslmode=disable", Some(HangUp), true),
            ("closed", "?sslmode=require", Some(HangUp), true),
            ("hung", "?connect_timeout=2", Some(Hang), true),
            ("starting", "", Some(starting.clone()), true),
            ("starting", "?sslmode=disable", Some(starting), true),
            ("password", "", Some(password.clone()), false),
            (
                "password",
                "?sslmode=disable",
                Some(password.clone()),
                false,
            ),
            ("database", "", Some(database), false),
            ("no TLS", "?sslmode=require", Some(password.clone()), false),
            ("not TLS", "?sslmode=require", Some(NoTls), false),
        ] {
            let at = does.map_or_else(Address::refusing, Address::that);
            let said = said(&format!("postgres://app@127.0.0.1:{}/app{params}", at.port));
            println!("{what} {params}: {said}");
            assert_eq!(unreached(&said), nothing, "{what} {params}: {said}");
        }
        // Of two addresses, one that answers is an answer.
        let (closed, answers) = (Address::refusing(), Address::that(password));
        for (a, b, nothing) in [
            (closed.port, closed.port, true),
            (closed.port, answers.port, false),
            (answers.port, closed.port, false),
        ] {
            let said = said(&format!("postgres://app@127.0.0.1:{a},127.0.0.1:{b}/app"));
            assert_eq!(unreached(&said), nothing, "{said}");
        }
        let said = said("postgresql:///app?host=/paydirt/no/such/directory&user=app");
        assert!(unreached(&said), "{said}");
    }

    /// What no address here says: other releases' words, and a name's.
    #[test]
    fn what_libpq_says_is_read_whole() {
        const AT: &str = "connection to server at \"db\" (10.0.0.1), port 5432 failed: ";
        for (said, nothing) in [
            ("could not connect to server: Connection refused\n\tIs the server running on host \"db\" (10.0.0.1) and accepting\n\tTCP/IP connections on port 5432?\n".to_owned(), true),
            (format!("{AT}FATAL:  the database system is not yet accepting connections\nDETAIL:  Consistent recovery state has not been yet reached.\n"), true),
            (format!("{AT}No route to host\n\tIs the server running on that host and accepting TCP/IP connections?\n"), true),
            (format!("{AT}SSL SYSCALL error: Connection reset by peer\n"), true),
            ("could not translate host name \"db\" to address: Temporary failure in name resolution\n".into(), true),
            ("could not translate host name \"db\" to address: Name or service not known\n".into(), false),
            (format!("{AT}SSL error: certificate verify failed\n"), false),
            (format!("{AT}could not open certificate file \"/me.crt\": No such file or directory\n"), false),
            (format!("{AT}FATAL:  database \"the database system is \" does not exist\n"), false),
            (format!("{AT}FATAL:  sorry, too many clients already\n"), false),
            (String::new(), false),
        ] {
            assert_eq!(unreached(&said), nothing, "{said}");
        }
    }

    const MODEL: &str = include_str!("../../generated/storage/model.json");
    const POLICY: &str = include_str!("../../generated/storage/policies.json");

    /// Through an address that refuses until the first refusal is said, as a
    /// network policy that is not in place yet does, the store is opened. The
    /// same database lost later is said at once, and one that answered no is.
    #[test]
    fn a_store_waits_for_its_first_contact_alone() {
        let Some(url) = std::env::var("DATABASE_URL")
            .ok()
            .filter(|v| is_postgres(v))
        else {
            return;
        };
        let late = Address::refusing();
        let port = format!("port {} failed", late.port);
        let (through, upstream) = at(&url, late.port);
        let late = Arc::new(std::sync::Mutex::new(late));
        let up = late.clone();
        when(&port, move || up.lock().unwrap().open(Forward(upstream)));
        let open = |url: &str| crate::Store::open(url, MODEL, POLICY);
        drop(open(&through).unwrap());
        let heard = logged(&port);
        assert_eq!(heard.len(), 1, "{heard:?}");
        assert!(
            heard[0].starts_with(
                "level=WARN msg=\"db: cannot be reached; trying again\" attempt=1 wait=200ms err="
            ),
            "{heard:?}"
        );
        assert!(heard[0].contains("Connection refused"), "{heard:?}");
        assert!(
            logged("db: reached")
                .iter()
                .any(|l| l.contains("attempts=2"))
        );

        drop(open(&through).unwrap());
        late.lock().unwrap().close();
        let began = std::time::Instant::now();
        let lost = open(&through).err().unwrap();
        assert_eq!(lost.answer.as_deref(), Some(crate::UNREACHABLE));
        let base = url.split('?').next().unwrap().rsplit_once('/').unwrap().0;
        let none = open(&format!("{base}/paydirt_nonesuch")).err().unwrap();
        assert!(none.message.contains("does not exist"), "{none}");
        assert!(began.elapsed() < refusing::AT_ONCE);
        assert_eq!(logged(&port).len(), 1);
        assert!(logged("paydirt_nonesuch").is_empty());
    }
}
