use crate::{
    Fault, Policies, Result,
    driver::{Bind, Driver, Query},
};
use paydirt_model::{Dialect, Model, quote};

fn record(db: &mut dyn Driver, id: i32, text: String) -> Result<()> {
    let mut q = Query::new("");
    let p = q.param(Bind::Text(text), db.dialect());
    q.sql = format!(
        "INSERT INTO paydirt_schema (id,model) VALUES ({id},{p}) ON CONFLICT (id) DO UPDATE SET model=excluded.model"
    );
    db.exec(q)?;
    Ok(())
}
/// The layout of the tables `model` declares, to tell a change nobody migrated.
///
/// An index `model` does not declare is not in it: one an operator added costs
/// a write and refuses nothing, so it stays, and is nobody's drift. One a
/// constraint made is, declared or not, as the constraint itself is.
fn fingerprint(db: &mut dyn Driver, model: &Model) -> Result<String> {
    let mut structure = Vec::new();
    let tables = model.entities.iter().flat_map(|e| {
        let declared: Vec<_> = e.indexes().iter().map(|i| e.index_name(i)).collect();
        e.managed_tables()
            .into_iter()
            .map(move |t| (t, declared.clone()))
    });
    for (name, declared) in tables {
        let mut q = Query::new("");
        let table = q.param(Bind::Text(name.clone()), db.dialect());
        let declared = if declared.is_empty() {
            "NULL".into()
        } else {
            declared
                .into_iter()
                .map(|i| q.param(Bind::Text(i), db.dialect()))
                .collect::<Vec<_>>()
                .join(",")
        };
        q.sql=match db.dialect() {
            Dialect::Sqlite=>format!("SELECT type || ':' || name || ':' || coalesce(sql,'') AS value FROM sqlite_master WHERE tbl_name={table} AND (type<>'index' OR sql IS NULL OR name IN ({declared})) ORDER BY type,name"),
            Dialect::Postgres=>format!("WITH t AS (SELECT c.oid FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema() AND c.relname={table} AND c.relkind='r')
              SELECT value FROM (
              SELECT 'column:' || a.attname || ':' || format_type(a.atttypid,a.atttypmod) || ':' || a.attnotnull::text || ':' || coalesce(pg_get_expr(d.adbin,d.adrelid),'') AS value FROM t JOIN pg_attribute a ON a.attrelid=t.oid LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum WHERE a.attnum>0 AND NOT a.attisdropped
              UNION ALL SELECT 'constraint:' || pg_get_constraintdef(k.oid) FROM t JOIN pg_constraint k ON k.conrelid=t.oid
              UNION ALL SELECT 'index:' || pg_get_indexdef(i.indexrelid) FROM t JOIN pg_index i ON i.indrelid=t.oid JOIN pg_class x ON x.oid=i.indexrelid WHERE i.indisvalid AND i.indisready
                AND (x.relname IN ({declared}) OR EXISTS (SELECT 1 FROM pg_constraint k WHERE k.conindid=x.oid AND k.contype IN ('p','u','x')))) AS layout ORDER BY value"),
        };
        let rows = db.rows(q)?;
        if rows.is_empty() {
            return Err(Fault::precondition(format!("missing managed table {name}")));
        }
        structure.push((name, rows));
    }
    serde_json::to_string(&structure).map_err(|e| Fault::internal(e.to_string()))
}
pub(crate) fn install(db: &mut dyn Driver, model: &Model, policies: &Policies) -> Result<()> {
    if db.dialect() == Dialect::Postgres {
        db.batch("SELECT pg_advisory_xact_lock(7174429307262620)")?
    }
    // Before anything is written, and before the stored model is read: a newer
    // build's may be one this build cannot read.
    let mark = Mark::declared(model, policies);
    if let Some(m) = &mark {
        m.admit(db)?;
    }
    db.batch(
        "CREATE TABLE IF NOT EXISTS paydirt_schema (id INTEGER PRIMARY KEY, model TEXT NOT NULL)",
    )?;
    let rows = db.rows(Query::new(
        "SELECT model AS value FROM paydirt_schema WHERE id IN (1,2) ORDER BY id",
    ))?;
    let mut old = rows
        .first()
        .map(|s| Model::parse(s.as_bytes()).map_err(Fault::precondition))
        .transpose()?;
    if let (Some(m), Some(old)) = (&mark, &old) {
        m.admit_model(db, old)?;
    }
    validate(db, old.as_ref().unwrap_or(model))?;
    if let Some(old) = &old {
        let actual = fingerprint(db, old)?;
        if let Some(stored) = rows.get(1) {
            if stored != &actual {
                return Err(Fault::precondition(
                    "physical database schema has drifted from the recorded layout",
                ));
            }
            if model == old {
                return mark.map_or(Ok(()), |m| m.write(db, false));
            }
        } else {
            // The original store recorded only the model. Verify its expected columns
            // before enrolling the existing database in physical drift checks.
            for e in &old.entities {
                let columns = e
                    .fields
                    .iter()
                    .filter(|f| f.is_column())
                    .map(|f| quote(&f.column()))
                    .collect::<Vec<_>>()
                    .join(", ");
                db.batch(&format!(
                    "SELECT {columns} FROM {} LIMIT 0",
                    quote(&e.table())
                ))
                .map_err(|_| {
                    Fault::precondition(format!(
                        "table {} does not match its stored model",
                        e.table()
                    ))
                })?;
            }
        }
    }
    if let Some(prior) = &mut old {
        rename(db, prior, model, policies)?;
    }
    let changes = model
        .migration(old.as_ref(), db.dialect())
        .map_err(Fault::precondition)?;
    if !changes.is_empty() {
        db.batch(&changes)?
    }
    record(
        db,
        1,
        serde_json::to_string(model).map_err(|e| Fault::internal(e.to_string()))?,
    )?;
    let layout = fingerprint(db, model)?;
    record(db, 2, layout)?;
    mark.map_or(Ok(()), |m| m.write(db, true))
}

/// The number of what this build stores where the shape of the tables does not
/// say it, `StoreMark.format`: how a time or a digest is written, what a member
/// of a JSON column is called. Whoever changes one of those raises it, and
/// writes in [Mark::write] what moves a store there from the number before.
///
/// It is Paydirt's own count and not payday's `version.Store`: the two keep
/// their rows in tables of their own.
const FORMAT: i64 = 1;

/// The key of the one row, the same in every store and payday's: an identifier
/// of the mark's domain, 253, that no minter makes, since its time is the epoch.
const MARK: [u8; 16] = [0, 0, 0, 0, 0, 0, 0x80, 0, 0x80, 0xfd, 0, 0, 0, 0, 0, 1];

/// What a store says of itself, in payday's `StoreMark`: the app it is and the
/// format it was written in. A store of another app, or of a newer format, is
/// refused before a table of it is touched, whoever opens it.
///
/// The columns are the numbers of the message's fields, which payday never
/// moves: `id` 1, `format` 8, `app` 9, `payday` 10, `date_migrated` 11 and
/// `date_created` 15.
struct Mark {
    table: String,
    /// The app's proto package, payday's `pd.App`.
    app: String,
}
impl Mark {
    /// None for a model with no such entity, which says nothing of itself.
    fn declared(model: &Model, policies: &Policies) -> Option<Self> {
        let e = model.entities.iter().find(|e| {
            policies
                .get(&e.name)
                .is_some_and(|p| p.entity["own"] == "OWN_STORE_MARK")
        })?;
        Some(Self {
            table: e.table(),
            app: e.name.rsplit_once('.').map_or("", |(p, _)| p).to_owned(),
        })
    }

    /// Refuses what the mark in this app's own table says is not this build's.
    fn admit(&self, db: &mut dyn Driver) -> Result<()> {
        let mut q = Query::new("");
        let table = q.param(Bind::Text(self.table.clone()), db.dialect());
        q.sql = match db.dialect() {
            Dialect::Sqlite => format!(
                "SELECT name AS value FROM sqlite_master WHERE type='table' AND name={table}"
            ),
            Dialect::Postgres => format!(
                "SELECT c.relname::text AS value FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname=current_schema() AND c.relkind='r' AND c.relname={table}"
            ),
        };
        if db.rows(q)?.is_empty() {
            return Ok(());
        }
        self.read(db, &self.table).map(|_| ())
    }

    /// Refuses a store whose recorded model is another app's: its mark is in a
    /// table that app's package names.
    fn admit_model(&self, db: &mut dyn Driver, old: &Model) -> Result<()> {
        for e in &old.entities {
            if e.table() != self.table
                && e.name.ends_with(".StoreMark")
                && [8, 9, 10]
                    .iter()
                    .all(|n| e.fields.iter().any(|f| f.number == *n && f.is_column()))
            {
                self.read(db, &e.table())?;
            }
        }
        Ok(())
    }

    /// The format and the build the row of `table` says, and none with no row.
    /// The app is asked first: another app's format is no number of this one's.
    fn read(&self, db: &mut dyn Driver, table: &str) -> Result<Option<(i64, String)>> {
        let mut q = Query::new("");
        let id = q.param(Bind::Bytes(MARK.to_vec()), db.dialect());
        q.sql = format!(
            "SELECT CAST(f8 AS TEXT) || ':' || f9 || ':' || f10 AS value FROM {} WHERE f1={id}",
            quote(table)
        );
        let Some(row) = db.rows(q)?.into_iter().next() else {
            return Ok(None);
        };
        let mut parts = row.splitn(3, ':');
        let mut next = || parts.next().unwrap_or("").to_owned();
        let (format, app, by) = (next(), next(), next());
        if app != self.app {
            return Err(Fault::precondition(format!(
                "this store is another app's: it says it is {app:?}'s, and this app is {:?}. Look at which database DATABASE_URL names",
                self.app
            )));
        }
        let format = format
            .parse()
            .map_err(|_| Fault::internal("the store's mark has no format"))?;
        if format > FORMAT {
            return Err(Fault::precondition(format!(
                "a newer paydirt wrote this store: its format is {format}, last migrated by {by}, and this build ({BUILD}) knows none past {FORMAT}. Run a build with that paydirt or a later one"
            )));
        }
        Ok(Some((format, by)))
    }

    /// Writes the row, in the transaction that migrated the store. An open that
    /// `migrated` nothing, of a store this build already marked, writes nothing:
    /// every command and worker opens the store, and none is a migration.
    fn write(&self, db: &mut dyn Driver, migrated: bool) -> Result<()> {
        if !migrated
            && self
                .read(db, &self.table)?
                .is_some_and(|(f, by)| f == FORMAT && by == BUILD)
        {
            return Ok(());
        }
        let now = chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Nanos, true);
        let mut q = Query::new("");
        let values: Vec<_> = [
            Bind::Bytes(MARK.to_vec()),
            Bind::Big(FORMAT),
            Bind::Text(self.app.clone()),
            Bind::Text(BUILD.into()),
            Bind::Text(now.clone()),
            Bind::Text(now),
        ]
        .into_iter()
        .map(|v| q.param(v, db.dialect()))
        .collect();
        q.sql = format!(
            "INSERT INTO {} (f1,f8,f9,f10,f11,f15) VALUES ({}) ON CONFLICT (f1) DO UPDATE SET f8=excluded.f8,f10=excluded.f10,f11=excluded.f11",
            quote(&self.table),
            values.join(",")
        );
        db.exec(q).map(|_| ())
    }
}
/// The build, as the mark says it to a person: nothing is decided by it.
const BUILD: &str = concat!("paydirt ", env!("CARGO_PKG_VERSION"));

/// Rename persisted entities and their owning edge tables before comparing field
/// definitions. Both databases update incoming foreign keys on ALTER TABLE.
fn rename(db: &mut dyn Driver, old: &mut Model, model: &Model, policies: &Policies) -> Result<()> {
    use std::collections::BTreeMap;
    let mut replacements = BTreeMap::new();
    for entity in &model.entities {
        let Some(policy) = policies.get(&entity.name) else {
            continue;
        };
        let package = entity.name.rsplit_once('.').map(|(prefix, _)| prefix);
        for former in policy.entity["formerly"].as_array().into_iter().flatten() {
            let short = former["message"]
                .as_str()
                .ok_or_else(|| Fault::invalid("formerly requires a message"))?;
            let from = package.map_or_else(|| short.to_owned(), |p| format!("{p}.{short}"));
            if model.entity(&from).is_ok()
                || replacements
                    .insert(from.clone(), entity.name.clone())
                    .is_some()
            {
                return Err(Fault::precondition(format!(
                    "ambiguous former entity {from}"
                )));
            }
        }
    }
    let mut used = std::collections::BTreeSet::new();
    for e in &old.entities {
        if !used.insert(replacements.get(&e.name).unwrap_or(&e.name)) {
            return Err(Fault::precondition(format!(
                "multiple earlier entities would merge at {}",
                e.name
            )));
        }
    }
    for e in &mut old.entities {
        if let Some(new) = replacements.get(&e.name) {
            let old_tables = e.managed_tables();
            let indexes = e.indexes();
            for idx in &indexes {
                db.batch(&format!("DROP INDEX {}", quote(&e.index_name(idx))))?;
            }
            e.name.clone_from(new);
            for (before, after) in old_tables.into_iter().zip(e.managed_tables()) {
                db.batch(&format!(
                    "ALTER TABLE {} RENAME TO {}",
                    quote(&before),
                    quote(&after)
                ))?;
            }
            // The normal migration recreates all declared indexes under their current names.
            e.indexes.clear();
            for f in &mut e.fields {
                f.unique = false;
            }
        }
        for f in &mut e.fields {
            if let Some(to) = replacements.get(&f.target) {
                f.target.clone_from(to);
            }
        }
    }
    Ok(())
}
fn validate(db: &mut dyn Driver, model: &Model) -> Result<()> {
    use std::collections::BTreeSet;
    for e in &model.entities {
        let table = e.table();
        let mut q = Query::new("");
        let name = q.param(Bind::Text(table.clone()), db.dialect());
        q.sql = match db.dialect() {
            Dialect::Sqlite => format!(
                "SELECT name AS value FROM pragma_table_info({name}) WHERE \"notnull\"=1 AND dflt_value IS NULL AND pk=0"
            ),
            Dialect::Postgres => format!(
                "SELECT a.attname::text AS value FROM pg_attribute a JOIN pg_class t ON t.oid=a.attrelid JOIN pg_namespace n ON n.oid=t.relnamespace WHERE n.nspname=current_schema() AND t.relname={name} AND a.attnum>0 AND NOT a.attisdropped AND a.attnotnull AND NOT a.atthasdef AND a.attidentity='' AND a.attgenerated=''"
            ),
        };
        let columns: BTreeSet<_> = e
            .fields
            .iter()
            .filter(|f| f.is_column())
            .map(|f| f.column())
            .collect();
        for field in db.rows(q)? {
            if !columns.contains(&field) {
                return Err(Fault::precondition(format!(
                    "schema drifted: unrecognized required column {table}.{field} has no default. Review this repair before applying it:\nALTER TABLE {} DROP COLUMN {};",
                    quote(&table),
                    quote(&field)
                )));
            }
        }
        if db.dialect() == Dialect::Postgres {
            let mut q = Query::new("");
            let name = q.param(Bind::Text(table.clone()), db.dialect());
            q.sql = format!(
                "SELECT c.relname::text AS value FROM pg_index i JOIN pg_class t ON t.oid=i.indrelid JOIN pg_namespace n ON n.oid=t.relnamespace JOIN pg_class c ON c.oid=i.indexrelid WHERE n.nspname=current_schema() AND t.relname={name} AND (NOT i.indisvalid OR NOT i.indisready)"
            );
            let declared: BTreeSet<_> = e.indexes().iter().map(|idx| e.index_name(idx)).collect();
            for index in db.rows(q)? {
                if declared.contains(&index) {
                    return Err(Fault::precondition(format!(
                        "declared index {index} on {table} is invalid or unready; repair the index before starting"
                    )));
                }
                eprintln!("unmanaged invalid or unready index {index} on {table}");
            }
        }
    }
    Ok(())
}
