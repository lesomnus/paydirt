//! Relational schema shared by code generation, migrations, and the Diesel store.
use heck::ToSnakeCase;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, fmt::Write};

pub type Result<T> = std::result::Result<T, String>;
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct Model {
    pub version: u32,
    pub entities: Vec<Entity>,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct Entity {
    pub name: String,
    pub key: String,
    pub fields: Vec<Field>,
    pub indexes: Vec<Index>,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct Field {
    pub name: String,
    pub json: String,
    pub number: u32,
    pub kind: String,
    #[serde(default)]
    pub collection: String,
    #[serde(default)]
    pub target: String,
    #[serde(default)]
    pub inverse: String,
    #[serde(default)]
    pub nullable: bool,
    #[serde(default)]
    pub immutable: bool,
    #[serde(default)]
    pub unique: bool,
    pub default: Option<String>,
    #[serde(default)]
    pub version: bool,
    #[serde(default)]
    pub erased: bool,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct Index {
    pub name: String,
    pub fields: Vec<String>,
    #[serde(default)]
    pub unique: bool,
    #[serde(default)]
    pub active_only: bool,
    #[serde(default)]
    pub hidden: bool,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dialect {
    Postgres,
    Sqlite,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scalar {
    Binary,
    Bool,
    Integer,
    BigInt,
    Double,
    Text,
}
impl Scalar {
    pub fn sql(self, dialect: Dialect) -> &'static str {
        match self {
            Self::Binary if dialect == Dialect::Postgres => "BYTEA",
            Self::Binary => "BLOB",
            Self::Bool => "BOOLEAN",
            Self::Integer => "INTEGER",
            Self::BigInt => "BIGINT",
            Self::Double => "DOUBLE PRECISION",
            Self::Text => "TEXT",
        }
    }
    pub fn diesel(self) -> &'static str {
        match self {
            Self::Binary => "Binary",
            Self::Bool => "Bool",
            Self::Integer => "Integer",
            Self::BigInt => "BigInt",
            Self::Double => "Double",
            Self::Text => "Text",
        }
    }
}
pub fn quote(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}
// Use field numbers for physical columns. A protobuf field rename retains all its data.
impl Field {
    pub fn is_column(&self) -> bool {
        self.inverse.is_empty() && (self.target.is_empty() || self.collection.is_empty())
    }
    pub fn column(&self) -> String {
        format!("f{}", self.number)
    }
    // A list keeps its elements as protobuf JSON, where an identifier is the
    // same base64 bytes it is as `bytes`. So `(orm.field) = {type: TYPE_UUID}`
    // on a repeated `bytes` field says what the elements are and changes
    // nothing that is stored.
    fn stored_kind(&self) -> &str {
        match (self.collection.as_str(), self.kind.as_str()) {
            ("list", "UUID") => "BYTES",
            (_, kind) => kind,
        }
    }
    pub fn scalar(&self) -> Result<Scalar> {
        if !self.collection.is_empty() {
            return Ok(Scalar::Text);
        }
        Ok(match self.kind.as_str() {
            "BYTES" | "UUID" => Scalar::Binary,
            "BOOL" => Scalar::Bool,
            "INT32" | "SINT32" | "SFIXED32" => Scalar::Integer,
            "INT64" | "SINT64" | "SFIXED64" | "UINT32" | "FIXED32" => Scalar::BigInt,
            "FLOAT" | "DOUBLE" => Scalar::Double,
            // UInt64 uses fixed-width decimals. Both engines sort the entire unsigned range.
            "UINT64" | "FIXED64" | "ENUM" | "TIME" | "STRING" | "JSON" | "MESSAGE" => Scalar::Text,
            other => return Err(format!("unsupported ORM field type {other}")),
        })
    }
}
fn sql_name(s: &str) -> String {
    if s.len() <= 63 {
        return s.into();
    }
    let hash = s.bytes().fold(0xcbf29ce484222325u64, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x100000001b3)
    });
    format!("{}_{hash:016x}", &s[..s.floor_char_boundary(46)])
}
impl Entity {
    pub fn table(&self) -> String {
        sql_name(&format!("pd_{}", self.name.replace('.', "__")))
    }
    pub fn index_name(&self, index: &Index) -> String {
        sql_name(&format!("{}__{}", self.table(), index.name))
    }
    pub fn edge_table(&self, field: &Field) -> String {
        sql_name(&format!("{}__edge_{}", self.table(), field.number))
    }
    pub fn managed_tables(&self) -> Vec<String> {
        let table = self.table();
        let mut names = vec![table.clone()];
        names.extend(
            self.fields
                .iter()
                .filter(|f| !f.is_column() && f.inverse.is_empty())
                .map(|f| self.edge_table(f)),
        );
        names
    }
    pub fn field(&self, name: &str) -> Result<&Field> {
        self.fields
            .iter()
            .find(|f| f.name == name)
            .ok_or_else(|| format!("unknown {} field {name}", self.name))
    }
    pub fn key(&self) -> Result<&Field> {
        self.field(&self.key)
    }
    pub fn erased(&self) -> Option<&Field> {
        self.fields.iter().find(|f| f.erased)
    }
    pub fn indexes(&self) -> Vec<Index> {
        let mut indexes = self.indexes.clone();
        for f in &self.fields {
            if !f.is_column()
                || !f.unique
                || f.name == self.key
                || indexes
                    .iter()
                    .any(|i| i.unique && i.fields.as_slice() == std::slice::from_ref(&f.name))
            {
                continue;
            }
            indexes.push(Index {
                name: format!("field_{}", f.number),
                fields: vec![f.name.clone()],
                unique: true,
                active_only: self.erased().is_some(),
                hidden: false,
            });
        }
        indexes
    }
}
/// Whose the rows of a table are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Of {
    /// Each row is a tenant's: by a column, by an edge, or by a path of edges
    /// to a row that has one. The tenant's own table is one, and so are
    /// payday's that hold a tenant's data: its holders, its past, its
    /// notifications and its entitlements.
    Tenant,
    /// An application's table declared `global`: its rows are no tenant's.
    Global,
    /// A table payday keeps its own records in, and alone removes rows from. A
    /// purge or an export of an application's passes over it. The trail, the
    /// access record and the seals name a tenant and go with it by the trail's
    /// own `purge`; the rest are the deployment's.
    Payday,
}
impl Of {
    /// Whose the rows of an entity's table are, by its `(payday.entity)`. A
    /// marker nothing here names is refused: whether an application's purge
    /// removes the rows of a table payday adds is said as it is added.
    pub fn declared(entity: &serde_json::Value) -> Result<Self> {
        match &entity["own"] {
            serde_json::Value::Null => {}
            own => match own.as_str().unwrap_or_default() {
                "OWN_UNSPECIFIED"
                | "OWN_TENANT"
                | "OWN_HOLDER"
                | "OWN_EVENT"
                | "OWN_FACT"
                | "OWN_NOTIFICATION"
                | "OWN_NOTIFICATION_RECEIPT"
                | "OWN_ENTITLEMENT" => {}
                "OWN_AUDIT" | "OWN_ACCESS" | "OWN_ROW_SEAL" | "OWN_ARCHIVED" | "OWN_OWED"
                | "OWN_OUTBOX" | "OWN_SEARCH_STALE" | "OWN_STORE_MARK" => return Ok(Self::Payday),
                _ => return Err(format!("nothing says whose the rows of payday's {own} are")),
            },
        }
        Ok(if entity.get("global").is_some() {
            Self::Global
        } else {
            Self::Tenant
        })
    }
}
/// One table of an application's schema, as `paydirt gen` lists them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Table<S = &'static str> {
    /// The table's name in the database.
    pub name: S,
    /// The full name of the entity whose rows it holds, or whose edge it keeps.
    pub entity: S,
    /// That entity's domain.
    pub domain: u8,
    pub of: Of,
}

impl Model {
    /// Every table a migration of this schema makes, each once and before every
    /// table it holds a key to, so that rows can be deleted in this order and
    /// written in the other. A key to its own table orders nothing, and tables
    /// whose keys go round in a circle have no such order among themselves:
    /// they are still before what they refer to outside it. `declared` answers
    /// an entity's `(payday.entity)`.
    ///
    /// Tables made beside the schema are not here: an application's own, and
    /// the bookkeeping Paydirt keeps in ones named `paydirt_...`.
    pub fn tables<'a>(
        &self,
        declared: impl Fn(&str) -> Option<&'a serde_json::Value>,
    ) -> Result<Vec<Table<String>>> {
        fn walk<'m>(
            model: &'m Model,
            entity: &'m Entity,
            seen: &mut BTreeSet<&'m str>,
            out: &mut Vec<&'m Entity>,
        ) -> Result<()> {
            if !seen.insert(&entity.name) {
                return Ok(());
            }
            for field in &entity.fields {
                if field.is_column() && !field.target.is_empty() {
                    walk(model, model.entity(&field.target)?, seen, out)?;
                }
            }
            out.push(entity);
            Ok(())
        }
        // The order a walk along the keys leaves the entities in, backwards:
        // begun backwards as well, tables with nothing between them come out by
        // name.
        let mut entities: Vec<_> = self.entities.iter().collect();
        entities.sort_by(|a, b| b.name.cmp(&a.name));
        let (mut seen, mut parents_first) = (BTreeSet::new(), Vec::new());
        for entity in entities {
            walk(self, entity, &mut seen, &mut parents_first)?;
        }
        // A table of an edge refers to two others, and nothing to it.
        let (mut edges, mut tables) = (Vec::new(), Vec::new());
        for entity in parents_first.into_iter().rev() {
            let options =
                declared(&entity.name).ok_or_else(|| format!("no policy for {}", entity.name))?;
            let domain = options["domain"]
                .as_u64()
                .and_then(|n| u8::try_from(n).ok())
                .ok_or_else(|| format!("{} has no domain", entity.name))?;
            let of = Of::declared(options)?;
            for name in entity.managed_tables() {
                let to = if name == entity.table() {
                    &mut tables
                } else {
                    &mut edges
                };
                to.push(Table {
                    name,
                    entity: entity.name.clone(),
                    domain,
                    of,
                });
            }
        }
        edges.append(&mut tables);
        Ok(edges)
    }
    pub fn parse(bytes: &[u8]) -> Result<Self> {
        let model: Self = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        if model.version != 1 {
            return Err(format!("unsupported storage format {}", model.version));
        }
        Ok(model)
    }
    pub fn entity(&self, name: &str) -> Result<&Entity> {
        self.entities
            .iter()
            .find(|e| e.name == name)
            .ok_or_else(|| format!("unknown ORM entity {name}"))
    }
    pub fn scalar(&self, f: &Field) -> Result<Scalar> {
        if f.target.is_empty() {
            f.scalar()
        } else {
            self.entity(&f.target)?.key()?.scalar()
        }
    }
    pub fn ddl(&self, dialect: Dialect) -> Result<String> {
        self.migration(None, dialect)
    }
    pub fn migration(&self, previous: Option<&Model>, dialect: Dialect) -> Result<String> {
        if let Some(old) = previous {
            for entity in &old.entities {
                let next = self
                    .entity(&entity.name)
                    .map_err(|_| format!("migration would remove {}", entity.name))?;
                if entity.key()?.number != next.key()?.number {
                    return Err(format!("primary key changed on {}", entity.name));
                }
                for field in &entity.fields {
                    let to = next
                        .fields
                        .iter()
                        .find(|f| f.number == field.number)
                        .ok_or_else(|| {
                            format!("migration would remove {}.{}", entity.name, field.name)
                        })?;
                    if field.stored_kind() != to.stored_kind()
                        || field.target != to.target
                        || field.nullable != to.nullable
                        || field.collection != to.collection
                        || field.inverse != to.inverse
                        || field.erased != to.erased
                        || field.version != to.version
                    {
                        return Err(format!(
                            "incompatible storage change on {}.{}",
                            entity.name, field.name
                        ));
                    }
                }
            }
        }
        let mut sql = String::new();
        let mut later = String::new();
        let mut names = BTreeSet::new();
        for e in &self.entities {
            let old = previous.and_then(|m| m.entities.iter().find(|other| other.name == e.name));
            let table = e.table();
            if !names.insert(table.to_ascii_lowercase()) {
                return Err(format!("duplicate table {table}"));
            }
            let mut defs = Vec::new();
            for f in &e.fields {
                if old.is_some_and(|ent| ent.fields.iter().any(|v| v.number == f.number)) {
                    continue;
                }
                if !f.is_column() {
                    // Inverse properties read the owning side. A forward collection
                    // uses a relation table whose two references are checked by the DB.
                    if f.inverse.is_empty() {
                        let target = self.entity(&f.target)?;
                        let link = e.edge_table(f);
                        if !names.insert(link.to_ascii_lowercase()) {
                            return Err(format!("duplicate table {link}"));
                        }
                        let one_owner = target.fields.iter().any(|r| {
                            r.target == e.name && r.inverse == f.name && r.collection.is_empty()
                        });
                        writeln!(later,"CREATE TABLE {} (owner {} NOT NULL REFERENCES {} ({}), target {} NOT NULL REFERENCES {} ({}), PRIMARY KEY (owner, target){});",
                            quote(&link), self.scalar(e.key()?)?.sql(dialect),quote(&table),quote(&e.key()?.column()),
                            self.scalar(target.key()?)?.sql(dialect),quote(&target.table()),quote(&target.key()?.column()),
                            if one_owner { ", UNIQUE (target)" } else { "" }).unwrap();
                    }
                    continue;
                }
                let col = quote(&f.column());
                let mut def = format!("{col} {}", self.scalar(f)?.sql(dialect));
                if !f.nullable || f.name == e.key {
                    def.push_str(" NOT NULL");
                }
                if f.name == e.key {
                    def.push_str(" PRIMARY KEY");
                }
                if !f.target.is_empty() {
                    let to = self.entity(&f.target)?;
                    if to.fields.iter().any(|r| {
                        r.target == e.name && r.inverse == f.name && r.collection.is_empty()
                    }) {
                        def.push_str(" UNIQUE");
                    }
                    let target = format!(
                        "REFERENCES {} ({})",
                        quote(&to.table()),
                        quote(&to.key()?.column())
                    );
                    if dialect == Dialect::Sqlite {
                        write!(def, " {target}").unwrap();
                    } else {
                        writeln!(
                            later,
                            "ALTER TABLE {} ADD FOREIGN KEY ({col}) {target};",
                            quote(&table)
                        )
                        .unwrap();
                    }
                }
                if old.is_some() {
                    if !f.nullable {
                        let default = match (&*f.collection, f.default.as_deref(), self.scalar(f)?)
                        {
                            ("map", _, _) => "'{}'".into(),
                            ("list", _, _) => "'[]'".into(),
                            ("", Some(""), Scalar::Text) if f.kind == "STRING" => "''".into(),
                            ("", Some(""), Scalar::Bool) => "FALSE".into(),
                            ("", Some(""), Scalar::Integer | Scalar::BigInt | Scalar::Double) => {
                                "0".into()
                            }
                            ("", Some(v), Scalar::Text) if f.kind == "STRING" => {
                                format!("'{}'", v.replace('\'', "''"))
                            }
                            _ => {
                                return Err(format!(
                                    "new required field {}.{} needs a backfill",
                                    e.name, f.name
                                ));
                            }
                        };
                        write!(def, " DEFAULT {default}").unwrap();
                    }
                    writeln!(sql, "ALTER TABLE {} ADD COLUMN {def};", quote(&table)).unwrap();
                } else {
                    defs.push(def);
                }
            }
            if old.is_none() {
                writeln!(
                    sql,
                    "CREATE TABLE {} (\n  {}\n);",
                    quote(&table),
                    defs.join(",\n  ")
                )
                .unwrap();
            }
            let signature = |ent: &Entity, idx: &Index| -> Result<_> {
                Ok((
                    idx.unique,
                    idx.active_only,
                    idx.fields
                        .iter()
                        .map(|f| ent.field(f).map(|c| c.number))
                        .collect::<Result<Vec<_>>>()?,
                ))
            };
            if let Some(old) = old {
                for idx in old.indexes() {
                    let keep = if let Some(new) = e.indexes().iter().find(|i| i.name == idx.name) {
                        signature(old, &idx)? == signature(e, new)?
                    } else {
                        false
                    };
                    if !keep {
                        writeln!(sql, "DROP INDEX {};", quote(&e.index_name(&idx))).unwrap();
                    }
                }
            }
            for i in e.indexes() {
                if let Some(old) = old
                    && let Some(was) = old.indexes().iter().find(|idx| idx.name == i.name)
                    && signature(old, was)? == signature(e, &i)?
                {
                    continue;
                }

                let name = e.index_name(&i);
                if !names.insert(name.to_ascii_lowercase()) {
                    return Err(format!("duplicate index {name}"));
                }
                let cols = i
                    .fields
                    .iter()
                    .map(|n| e.field(n).map(|f| quote(&f.column())))
                    .collect::<Result<Vec<_>>>()?;
                let active = if i.active_only {
                    format!(
                        " WHERE {} IS NULL",
                        quote(&e.erased().ok_or("missing erase field")?.column())
                    )
                } else {
                    String::new()
                };
                writeln!(
                    later,
                    "CREATE {}INDEX {} ON {} ({}){active};",
                    if i.unique { "UNIQUE " } else { "" },
                    quote(&name),
                    quote(&table),
                    cols.join(", ")
                )
                .unwrap();
            }
        }
        sql.push_str(&later);
        Ok(sql)
    }
    pub fn diesel_tables(&self) -> Result<String> {
        let mut out = String::from("// @generated by paydirt.\n");
        let mut modules = BTreeSet::new();
        for e in &self.entities {
            let module = e.table().to_snake_case();
            if !modules.insert(module.clone()) {
                return Err(format!("ambiguous Diesel module {module}"));
            }
            writeln!(
                out,
                "::diesel::table! {{\n    #[sql_name = {:?}]\n    {module} ({}) {{",
                e.table(),
                e.key()?.column()
            )
            .unwrap();
            for f in e.fields.iter().filter(|f| f.is_column()) {
                let t = self.scalar(f)?.diesel();
                let t = if f.nullable {
                    format!("Nullable<{t}>")
                } else {
                    t.to_owned()
                };
                writeln!(
                    out,
                    "        /// {}.{}\n        {} -> {t},",
                    e.name,
                    f.name,
                    f.column()
                )
                .unwrap();
            }
            out.push_str("    }\n}\n");
        }
        Ok(out)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn held(kind: &str, collection: &str) -> Model {
        let model = json!({"version":1,"entities":[{"name":"app.Owed","key":"id","fields":[
            {"name":"id","json":"id","number":1,"kind":"UUID"},
            {"name":"held_by","json":"heldBy","number":9,"kind":kind,"collection":collection}
        ],"indexes":[]}]});
        Model::parse(model.to_string().as_bytes()).unwrap()
    }

    #[test]
    fn a_list_of_identifiers_is_stored_as_its_bytes_were() {
        for dialect in [Dialect::Postgres, Dialect::Sqlite] {
            let (bytes, ids) = (held("BYTES", "list"), held("UUID", "list"));
            assert_eq!(ids.migration(Some(&bytes), dialect).unwrap(), "");
            assert_eq!(bytes.migration(Some(&ids), dialect).unwrap(), "");
            assert_eq!(
                held("UUID", "")
                    .migration(Some(&held("BYTES", "")), dialect)
                    .unwrap_err(),
                "incompatible storage change on app.Owed.held_by"
            );
        }
    }
    /// payday's TestTablesComeBeforeWhatTheyReferTo: whatever the names say,
    /// through a global entity, and with two that refer to each other.
    #[test]
    fn a_table_comes_before_every_table_it_refers_to() {
        let schema = [
            (
                "Tenant",
                json!({"domain":1,"own":"OWN_TENANT","tenant":{}}),
                vec![],
            ),
            ("Plan", json!({"domain":20,"global":{}}), vec![]),
            ("Zone", json!({"domain":21}), vec!["Tenant", "Zone", "Plan"]),
            ("Arm", json!({"domain":22}), vec!["Tenant", "Zone", "Base"]),
            ("Base", json!({"domain":23}), vec!["Tenant", "Arm"]),
            (
                "Tool",
                json!({"domain":24,"tenanted":{"via":"arm.tenant"}}),
                vec!["Arm"],
            ),
            ("Audit", json!({"domain":3,"own":"OWN_AUDIT"}), vec![]),
        ];
        let entities: Vec<_> = schema
            .iter()
            .map(|(name, _, targets)| {
                let mut fields = vec![json!({"name":"id","json":"id","number":1,"kind":"UUID"})];
                for (i, to) in targets.iter().enumerate() {
                    fields.push(json!({"name":format!("e{i}"),"json":format!("e{i}"),"number":i+2,"kind":"MESSAGE","target":format!("app.{to}")}));
                }
                // An edge to many, which has a table of its own.
                if *name == "Plan" {
                    fields.push(json!({"name":"tools","json":"tools","number":9,"kind":"MESSAGE","collection":"list","target":"app.Tool"}));
                }
                json!({"name":format!("app.{name}"),"key":"id","fields":fields,"indexes":[]})
            })
            .collect();
        let model = Model::parse(
            json!({"version":1,"entities":entities})
                .to_string()
                .as_bytes(),
        )
        .unwrap();
        let declared = |name: &str| {
            schema
                .iter()
                .find(|(n, ..)| name.strip_prefix("app.") == Some(*n))
                .map(|(_, options, _)| options)
        };
        let tables = model.tables(declared).unwrap();
        let at = |name: &str| {
            let name = format!("pd_app__{name}");
            tables.iter().position(|t| t.name == name).expect(&name)
        };
        assert_eq!(tables.len(), schema.len() + 1);
        for (child, parent) in [
            ("Tool", "Arm"),
            ("Arm", "Zone"),
            ("Zone", "Plan"),
            ("Zone", "Tenant"),
            // Of the two in the circle, both before what is outside it.
            ("Base", "Zone"),
            ("Base", "Tenant"),
            ("Tool", "Base"),
            ("Plan__edge_9", "Tool"),
            ("Plan__edge_9", "Plan"),
        ] {
            assert!(at(child) < at(parent), "{child} refers to {parent}");
        }
        for (name, of) in [
            ("Tenant", Of::Tenant),
            ("Tool", Of::Tenant),
            ("Plan", Of::Global),
            ("Plan__edge_9", Of::Global),
            ("Audit", Of::Payday),
        ] {
            assert_eq!(tables[at(name)].of, of, "{name}");
        }
        // A marker this build does not know is somebody's decision.
        assert!(Of::declared(&json!({"domain":252,"own":"OWN_LATER"})).is_err());
    }
}
