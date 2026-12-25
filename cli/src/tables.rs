//! `storage::TABLES`: every table of the schema and whose its rows are, for code
//! of an application's that decides for every table: a tenant purged, exported
//! or restored. payday's `pd.Tables`.
use crate::Result;
use paydirt_model::{Model, Of};
use serde_json::Value;
use std::{collections::BTreeMap, fmt::Write, fs, path::Path};

pub(crate) fn generate(work: &Path, model: &Model) -> Result<()> {
    let root = work.join("generated/storage");
    let policies: BTreeMap<String, Value> =
        serde_json::from_slice(&fs::read(root.join("policies.json"))?)?;
    let mut out = String::from(
        "\n/// Every table of this schema, payday's own among them, each with whose its rows
/// are: a table before every table it refers to, but for ones that refer to each
/// other. Delete rows in this order and write them in the other. A table made
/// beside the schema is not here.
pub const TABLES: &[::paydirt_store::paydirt_model::Table] = {
    use ::paydirt_store::paydirt_model::{Of, Table};
    &[\n",
    );
    for table in model.tables(|name| policies.get(name).map(|p| &p["entity"]))? {
        let of = match table.of {
            Of::Tenant => "Tenant",
            Of::Global => "Global",
            Of::Payday => "Payday",
        };
        writeln!(
            out,
            "        Table {{ name: {:?}, entity: {:?}, domain: {}, of: Of::{of} }},",
            table.name, table.entity, table.domain
        )?;
    }
    out.push_str("    ]\n};\n");
    let sinks = root.join("sinks.rs");
    let mut source = fs::read_to_string(&sinks)?;
    source.push_str(&out);
    fs::write(sinks, source)?;
    Ok(())
}
