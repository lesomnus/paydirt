use crate::{
    Fault, Result, Transaction,
    driver::{Bind, Query},
    value,
};
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use paydirt_model::{Dialect, Entity, Field, quote};
use serde_json::{Value, json};

fn from_cursor(field: &Field, v: &Value) -> Result<Value> {
    if field.kind == "UUID" {
        let uuid = v
            .as_str()
            .ok_or_else(|| Fault::invalid("invalid UUID cursor"))?;
        let bytes = hex::decode(uuid.replace('-', ""))
            .map_err(|_| Fault::invalid("invalid UUID cursor"))?;
        if bytes.len() != 16 {
            return Err(Fault::invalid("invalid UUID cursor"));
        }
        return Ok(value::encoded(&bytes));
    }
    Ok(v.clone())
}
fn to_cursor(field: &Field, v: &Value) -> Result<Value> {
    if field.kind == "UUID" {
        let hex = hex::encode(value::bytes(v)?);
        if hex.len() != 32 {
            return Err(Fault::internal("invalid stored UUID"));
        }
        return Ok(json!(format!(
            "{}-{}-{}-{}-{}",
            &hex[..8],
            &hex[8..12],
            &hex[12..16],
            &hex[16..20],
            &hex[20..]
        )));
    }
    Ok(v.clone())
}

/// A field of an entity's `<Entity>Filter` but its `ref`: what a filter that
/// sets it holds a row to.
pub(crate) struct Condition<'a> {
    pub name: String,
    pub number: u32,
    field: &'a Field,
    side: Side,
}
#[derive(Clone, Copy, PartialEq)]
enum Side {
    Is,
    From,
    Until,
}
/// The condition the filter field `json` is, by what `list` declares: a field
/// of `by` is the entity's own, at its number, and one of `range` is two, the
/// halves of `[<field>_from, <field>_until)`, at `1000 + 2n` and `1001 + 2n`.
pub(crate) fn condition<'a>(e: &'a Entity, list: &Value, json: &str) -> Option<Condition<'a>> {
    let declared = |key: &str| {
        list[key]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|v| e.field(v["name"].as_str()?).ok())
    };
    let by = declared("by").map(|f| (f.name.clone(), f.number, f, Side::Is));
    let range = declared("range").flat_map(|f| {
        let n = 1000 + 2 * f.number;
        [
            (format!("{}_from", f.name), n, f, Side::From),
            (format!("{}_until", f.name), n + 1, f, Side::Until),
        ]
    });
    by.chain(range)
        .find(|(name, ..)| heck::AsLowerCamelCase(name).to_string() == json)
        .map(|(name, number, field, side)| Condition {
            name,
            number,
            field,
            side,
        })
}
/// Whether the interval from `a` until `b` holds anything: two bounds of one
/// field, which is a time or an integer.
fn before(a: &Bind, b: &Bind) -> bool {
    match (a, b) {
        (Bind::Text(a), Bind::Text(b)) => a < b,
        (Bind::Integer(a), Bind::Integer(b)) => a < b,
        (Bind::Big(a), Bind::Big(b)) => a < b,
        _ => false,
    }
}

impl Transaction<'_> {
    /// The rows whose `c.field` is on the side of the bound `v` that `c` says.
    /// A NULL is on neither. An interval that holds nothing is refused at its
    /// `_until`, since no row could match it.
    fn bounded(
        &mut self,
        q: &mut Query,
        filter: &Value,
        c: &Condition<'_>,
        v: &Value,
    ) -> Result<String> {
        let bound = |name: &str, v: &Value| value::bind(c.field, v).map_err(|err| err.at(name));
        let from = format!("{}_from", c.field.name);
        if c.side == Side::Until
            && let Some(v0) = filter.get(heck::AsLowerCamelCase(&from).to_string())
            && !before(&bound(&from, v0)?, &bound(&c.name, v)?)
        {
            let until = &c.name;
            return Err(Fault::field(
                until,
                &format!(
                    "{from} is not before {until}, and the interval is [{from}, {until}): it holds nothing, so no row could match"
                ),
            ));
        }
        let param = q.param(bound(&c.name, v)?, self.db.dialect());
        let op = if c.side == Side::From { ">=" } else { "<" };
        Ok(format!("r.{}{op}{param}", quote(&c.field.column())))
    }
    fn same(&mut self, q: &mut Query, f: &Field, v: &Value) -> Result<String> {
        let bound = match self.resolved(f, v) {
            Ok(b) => b,
            Err(err) if err.code == "not_found" => return Ok("1=0".into()),
            Err(err) => return Err(err),
        };
        let param = q.param(bound, self.db.dialect());
        Ok(format!("r.{}={param}", quote(&f.column())))
    }
    fn filters(&mut self, e: &Entity, q: &mut Query, fs: &[Value], spec: &Value) -> Result<String> {
        if fs.len() > crate::MOST_FILTERS {
            return Err(
                Fault::invalid(format!("at most {} filters", crate::MOST_FILTERS)).at("filters"),
            );
        }
        let any = fs
            .iter()
            .enumerate()
            .map(|(i, filter)| {
                self.filter(e, q, filter, spec)
                    .map_err(|err| err.at(&format!("filters[{i}]")))
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(format!("({})", any.join(" OR ")))
    }
    fn filter(
        &mut self,
        e: &Entity,
        q: &mut Query,
        filter: &Value,
        spec: &Value,
    ) -> Result<String> {
        let mut and = Vec::new();
        for (name, v) in filter
            .as_object()
            .ok_or_else(|| Fault::invalid("filter must be a message"))?
        {
            if name == "ref" {
                self.check_reference(e, v, "ref")?;
                for (f, part) in self.key_parts(e, v)? {
                    and.push(self.same(q, f, part)?);
                }
            } else {
                let c = condition(e, spec, name).ok_or_else(|| {
                    Fault::field(&heck::AsSnakeCase(name).to_string(), "undeclared filter")
                })?;
                let (name, f) = (c.name.as_str(), c.field);
                if c.side != Side::Is {
                    and.push(self.bounded(q, filter, &c, v)?);
                } else if f.collection == "map" {
                    let entries = v
                        .as_object()
                        .ok_or_else(|| Fault::field(name, "expected label map"))?;
                    if entries.is_empty() {
                        continue;
                    }
                    if entries.values().any(|value| !value.is_string()) {
                        return Err(Fault::field(name, "expected string label values"));
                    }
                    let dialect = self.db.dialect();
                    let wanted = q.param(Bind::Text(v.to_string()), dialect);
                    let column = quote(&f.column());
                    and.push(match dialect {
                        Dialect::Postgres => format!("r.{column}::jsonb @> {wanted}::jsonb"),
                        Dialect::Sqlite => format!(
                            "NOT EXISTS (SELECT 1 FROM json_each({wanted}) want WHERE NOT EXISTS \
                                 (SELECT 1 FROM json_each(r.{column}) have WHERE have.key=want.key \
                                  AND have.type='text' AND have.value=want.value))"
                        ),
                    });
                } else {
                    and.push(self.same(q, f, v).map_err(|err| err.at(name))?);
                }
            }
        }
        if and.is_empty() {
            return Err(Fault::invalid("a filter that names nothing"));
        }
        Ok(format!("({})", and.join(" AND ")))
    }
    pub(crate) fn list(&mut self, e: &Entity, req: &Value) -> Result<Value> {
        let spec = &self
            .policies
            .get(&e.name)
            .ok_or_else(|| Fault::unsupported("no list"))?
            .entity["list"];
        if spec.is_null() {
            return Err(Fault::unsupported("list is not declared"));
        }
        self.selection(e, &req["select"])?;
        let mut q = Query::new("");
        let mut clauses = self.wall(e, &mut q)?;
        if let Some(fs) = req["filters"].as_array().filter(|fs| !fs.is_empty()) {
            clauses.push(self.filters(e, &mut q, fs, spec)?);
        }
        let order_name = req["order"].as_str().unwrap_or("");
        let prefix = format!(
            "{}_LIST_ORDER_",
            heck::AsShoutySnakeCase(e.name.rsplit('.').next().unwrap())
        );
        let order_number = req["order"].as_i64().unwrap_or(0);
        let mut tag = String::new();
        let mut columns = &spec["order"];
        if order_number != 0
            || !matches!(order_name, "") && order_name != format!("{prefix}UNSPECIFIED")
        {
            let orders = spec["orders"]
                .as_array()
                .ok_or_else(|| Fault::invalid("unknown list order").at("order"))?;
            // An order the schema declares comes by its name. A bare number is
            // one the enum does not have, whatever place in `orders` it says:
            // a value is made of the order's name, and not of its position.
            let entry = orders
                .iter()
                .find(|o| {
                    o["name"]
                        .as_str()
                        .is_some_and(|n| order_name == format!("{prefix}{}", n.to_uppercase()))
                })
                .ok_or_else(|| Fault::invalid("unknown list order").at("order"))?;
            tag = entry["name"].as_str().unwrap().into();
            columns = &entry["order"];
        }
        let reverse = req["reverse"] == true;
        if reverse {
            tag.push_str("/reverse");
        }
        let order = columns
            .as_array()
            .ok_or_else(|| Fault::invalid("missing list order"))?
            .iter()
            .map(|o| {
                Ok((
                    e.field(
                        o["field"]["name"]
                            .as_str()
                            .ok_or_else(|| Fault::invalid("missing order field"))?,
                    )
                    .map_err(Fault::invalid)?,
                    (o["desc"] == true) ^ reverse,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        if let Some(token) = req["after"].as_str().filter(|s| !s.is_empty()) {
            let bad = || Fault::invalid("cursor does not match list order").at("after");
            let bytes = URL_SAFE_NO_PAD.decode(token).map_err(|_| bad())?;
            let values: Vec<Value> = serde_json::from_slice(&bytes).map_err(|_| bad())?;
            let prefix = usize::from(!tag.is_empty());
            if values.len() != order.len() + prefix || (prefix == 1 && values[0] != tag) {
                return Err(bad());
            }
            let mut equals = Vec::new();
            let mut after = Vec::new();
            for ((f, desc), v) in order.iter().zip(&values[prefix..]) {
                let b = from_cursor(f, v)
                    .and_then(|v| value::bind(f, &v))
                    .map_err(|_| bad())?;
                let param = q.param(b, self.db.dialect());
                let col = format!("r.{}", quote(&f.column()));
                let mut leg = equals.clone();
                leg.push(format!("{col}{}{param}", if *desc { "<" } else { ">" }));
                after.push(format!("({})", leg.join(" AND ")));
                equals.push(format!("{col}={param}"));
            }
            clauses.push(format!("({})", after.join(" OR ")));
        }
        let default = spec["size"].as_i64().unwrap_or(50);
        let max = spec["max"].as_i64().unwrap_or(100);
        let n = req["size"]
            .as_i64()
            .filter(|v| *v > 0)
            .unwrap_or(default)
            .min(max);
        let by = order
            .iter()
            .map(|(f, d)| {
                format!(
                    "r.{} {}",
                    quote(&f.column()),
                    if *d { "DESC" } else { "ASC" }
                )
            })
            .collect::<Vec<_>>()
            .join(",");
        if clauses.is_empty() {
            clauses.push("1=1".into());
        }
        q.sql = format!(
            "SELECT {} AS value FROM {} AS r WHERE {} ORDER BY {by} LIMIT {}",
            self.project_sql(e)?,
            quote(&e.table()),
            clauses.join(" AND "),
            n + 1
        );
        let mut rows = self
            .db
            .rows(q)?
            .iter()
            .map(|raw| self.decode_row(e, raw))
            .collect::<Result<Vec<_>>>()?;
        let mut next = String::new();
        if rows.len() > n as usize {
            rows.pop();
            let last = rows
                .last()
                .ok_or_else(|| Fault::invalid("invalid page limit"))?;
            let mut values = Vec::new();
            if !tag.is_empty() {
                values.push(json!(tag));
            }
            for (f, _) in &order {
                values.push(to_cursor(f, &last[&f.json])?);
            }
            next = URL_SAFE_NO_PAD
                .encode(serde_json::to_vec(&values).map_err(|e| Fault::internal(e.to_string()))?);
        }
        // A select says what each row is answered with, as a Get's does; with
        // none, a row is every column and each edge the list declares `with`
        // loaded whole.
        let mut select = req["select"].clone();
        if select.is_null() {
            select = json!({"all":true});
            for field in spec["with"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|v| v["name"].as_str())
            {
                let f = e.field(field).map_err(Fault::invalid)?;
                select[&f.json] = json!({"all":true});
            }
        }
        let items = rows
            .into_iter()
            .map(|row| self.image(e, row, &select))
            .collect::<Result<Vec<_>>>()?;
        Ok(json!({"items":items,"next":next}))
    }
}
