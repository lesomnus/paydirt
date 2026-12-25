//! payday's apptest cases of the relation name table
//! (`internal/apptest/cmd/relation_names_test.go`, `relation_read_test.go`
//! TestNoPatternSelectsARecordingEntity): what an engine is told each of the
//! reference app's entities is, read off the app's own model and policies.
use futures_util::future::BoxFuture;
use paydirt_store::relation::{Checker, Failed, Guard, Names, Options, Query};
use std::{collections::BTreeSet, path::Path, sync::Arc};

fn names() -> Option<(Names, serde_json::Value)> {
    let dir = std::env::var_os("PAYDIRT_REFERENCE_STORAGE")?;
    let dir = Path::new(&dir);
    let text = |n: &str| std::fs::read_to_string(dir.join(n)).unwrap();
    let (model, policies) = (text("model.json"), text("policies.json"));
    Some((
        Names::from_storage(&model, &policies).unwrap(),
        serde_json::from_str(&policies).unwrap(),
    ))
}

struct Refuses;
impl Checker for Refuses {
    fn check<'a>(&'a self, q: &'a Query) -> BoxFuture<'a, Result<Vec<bool>, Failed>> {
        Box::pin(async move { Ok(vec![false; q.items.len()]) })
    }
}
fn guard(n: &Names, entities: &[&str]) -> paydirt_store::Result<Guard> {
    Guard::new(
        Arc::new(Refuses),
        Options {
            entities: entities.iter().map(|v| v.to_string()).collect(),
            sleep: Some(Arc::new(|d| Box::pin(tokio::time::sleep(d)))),
            ..Default::default()
        },
        n.clone(),
    )
}

/// TestEveryEntityIsTypedAsItsTable: every entity with an identifier of its
/// own is in the table, typed as its message's name in lower case without the
/// package, no two alike, and read back from an identifier of its own; an
/// edge is named by its field and points at an entity with a type.
#[test]
fn every_entity_is_typed_as_its_table() {
    let Some((n, policies)) = names() else { return };
    let with_domain: BTreeSet<String> = policies
        .as_object()
        .unwrap()
        .iter()
        .filter(|(_, p)| p["entity"]["domain"].is_u64())
        .map(|(k, _)| k.clone())
        .collect();
    assert_eq!(
        n.entities().into_iter().collect::<BTreeSet<_>>(),
        with_domain
    );
    let mut owner = std::collections::BTreeMap::new();
    for e in n.entities() {
        let kind = n.kind(&e).unwrap();
        assert_eq!(kind, e.rsplit('.').next().unwrap().to_lowercase(), "{e}");
        assert!(
            owner.insert(kind.to_owned(), e.clone()).is_none(),
            "{e}: {kind} twice"
        );
        let domain = policies[&e]["entity"]["domain"].as_u64().unwrap() as u8;
        assert_eq!(n.kind_of(&paydirt::mint(domain)), Some(kind), "{e}");
        for edge in n.edges(&e) {
            assert!(!edge.field.ends_with("_id"), "{e}.{}", edge.field);
            assert!(
                n.kind(&edge.entity).is_some(),
                "{e}.{} points at {}",
                edge.field,
                edge.entity
            );
        }
    }
    assert_eq!(n.kind("app.Robot"), Some("robot"));
    assert_eq!(n.kind("shared.Thing"), Some("thing"));
}

/// TestASubjectIsTypedByItsIdentifier.
#[test]
fn a_subject_is_typed_by_its_identifier() {
    let Some((n, policies)) = names() else { return };
    for (e, want) in [("app.Holder", "holder"), ("app.Tenant", "tenant")] {
        let domain = policies[e]["entity"]["domain"].as_u64().unwrap() as u8;
        assert_eq!(n.kind_of(&paydirt::mint(domain)), Some(want));
    }
}

/// TestARobotsEdgesAreItsFields.
#[test]
fn a_robots_edges_are_its_fields() {
    let Some((n, _)) = names() else { return };
    let mut got: Vec<String> = n
        .edges("app.Robot")
        .iter()
        .map(|v| format!("{} {}", v.field, v.entity))
        .collect();
    got.sort();
    assert_eq!(
        got,
        ["cell app.Cell", "tenant app.Tenant", "thing shared.Thing"]
    );
}

/// TestTheRelationNamesSayWhatHoldsARowAndWhoCalls: the edge at field 3, then
/// the first edge of the path to the tenant; a caller is a holder.
#[test]
fn the_relation_names_say_what_holds_a_row_and_who_calls() {
    let Some((n, _)) = names() else { return };
    assert_eq!(
        n.parents("app.Robot"),
        ["cell", "tenant"],
        "its set, which is optional, then its tenant"
    );
    assert_eq!(n.parents("app.Cell"), ["tenant"]);
    assert_eq!(
        n.parents("app.Joint"),
        ["robot"],
        "a tenant reached through a robot"
    );
    assert_eq!(n.parents("app.Reading"), ["robot"]);
    assert_eq!(n.parents("app.Pairing"), ["lead"]);
    assert!(n.parents("app.Tenant").is_empty());
    assert!(n.parents("app.Fleet").is_empty());
    assert_eq!(n.subjects(), ["app.Holder"]);
}

/// TestARenamedEntityKeepsItsEarlierType: the robot was a droid.
#[test]
fn a_renamed_entity_keeps_its_earlier_type() {
    let Some((n, _)) = names() else { return };
    assert!(
        n.formerly("app.Robot").iter().any(|v| v == "droid"),
        "{:?}",
        n.formerly("app.Robot")
    );
}

/// TestNoPatternSelectsARecordingEntity: `*.*` asks about the app's entities,
/// its tenant and its holder, and none of payday's recording entities, which
/// are in the table all the same; naming one is refused when the Guard is made.
#[test]
fn no_pattern_selects_a_recording_entity() {
    let Some((n, _)) = names() else { return };
    let g = guard(&n, &["*.*"]).unwrap();
    for v in [
        "app.Robot",
        "app.Cell",
        "app.Tenant",
        "app.Holder",
        "shared.Thing",
    ] {
        assert!(g.decides("/app.RobotService/Get", v), "{v}");
    }
    for v in [
        "app.Audit",
        "app.Outbox",
        "app.Event",
        "app.Fact",
        "app.Access",
        "app.Archived",
        "app.RowSeal",
        "app.Owed",
        "app.StoreMark",
        "app.NotificationRecord",
        "app.Entitlement",
    ] {
        assert!(!g.decides("/app.RobotService/Get", v), "{v}");
        assert!(n.kind(v).is_some(), "{v} is not in the name table");
        assert!(guard(&n, &[v]).is_err(), "{v}");
    }
}
