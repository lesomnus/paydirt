#![cfg(feature = "client")]
//! payday's cases of a List bounded by a range and of a Watch that takes a
//! `ref` alone (`internal/apptest/cmd` range_test.go, watch_ref_test.go,
//! filter_refused_test.go, audit_filter_test.go), of what they ask of a request
//! on the wire and of a Guard. What a filter matches is held on the store, by
//! `runtime/tests/reference_cases/range.rs`.
use base64::{Engine as _, engine::general_purpose::STANDARD};
use buffa::Message;
use connectrpc::{ConnectError, ErrorCode, client::ClientConfig};
use fleet::{
    proto::app::{AuditListRequest, RobotFilter, RobotListRequest},
    router,
    services::app::{AuditServiceClient, RobotServiceClient},
    transport::{self, Database, MODEL, POLICIES},
};
use paydirt::refusal::violations;
use paydirt_store::{
    Call, Scope, Store,
    relation::{Options, Readable},
};
use paydirt_test::relation::Engine;
use serde_json::{Value, json};
use std::time::Duration;

type Transport = connectrpc::client::ServiceTransport<connectrpc::ConnectRpcService>;

struct Built {
    fixture: paydirt_test::Fixture,
    tenant: [u8; 16],
    holder: [u8; 16],
    /// a..f, the i-th made at `hour(i)`.
    robots: Vec<[u8; 16]>,
}

fn key(id: [u8; 16]) -> Value {
    json!({"id":STANDARD.encode(id)})
}
fn hour(i: usize) -> String {
    format!("2026-01-01T0{i}:00:00Z")
}

fn build() -> Built {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let tenant = paydirt_test::id(1, 300);
    let mut store = fixture.store(MODEL, POLICIES).unwrap();
    let row = json!({"id":STANDARD.encode(tenant),"alias":"acme"});
    store.seed(vec![("app.Tenant".into(), row)]).unwrap();
    let mut add = |entity: &str, request: Value| -> [u8; 16] {
        let call = Call {
            entity: entity.into(),
            method: "Add".into(),
            request,
        };
        let v = store.call(&Scope::Tenant(tenant.to_vec()), call).unwrap();
        let id = STANDARD.decode(v["id"].as_str().unwrap()).unwrap();
        id.try_into().unwrap()
    };
    let holder = add("app.Holder", json!({"tenant":key(tenant),"alias":"probe"}));
    let robots = ["a", "b", "c", "d", "e", "f"]
        .iter()
        .enumerate()
        .map(|(i, alias)| {
            add(
                "app.Robot",
                json!({"tenant":key(tenant),"alias":alias,"dateCreated":hour(i)}),
            )
        })
        .collect();
    Built {
        fixture,
        tenant,
        holder,
        robots,
    }
}

impl Built {
    fn store(&self) -> Store {
        self.fixture.store(MODEL, POLICIES).unwrap()
    }
    /// The app as the tenant's member calls it, with a Guard of `e` over the
    /// robot when there is one.
    fn serve(&self, e: Option<&Engine>) -> (Transport, ClientConfig) {
        // Every method, said: the trail is read by a caller granted it.
        let principals = json!({"member":{"tenant":hex::encode(self.tenant),"actor":hex::encode(self.holder),"methods":["/*.*/*"]}});
        let mut db = Database::from_store(self.store(), &principals.to_string()).unwrap();
        if let Some(e) = e {
            let options = Options {
                entities: vec!["app.Robot".into()],
                ..Default::default()
            };
            db = db.with_relations(transport::relations(e.arc(), options).unwrap());
        }
        let (transport, config) = paydirt_test::client(router(db, "range".into()));
        let member = http::HeaderValue::from_static("Bearer member");
        (
            transport,
            config.with_default_header("authorization", member),
        )
    }
}

/// The aliases of a List of `request`, and the cursor after them.
async fn page(
    c: &RobotServiceClient<Transport>,
    request: RobotListRequest,
) -> Result<(Vec<String>, String), ConnectError> {
    let v = c.list(request).await?.into_owned();
    Ok((v.items.into_iter().map(|v| v.alias).collect(), v.next))
}
fn asked(filters: Value) -> RobotListRequest {
    serde_json::from_value(json!({"filters":filters})).unwrap()
}

/// What the first message of a Watch of `filters` is, or what refused it.
async fn first(c: &RobotServiceClient<Transport>, filters: Value) -> Result<Value, ConnectError> {
    let request = serde_json::from_value(json!({"filters":filters})).unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut s = c.watch(request).await?;
        let v = s.message().await?.expect("the watch ended");
        Ok(serde_json::to_value(v.to_owned_message()).unwrap())
    })
    .await
    .expect("the watch said nothing at all")
}

/// `err` is of the request at `field` and nowhere else.
#[track_caller]
fn placed(err: ConnectError, field: &str) -> String {
    assert_eq!(err.code, ErrorCode::InvalidArgument, "{err:?}");
    let said = violations(&err);
    assert_eq!(said.len(), 1, "{err:?}");
    assert_eq!(said[0].0, field, "{err:?}");
    let message = err.message.unwrap();
    assert_eq!(message, format!("{field}: {}", said[0].1));
    message
}

/// TestARangeIsANarrowingTheRelationsDoNotWiden.
#[tokio::test]
async fn a_range_is_a_narrowing_the_relations_do_not_widen() {
    let b = build();
    let vs = b.robots.clone();
    let d = Engine::new();
    let only = vec![vs[0], vs[2], vs[4]];
    d.list_with(move |_| Ok(Readable::Ids(only.clone())));
    let (transport, config) = b.serve(Some(&d));
    let c = RobotServiceClient::new(transport, config);

    let mut request = asked(json!([{"dateCreatedFrom":hour(0),"dateCreatedUntil":hour(6)}]));
    request.size = 1;
    let mut got = Vec::new();
    loop {
        let (vs, next) = page(&c, request.clone()).await.unwrap();
        got.extend(vs);
        if next.is_empty() {
            break;
        }
        request.after = next;
    }
    assert_eq!(
        got,
        ["a", "c", "e"],
        "the Lister's rows, all in the interval"
    );
    assert!(!d.take_listings().is_empty());
    assert!(d.take().is_empty());

    let within = asked(json!([{"dateCreatedFrom":hour(1),"dateCreatedUntil":hour(4)}]));
    let (got, _) = page(&c, within).await.unwrap();
    assert_eq!(got, ["c"], "the interval among the Lister's rows");

    // One that names its row beside a range is that row's one Check.
    d.take_listings();
    d.take();
    d.refuse(&[vs[1]]);
    let named = asked(json!([
        {"ref":key(vs[1]),"dateCreatedFrom":hour(0)},
        {"ref":key(vs[3]),"dateCreatedFrom":hour(0)},
    ]));
    let (got, _) = page(&c, named).await.unwrap();
    assert_eq!(got, ["d"]);
    assert!(d.take_listings().is_empty(), "every filter named its row");
    let qs = d.take();
    assert_eq!(qs.len(), 1, "one Check a List");
    assert_eq!(qs[0].items.len(), 2);
}

/// TestAGuardedWatchTakesARefAndNothingBeside.
#[tokio::test]
async fn a_guarded_watch_takes_a_ref_and_nothing_beside() {
    let b = build();
    let (one, two) = (key(b.robots[0]), key(b.robots[1]));
    let d = Engine::new();
    let (transport, config) = b.serve(Some(&d));
    let c = RobotServiceClient::new(transport, config);
    for (more, name) in [
        (json!({"tenant":key(b.tenant)}), "tenant"),
        (json!({"runsUntil":"0"}), "runs_until"),
    ] {
        let mut bad = json!({"ref":two});
        bad.as_object_mut()
            .unwrap()
            .extend(more.as_object().unwrap().clone());
        let says = format!("also sets {name},");
        let err = first(&c, json!([bad])).await.unwrap_err();
        assert!(placed(err, "filters[0]").contains(&says));
        assert!(d.take().is_empty(), "a Check for a filter refused");

        // Filter by filter: the row of one before it is asked about and read
        // first, whichever way it is named, and no other is.
        for r in [
            one.clone(),
            json!({"slug":{"tenant":{"alias":"acme"},"alias":"a"}}),
        ] {
            let err = first(&c, json!([{"ref":r},bad])).await.unwrap_err();
            assert!(placed(err, "filters[1]").contains(&says));
            let asked = d.take();
            let asked: Vec<_> = asked.iter().flat_map(|q| &q.items).collect();
            assert!(!asked.is_empty());
            assert!(asked.iter().all(|v| v.object == b.robots[0]), "{asked:?}");
        }
        let gone = key(paydirt_test::id(7, 999));
        let err = first(&c, json!([{"ref":gone},bad])).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::NotFound, "{err:?}");
        d.refuse(&[b.robots[0]]);
        let err = first(&c, json!([{"ref":one},bad])).await.unwrap_err();
        assert_eq!(err.code, ErrorCode::PermissionDenied, "{err:?}");
        d.allow();
        d.take();
    }
    // A reference that could name no row is refused in the store's words too.
    let short = json!({"ref":{"id":STANDARD.encode([1, 2, 3])}});
    placed(
        first(&c, json!([short])).await.unwrap_err(),
        "filters[0].ref",
    );
    assert!(d.take().is_empty());
    let err = first(&c, json!([{"ref":one},short])).await.unwrap_err();
    placed(err, "filters[1].ref");
    d.take();

    let res = first(&c, json!([{"ref":one}])).await.unwrap();
    assert_eq!(res["items"].as_array().unwrap().len(), 1);
    assert!(!d.take().is_empty(), "the ref was checked");
}

/// TestARefusedListOrWatchSaysWhichField, and TestARangeOfNothingIsRefused's
/// bound that is no time: a value JSON has no form for never reaches the store.
#[tokio::test]
async fn a_refused_list_or_watch_says_which_field() {
    let b = build();
    let (transport, config) = b.serve(None);
    let c = RobotServiceClient::new(transport, config);
    let fine = json!({"tenant":key(b.tenant)});
    let short = json!({"id":STANDARD.encode([1, 2, 3])});

    let mut no_time = asked(json!([fine, {"dateAttestedFrom":hour(0)}]));
    no_time.filters[1]
        .date_attested_from
        .get_or_insert_default()
        .nanos = -1;
    let mut order = asked(json!([]));
    order.order = buffa::EnumValue::from(99);
    let after = serde_json::from_value(json!({"after":"not one"})).unwrap();
    let many = asked(json!(vec![fine.clone(); paydirt_store::MOST_FILTERS + 1]));
    let nothing = json!([{"dateCreatedFrom":hour(3),"dateCreatedUntil":hour(2)}]);
    for (request, field) in [
        (after, "after"),
        (order, "order"),
        (many, "filters"),
        (asked(json!([fine, {}])), "filters[1]"),
        (
            asked(json!([fine, {"tenant":short}])),
            "filters[1].tenant.id",
        ),
        (no_time, "filters[1].date_attested_from"),
        (asked(nothing), "filters[0].date_created_until"),
    ] {
        placed(page(&c, request).await.unwrap_err(), field);
    }
    for (filters, field) in [
        (json!([]), "filters"),
        (json!([fine]), "filters[0]"),
        (json!([{"ref":short}]), "filters[0].ref"),
    ] {
        placed(first(&c, filters).await.unwrap_err(), field);
    }
}

/// A field of `number` that holds `v`, as it is on the wire.
fn field(number: u32, v: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut varint = |mut n: usize| {
        while n >= 0x80 {
            out.push(n as u8 | 0x80);
            n >>= 7;
        }
        out.push(n as u8);
    };
    varint((number as usize) << 3 | 2);
    varint(v.len());
    out.extend_from_slice(v);
    out
}

/// TestARangeNotDeclaredIsNotAsked: a bound of `date_updated`, at the number it
/// would have had, is a field the server does not know, so its filter names
/// nothing.
#[tokio::test]
async fn a_range_not_declared_is_not_asked() {
    let b = build();
    let (transport, config) = b.serve(None);
    let c = RobotServiceClient::new(transport, config);
    let json = json!({"dateUpdatedFrom":hour(0)});
    assert_eq!(
        serde_json::from_value::<RobotFilter>(json).unwrap_or_default(),
        RobotFilter::default()
    );
    let bound = field(1000 + 2 * 13, &field(1, &[]));
    let request = RobotListRequest::decode_from_slice(&field(1, &bound)).unwrap();
    assert_eq!(request.filters.len(), 1);
    let message = placed(page(&c, request).await.unwrap_err(), "filters[0]");
    assert!(message.contains("a filter that names nothing"), "{message}");
}

/// TestTheTrailIsListedForAClientThatKnowsFiveFilters: a request as a client
/// that knows the five identifiers alone sends it, each at the number of the
/// trail's own field.
#[tokio::test]
async fn the_trail_is_listed_for_a_client_that_knows_five_filters() {
    let b = build();
    let (actor, object) = (paydirt_test::id(2, 900), paydirt_test::id(7, 900));
    let line = |i: u64, more: Value| {
        let mut row = json!({"id":STANDARD.encode(paydirt_test::id(3, 900 + i)),"tenantId":STANDARD.encode(b.tenant),
            "actorTenantId":STANDARD.encode(b.tenant),"actorId":STANDARD.encode(paydirt_test::id(2, 901)),
            "action":"/app.RobotService/Patch","domain":7,"objectId":STANDARD.encode(paydirt_test::id(7, 901)),
            "dateCreated":hour(i as usize)});
        row.as_object_mut()
            .unwrap()
            .extend(more.as_object().unwrap().clone());
        ("app.Audit".to_owned(), row)
    };
    b.store()
        .seed(vec![
            line(0, json!({"actorId":STANDARD.encode(actor)})),
            line(1, json!({"objectId":STANDARD.encode(object)})),
            line(2, json!({})),
        ])
        .unwrap();
    let (transport, config) = b.serve(None);
    let c = AuditServiceClient::new(transport, config);
    let by_object = field(11, &object);
    let by_actor = [field(8, &actor), field(2, &b.tenant)].concat();
    let wire = [field(1, &by_object), field(1, &by_actor)].concat();
    let request = AuditListRequest::decode_from_slice(&wire).unwrap();
    assert_eq!(
        serde_json::to_value(&request).unwrap(),
        json!({"filters":[
            {"objectId":STANDARD.encode(object)},
            {"actorId":STANDARD.encode(actor),"tenantId":STANDARD.encode(b.tenant)},
        ]})
    );
    let got = c.list(request).await.unwrap().into_owned();
    let ids: Vec<_> = got.items.into_iter().map(|v| v.id).collect();
    assert_eq!(ids, [paydirt_test::id(3, 901), paydirt_test::id(3, 900)]);
}
