#![cfg(feature = "client")]
//! payday's apptest namesakes and secret cases, over a connection to the served
//! stack: an RPC of the app's own in each shape a method has is served through
//! the wall and refused by the gate as any other, and no answer of any of them
//! carries a field declared secret, at any depth.
use base64::{Engine, engine::general_purpose::STANDARD};
use connectrpc::{
    ConnectError,
    client::{ClientConfig, HttpClient},
};
use fleet::{
    proto::app::{Robot, RobotRef},
    router,
    services::app::RobotServiceClient,
    transport::{Database, MODEL, POLICIES},
};
use paydirt_store::{Call, Scope};
use serde_json::json;

/// What each of the four answered: the identifiers of the robots, and every
/// secret any of them carried.
#[derive(Debug, PartialEq)]
struct Answered {
    ids: Vec<Vec<u8>>,
    secrets: usize,
    code: Option<String>,
}

fn answered(r: Result<Vec<Robot>, ConnectError>) -> Answered {
    match r {
        Ok(vs) => Answered {
            ids: vs.iter().map(|v| v.id.clone()).collect(),
            secrets: vs.iter().filter(|v| !v.secret.is_empty()).count(),
            code: None,
        },
        Err(e) => Answered {
            ids: vec![],
            secrets: 0,
            code: Some(format!("{:?}", e.code)),
        },
    }
}

type Client = RobotServiceClient<HttpClient>;

/// Seal, Reading, Job and Joint called with `named`: Job and Joint sent it
/// twice.
async fn namesakes(c: &Client, named: &RobotRef) -> Vec<(&'static str, Answered)> {
    let seal = async { Ok(vec![c.seal(named.clone()).await?.into_owned()]) };
    let reading = async {
        let mut s = c.reading(named.clone()).await?;
        let mut vs = vec![];
        while let Some(v) = s.message().await? {
            vs.push(v.to_owned_message());
        }
        Ok(vs)
    };
    let job = async {
        Ok(c.job([named.clone(), named.clone()])
            .await?
            .into_owned()
            .items)
    };
    let joint = async {
        let mut s = c.joint().await?;
        let mut vs = vec![];
        for _ in 0..2 {
            s.send(named.clone()).await?;
            match s.message().await? {
                Some(v) => vs.push(v.to_owned_message()),
                None => break,
            }
        }
        s.close_send();
        if s.message().await?.is_some() {
            return Err(ConnectError::internal("Joint answered once more"));
        }
        Ok(vs)
    };
    vec![
        ("Seal", answered(seal.await)),
        ("Reading", answered(reading.await)),
        ("Job", answered(job.await)),
        ("Joint", answered(joint.await)),
    ]
}

fn served(id: &[u8]) -> Vec<(&'static str, Answered)> {
    let once = |n| Answered {
        ids: vec![id.to_vec(); n],
        secrets: 0,
        code: None,
    };
    vec![
        ("Seal", once(1)),
        ("Reading", once(1)),
        ("Job", once(2)),
        ("Joint", once(2)),
    ]
}

fn refused(code: &str) -> Vec<(&'static str, Answered)> {
    let no = || Answered {
        ids: vec![],
        secrets: 0,
        code: Some(code.into()),
    };
    vec![
        ("Seal", no()),
        ("Reading", no()),
        ("Job", no()),
        ("Joint", no()),
    ]
}

#[tokio::test]
async fn an_rpc_of_the_apps_own_is_served_refused_and_answers_no_secret() {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let mut store = fixture.store(MODEL, POLICIES).unwrap();
    let tenant = paydirt_test::id(1, 300);
    let hex: String = tenant.iter().map(|b| format!("{b:02x}")).collect();
    let mut actor = tenant;
    actor[9] = 2;
    let actor: String = actor.iter().map(|b| format!("{b:02x}")).collect();
    store
        .seed(vec![(
            "app.Tenant".into(),
            json!({"id":STANDARD.encode(tenant),"alias":"acme"}),
        )])
        .unwrap();
    let robot = store
        .call(
            &Scope::Tenant(tenant.to_vec()),
            Call {
                entity: "app.Robot".into(),
                method: "Add".into(),
                request: json!({"tenant":{"id":STANDARD.encode(tenant)},"alias":"arm-01","secret":STANDARD.encode("hunter2")}),
            },
        )
        .unwrap();
    let id = STANDARD.decode(robot["id"].as_str().unwrap()).unwrap();
    let methods = |ms: &[&str]| {
        ms.iter()
            .map(|m| format!("/app.RobotService/{m}"))
            .collect::<Vec<_>>()
    };
    let principals = json!({
        "member": hex,
        "represented": {"tenant":hex,"actor":actor,"caller":actor,"caller_tenant":hex},
        "get-only": {"tenant":hex,"methods":methods(&["Get"])},
        "the-four": {"tenant":hex,"methods":methods(&["Seal","Reading","Job","Joint","Survey"])},
    });
    let db = Database::from_store(store, &principals.to_string()).unwrap();
    let server = connectrpc::Server::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", server.local_addr().unwrap());
    let task = tokio::spawn(server.serve(router(db, "contract".into())));
    let client = |token: &'static str| {
        let config = ClientConfig::new(endpoint.parse().unwrap()).with_default_header(
            "authorization",
            http::HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        );
        RobotServiceClient::new(HttpClient::plaintext_http2_only(), config)
    };
    let named: RobotRef = serde_json::from_value(json!({"id":robot["id"]})).unwrap();

    // Served through the wall, each as many times as it was named, and none
    // carries the secret its handler held.
    assert_eq!(namesakes(&client("member"), &named).await, served(&id));

    // The gate's rule for each is the one it declared: `direct`, so a call
    // made on somebody's behalf is refused.
    assert_eq!(
        namesakes(&client("represented"), &named).await,
        refused("PermissionDenied")
    );

    // And what a credential allows is asked of each by its own name.
    assert_eq!(
        namesakes(&client("get-only"), &named).await,
        refused("PermissionDenied")
    );
    assert_eq!(namesakes(&client("the-four"), &named).await, served(&id));

    // Survey holds the robot two messages deep, in a list, a map's values, a
    // oneof's case and a message inside itself: every copy is there, and none
    // carries the secret.
    let survey = client("member")
        .survey(named.clone())
        .await
        .unwrap()
        .into_owned();
    use fleet::proto::app::__buffa::oneof::robot_survey::Found;
    let cell = survey.cell.as_option().unwrap();
    let Some(Found::First(first)) = &survey.found else {
        panic!("the oneof's case is not there");
    };
    let copies = [
        &cell.robots[0],
        cell.within[0].robot.as_option().unwrap(),
        survey.cells[0].robot.as_option().unwrap(),
        survey.by_alias["arm-01"].robot.as_option().unwrap(),
        first.robot.as_option().unwrap(),
    ];
    for (i, v) in copies.into_iter().enumerate() {
        assert_eq!(v.alias, "arm-01", "copy {i} is not there");
        assert!(v.secret.is_empty(), "copy {i} carried the secret");
    }

    // payday's foreign_test.go:27: an RPC of protobuf's own messages, Empty in
    // and Timestamp out, is served through every layer, answering a time the
    // call was served at.
    let before = std::time::SystemTime::now();
    let stamp = client("member")
        .stamp(buffa_types::google::protobuf::Empty::default())
        .await
        .unwrap()
        .into_owned();
    let after = std::time::SystemTime::now();
    assert!((0..1_000_000_000).contains(&stamp.nanos));
    let at = std::time::UNIX_EPOCH
        + std::time::Duration::new(stamp.seconds as u64, stamp.nanos as u32);
    assert!(before <= at && at <= after, "{at:?} not within the call");

    task.abort();
    let _ = task.await;
}

/// What a call answered, whole: the robots it named, or its code and words.
fn whole<T>(r: Result<T, ConnectError>, ids: impl Fn(T) -> Vec<Vec<u8>>) -> String {
    match r {
        Ok(v) => format!("ok {:?}", ids(v)),
        Err(e) => format!("{:?}: {}", e.code, e.message.unwrap_or_default()),
    }
}

/// payday's named_test.go:236. A Watch, which opens on the rows its filters
/// name, and the app's own RPCs that read a robot by the reference they take,
/// answer a name through a tenant the caller cannot see as a name nobody has
/// in the caller's own tenant: the same answer, word for word.
#[tokio::test]
async fn a_watch_or_an_rpc_by_a_name_through_another_tenant_is_a_name_of_no_row() {
    let fixture = paydirt_test::Fixture::new().unwrap();
    let mut store = fixture.store(MODEL, POLICIES).unwrap();
    let mine = paydirt_test::id(1, 310);
    let theirs = paydirt_test::id(1, 311);
    let b64 = |t: [u8; 16]| STANDARD.encode(t);
    let hex: String = mine.iter().map(|b| format!("{b:02x}")).collect();
    store
        .seed(vec![
            ("app.Tenant".into(), json!({"id":b64(mine),"alias":"acme"})),
            (
                "app.Tenant".into(),
                json!({"id":b64(theirs),"alias":"another"}),
            ),
        ])
        .unwrap();
    store
        .call(
            &Scope::Tenant(theirs.to_vec()),
            Call {
                entity: "app.Robot".into(),
                method: "Add".into(),
                request: json!({"tenant":{"id":b64(theirs)},"alias":"x"}),
            },
        )
        .unwrap();
    let db = Database::from_store(store, &json!({"member": hex}).to_string()).unwrap();
    let server = connectrpc::Server::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", server.local_addr().unwrap());
    let task = tokio::spawn(server.serve(router(db, "contract".into())));
    let config = ClientConfig::new(endpoint.parse().unwrap()).with_default_header(
        "authorization",
        http::HeaderValue::from_static("Bearer member"),
    );
    let c = RobotServiceClient::new(HttpClient::plaintext_http2_only(), config);

    let slug = |tenant: serde_json::Value, alias: &str| -> RobotRef {
        serde_json::from_value(json!({"slug":{"tenant":tenant,"alias":alias}})).unwrap()
    };
    let nobody_here = slug(json!({"id":b64(mine)}), "nobody");
    let names = [
        (
            "a name another tenant has",
            slug(json!({"id":b64(theirs)}), "x"),
        ),
        (
            "a name another tenant does not have",
            slug(json!({"id":b64(theirs)}), "nobody"),
        ),
        (
            "a name through a tenant there is none of",
            slug(json!({"id":b64(paydirt_test::id(1, 312))}), "x"),
        ),
        (
            "a name another tenant has, by its alias",
            slug(json!({"alias":"another"}), "x"),
        ),
        (
            "a name through a tenant alias nobody has",
            slug(json!({"alias":"nowhere"}), "x"),
        ),
        (
            "the caller's tenant by its alias",
            slug(json!({"alias":"acme"}), "nobody"),
        ),
    ];
    let answers = async |named: &RobotRef| -> Vec<(&'static str, String)> {
        let robot = |v: Robot| vec![v.id];
        let seal = c.seal(named.clone()).await.map(|v| v.into_owned());
        let survey = c.survey(named.clone()).await.map(|v| v.into_owned());
        let reading = async {
            let mut s = c.reading(named.clone()).await?;
            let mut vs = vec![];
            while let Some(v) = s.message().await? {
                vs.push(v.to_owned_message().id);
            }
            Ok(vs)
        }
        .await;
        let request: fleet::proto::app::RobotWatchRequest =
            serde_json::from_value(json!({"filters":[{"ref":named}]})).unwrap();
        let watch = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            let mut s = c.watch(request).await?;
            match s.message().await? {
                Some(v) => Ok(v
                    .to_owned_message()
                    .items
                    .into_iter()
                    .filter_map(|i| i.id)
                    .collect()),
                None => Ok(vec![]),
            }
        })
        .await
        .expect("the watch said nothing at all");
        vec![
            ("Seal", whole(seal, robot)),
            (
                "Survey",
                whole(survey, |v| {
                    v.found.is_some().then(Vec::new).unwrap_or_default()
                }),
            ),
            ("Reading", whole(reading, |v| v)),
            ("Watch", whole(watch, |v| v)),
        ]
    };
    let want = answers(&nobody_here).await;
    for (_, answer) in &want {
        assert!(
            !answer.starts_with("ok"),
            "a name nobody has was answered: {want:?}"
        );
    }
    for (name, named) in &names {
        assert_eq!(
            answers(named).await,
            want,
            "{name}, answered otherwise than a name nobody has here"
        );
    }

    task.abort();
    let _ = task.await;
}
