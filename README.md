# Paydirt

Paydirt is a Rust port of the Payday application framework. Declare an entity in protobuf, generate its service and Diesel storage, and implement your domain RPCs as Rust service layers. The same generated app can serve Connect over HTTP with PostgreSQL or SQLite, or run inside a web page with a separate SQLite Worker. The compatibility baseline is [Go Payday v0.2.0](https://github.com/lesomnus/payday/tree/v0.2.0).

## Create an app

Install Rust, Go and Buf 1.72. On Linux x86_64, run these commands from this repository to install the CLI and pinned protobuf generators.

```sh
cargo install --locked --path cli
scripts/install-codegen-linux.sh "$HOME/.local/bin"
export PATH="$HOME/.local/bin:$PATH"
paydirt new inventory
cd inventory
paydirt entity add --tenanted --watch Gauge .
paydirt gen
paydirt doctor
PAYDIRT_PRINCIPALS='{}' cargo run
```

In another terminal in the app directory, `node client.mjs` reads the deployment's public Setting over Connect. The native server uses `paydirt.sqlite3` by default. Set `DATABASE_URL` to a PostgreSQL URL to use PostgreSQL. `cargo run -- gauge --help` shows the generated operator commands. Remote calls use `PAYDIRT_URL` and `PAYDIRT_TOKEN`. The local provisioning command `cargo run -- app.Tenant Add '{"alias":"acme"}'` uses the binary's database connection. Configure the native token map with `PAYDIRT_PRINCIPALS`; `{}` lets nobody in and serves what is public. A server told neither this nor an `authentication` that reads a credential does not start. The app README describes the token and ID format.

| App developer writes | Paydirt generates |
| --- | --- |
| Entity fields, keys, relationships and Payday options in `proto/` | Standard `*_svc.g.proto` contracts, protobuf messages and typed Connect services |
| Custom RPC declarations in `proto/ext/` | A merged service that includes both standard and custom methods |
| Business logic in `src/core.rs` or an app module and its registration in `src/lib.rs` | Delegating service layers, default Diesel sinks, relational models, migration metadata and operator commands |

`paydirt gen` replaces the framework-owned `generated/` tree. `paydirt gen --check` detects stale output. Requests pass through Gate, Audit, app Core and Sink. Core can use the typed next service to make scoped reads and writes in the original call's transaction. The Fleet acceptance fixture implements Robot.Move this way. [Robot Core](tests/fleet/robot.rs) · [generation and upgrade checks](scripts/test-generated-cell.sh)

## What is tested

- **Reference tests.** The [Go case ledger](docs/reference-tests.md) records the environment, Rust evidence and outstanding work for each of the 720 reference app cases.
- **Schema and storage.** CI compares all 48 application and shared file descriptors with the Go reference. A new project receives Cell CRUD from its schema alone. Database tests cover guards and collection updates, alias uniqueness, keyset pages, watch cancellation, version checks and migration of an existing database.
- **Application layers.** The same TypeScript clients run against the Go reference and the generated Rust service. The tests exercise Robot.Move, roles, tenant and group scope, account selection and revocation. A deliberate conflict on the second write in a custom Core verifies rollback of both rows, the audit trail and the outbox.
- **Optional services.** Fleet enables event and fact history, notification inboxes and read markers, usage meters and entitlement grants. The linked matrix records the upstream cases and Rust tests for each. [Compatibility matrix](https://github.com/lesomnus/paydirt/issues/16)
- **SDK.** CI runs Payday's page-side suites from the pinned checkout, as they are, against the native Rust server and against the Rust sandbox in Chromium. The cases that do not pass yet are [listed](docs/page-suites.tsv), and the job fails when another fails or one of those passes. The browser contract test runs the generated Rust Workers in both of its modes: `tab` reloads into a fresh database and writes nothing to OPFS; in `shared`, two pages use one server Worker and each calls as its own caller, the database outlives every page and is not seeded again, a follower takes over from a closed leader, `reset()` gives both pages first-state data, and a database another Worker holds is waited for and then refused with what held it. Its files go up and down through `box.assets` in both modes: a follower's through the leader, held to the limit, refused to an unknown caller, cut `Unavailable` by a disconnection or a leader that goes, kept beside the database across every page closing, read by a follower that takes over, and removed by a reset. Payday's page-side file suite (`files.test.ts`) runs from the pinned checkout through `scripts/test-asset-client.sh`, with the published `AssetClient`, against both servers on SQLite and on PostgreSQL. With the Rust server keeping its files in a bucket (versitygw, `scripts/versitygw.sh`), the same suite and `tests/fleet/files-s3.test.ts` send the bytes straight to the bucket by the `PUT` the store signed and download them by `307` and by `Accept: application/json`, and `web/s3-browser.mjs` does it from a page on another origin in Chromium. `tests/asset_s3.rs` holds the file handler to that bucket. [Page suites](docs/page-suites.md) · [SDK runner](scripts/test-sdk.sh) · [File suite runner](scripts/test-asset-client.sh) · [Browser contract test](web/generated-browser.mjs)

The root `robot/` crate is the original compatibility fixture for Go's `internal/apptest`. It has its own handwritten handlers and smaller API. The CLI scaffold and generated Fleet tests above demonstrate the application development workflow.

## Browser sandbox

The page side is Payday's. A page starts the sandbox with `start()` from `@lesomnus/payday/sandbox` (0.2.0 or later), which loads the app's module, keeps it in the Cache API, starts the server Worker and answers with a Connect `Transport`. Paydirt supplies the server half and keeps Payday's contract for it (Payday's `docs/conformance.md`, sections 2 to 4), so a page's code is the same whichever implementation built the server.

```text
Payday TypeScript Connect client
  → @lesomnus/payday/sandbox (createDrpcTransport) → MessagePort, one per tab
  → Rust app Worker (drpc-rs + Connect)
  → MessagePort → Rust storage Worker (Diesel + SQLite) → memory, or OPFS
```

Inside an app, run `paydirt sandbox init`, then `npm ci`, `npm run build:wasm` and `npm run dev` in `sandbox/`. Building requires the `wasm32-unknown-unknown` Rust target, Clang, an LLVM archiver and `wasm-bindgen-cli` 0.2.130. `sandbox/sandbox-server.js` is all a page knows of the server, as the `sandbox-server.ts` of a Payday app is: its `name`, which is the app's, and the URLs of its `worker` and main module (`url`), which stay the same from build to build. `sandbox/sandbox.js` is the app's own file and calls Payday's `start({ server })` with it. A `.d.ts` beside each of the two types them for a page in TypeScript, with the page package's own types. A web client passes `box.transport` to its generated Connect client and calls `box.close()` on shutdown.

**Who is calling.** A page calls as `authorization: Plain @<tenant>/<holder>`, by alias, or `Plain <identifier>` of a holder, and is believed: there is nobody else in the page to lie to. No header, or one that names nobody, is `Unauthenticated`. The code that believes it is compiled for the browser only, and a native server has none of it. A holder so named is granted every method, which is what the reads of the trail ask for; a role policy still narrows it by its name, `@<tenant>/<holder>`.

**What is there at first** is the server's own to say, in `sandbox/database/src/first.rs`, and a page passes nothing for it. A new app's has the tenant `acme` and its holder `admin`, as Payday's template does. The rows are written once, into a database with no tables.

**Doors.** A `serve` message may name a `door`. A connection with none is served what the native server serves: `Patch` and `Apply` answer `Unimplemented` unless app.json has `allow_general_writes`, after the caller and the policy were asked. `dev` is the same server and data with those two open. Any other name is refused: nothing is served on the port, and it gets the goodbye. On a page the first is `box.transport`, which the app's screens call through, and `dev` is `box.dev`, for a developer panel and a test's setup: `withHeaders(box.dev, { authorization: "Plain @acme/admin" })`, with `withHeaders` from `@lesomnus/payday/sandbox`. A real server has no such door. `sandbox/build.sh` builds `service_name` and `allow_general_writes` of app.json into the module, and `resources.json` and `trail.json` decide what is streamed and read as they do natively.

**The Worker** speaks the page protocol of `@lesomnus/grpc-dgram`'s wasm worker: one `start` carrying the compiled module (or its URL) and the environment, then a `serve` with a `MessagePort` for every connection, before or after it is up. It starts the storage Worker itself and answers one `ready` once both are up, or one `error`, within `readyTimeoutMs` (10 seconds unless said); loading `storage_bg.wasm` counts against it. Every port reaches the same router, watch broker and database. A panic or a trap in either module after `ready` ends every connection and is told to the page as `exited`. A page finds out that the server was rebuilt from the main module's validator, so `build.sh` writes a digest of the other files into that module.

**Two on one page.** Two sandboxes with different names run beside each other, each with its own rows. The files of the second go under a path of their own: `PAYDIRT_SANDBOX_OUT=<the page's public directory>/second bash sandbox/build.sh` writes them there, and `at("/second/")` of its `sandbox-server.js` names them. What the two still share is not divided: `VITE_PAYDAY_SANDBOX` sets the mode of both, a new generation of either starts the whole page again at its root (`sandbox.js`), and generated clients of two apps with the same proto package need directories of their own.

In `tab` mode, Payday's default, the database is in memory and a reload is a fresh one. A sandbox started without `PAYDAY_SANDBOX_DIR` no longer remembers rows across reloads. In `shared` mode (`VITE_PAYDAY_SANDBOX=shared` for `npm run dev`), one tab runs the server for every tab of the origin, and Payday hands it `PAYDAY_SANDBOX_DIR`. The storage Worker then keeps the database in an OPFS sync-access-handle pool in that directory. It puts the first rows only into a database with no tables. A pool's handles are held for its Worker's life, so a server that starts while the Worker of a closed tab still holds them asks again for up to five seconds, then fails with a message that says so. Neither Worker needs cross-origin isolation.

A page reaches the server's files with `box.assets`: `new AssetClient({...box.assets, headers})` uploads and downloads as it does against a server, and `src()` answers a `blob:` URL. Each request is one stream of `/payday.AssetBridge/Fetch` on the page's connection (`paydirt::asset::bridge`, payday's `asset/bridge.go`), which the server Worker hands to the file handler the native server serves over HTTP: the same routes, gate, limit and answers. The stream itself is passed by the app's interceptors; the request it carries is admitted as `/payday.AssetService/Upload` or `/Download`, with the headers the page's client sent and nothing of the stream's. A response cut short ends the stream `Unavailable`, and so does a disconnection, a reset or a change of the tab that runs the server. Without `PAYDAY_SANDBOX_DIR` the files are in the server Worker's memory. With it they are flob's OPFS store in `files/` under that directory (`paydirt::asset::sandbox`), beside the database, so a reset removes them with it. The store is one opener's at a time: a server that starts while the Worker of a closed tab still holds it asks again for up to two seconds, then fails with `PAYDAY_SANDBOX_DIR=…: the files at …: sandbox files: still held by another server after …`. A server that fails to start lets go of the store at once.

A test may start the server otherwise with `env`, by the names in `paydirt::environment`. They are Paydirt's own, except the last, and no part of what a page may count on:

| Variable | Meaning |
| --- | --- |
| `PAYDIRT_PRINCIPALS` | Bearer tokens to principals, as for the native server. Each caller's tenant row is created if missing. A principal or an account may carry `scope`, the app's own word about the token: it reaches the app's handlers and scope rules on the frame (`Frame::token_scope`), as a scope `Introspect` answers does, and nothing generated reads it. |
| `PAYDIRT_ACCOUNT_HEADER` | The account membership header, as for the native server. |
| `PAYDIRT_SERVICE_NAME` | The public service Setting, over app.json's `service_name`. |
| `PAYDIRT_ALLOW_GENERAL_WRITES` | `true` or `false`, over app.json's `allow_general_writes`. |
| `PAYDIRT_POLICY` | A role policy document (JSON), as in the file `PAYDIRT_POLICY_FILE` names. |
| `PAYDIRT_SEEDS` | Rows for an empty database in place of the app's first rows: a JSON array of `{"entity": ..., "row": ...}`. |
| `PAYDAY_SANDBOX_DIR` | Payday's. Absent or empty keeps the database and the files in memory. |

The robot fixture's browser test starts its Workers through the same package. It imports Payday's upstream generated TypeScript service at v0.2.0, and `@lesomnus/payday` and `@lesomnus/grpc-dgram` from npm. Both test clients send binary protobuf.

## Run the original Robot fixture

Install Rust with `wasm32-unknown-unknown`, Clang and LLVM's archiver, the PostgreSQL client development library, Node 24+, and `wasm-bindgen-cli` 0.2.130. Set `DATABASE_URL` to a disposable PostgreSQL database. The test creates its tables and uses fresh tenant identities on each run.

```sh
rustup target add wasm32-unknown-unknown
cargo install --locked wasm-bindgen-cli --version 0.2.130
cargo test --workspace --locked
cargo build --locked -p paydirt-robot --features native-server --bin robot-server
scripts/wasm.sh
scripts/upstream.sh
cd web
npm ci
npx playwright install chromium
npm test
```

The fixture runs the same suite against native HTTP and the browser MessagePort. It covers cross-tenant access, duplicate-key rollback, a subscription that follows a renamed robot through erasure, cancellation, and cursor pagination. For SQLite it runs the sandbox in `shared` mode, reloads the page and reads the same row by ID from the kept database. A `tab` sandbox started after the reload does not find it. The native executable accepts `PAYDIRT_LISTEN`, `DATABASE_URL` and `PAYDIRT_PRINCIPALS` (a JSON map of bearer tokens to hex tenant IDs).

To regenerate this repository's fixture, run `paydirt gen` at the root. The TypeScript fixture and upstream contract inputs can also be extracted from a local Payday checkout with `PAYDAY_CHECKOUT=/path/to/payday scripts/upstream.sh`.

## Updating a stored schema

The generated app checks its stored ORM model and physical database layout at startup. Field numbers identify existing columns across protobuf field renames. New tables, nullable columns, supported default-valued columns and index changes run in a single transaction. A unique index that conflicts with existing data rolls back its migration. Removing a stored column, changing its key/type or adding a required field that needs a backfill reports a version or schema error. The upgrade suite exercises both dialects with rows written against the previous generated model.

`APP migrate` does the same and exits, for a deployment that migrates in a step of its
own. It needs `DATABASE_URL` and nothing else; of `app.json`, if there is one, it reads
where the files are kept, and makes their tables if that is the database. Nothing has to
run it: a server migrates as it opens its store, and never refuses one for not being
migrated. Several may start together: they migrate one after another.

A PostgreSQL that does not answer yet is waited for, by `migrate`, by the server and by
every command that opens the store: a new pod's first connections are refused until its
network policy is in place, and a database may still be starting. The first contact is
tried again after 200 ms, then twice as long each time up to 2 s, and for the last time
10 s after the first. Each attempt is a line in the log (`db: cannot be reached; trying
again`) with what it was told; after the last, the process stops with it. Only silence is
waited on: a connection refused, reset, closed without a word or timed out, a name server
that could not be asked, a server that says it is starting or stopping. A wrong password,
a database that does not exist, a certificate or an unknown name stops the process at
once. The wait is not configurable, and is for the first contact only: a database lost
later is said by the call that finds out. The `postgres` and `nats` watch brokers and the
`opensearch` search engine are waited for in the same way as the server starts.

An index the schema does not declare stays as it is and stops nothing: one a DBA adds is
theirs. A unique constraint, a column or a table that is not the schema's still does.

The store keeps one row that says which app migrated it, the build, the time and the
number of the format (`paydirt_store`'s own, now 1). The build and the time are of the
last open that changed something. A server, `migrate` and every command that opens the
store refuse one another app wrote or a newer Paydirt did, before they change or serve
anything. A store from before the row is marked the next time it is opened.

### Computed read resources

A message with `(payday.resource)` generates a read-only Connect service. Implement its
service trait and return the provider from the matching method on `storage::Layers`.
For example, `app.ComputedReading` generates `fn app_computed_reading(&self) -> impl
services::app::ComputedReadingService`. The default provider returns `Unimplemented`.

The provider owns its data source, checks access on every read and subsequent Watch
snapshot, and chooses its pagination and revision semantics. List can return metadata
even for an empty page. Watch replaces the complete collection on each message. The
same provider is mounted by the native and sandbox routers. [Runnable example](tests/fleet/readings.rs)

### Compose servers independently of storage

An entity declaration defines identifiers, tenancy and service contracts. It does
not select a database implementation. `paydirt gen` generates `server.rs` with
`Server`, `Layer`, `Overlay`, an `Unimplemented` base, and registration functions.
The last layer added handles a request first; service methods not overridden by
a layer continue to the next service.

```rust
// Include the generated contracts, services, and application composition.
pub mod server { include!("../generated/server.rs"); }
use server::Server;

let stack = server::Unimplemented
    .layer(memory)  // Implements entity methods over application state.
    .layer(policy);
let router = server::mount(connectrpc::Router::new(), &stack);
```

Implement `server::Layer<N>` for each application layer. Its service accessor
can return `<Entity>ServiceOverlay { next: next.app_entity(), layer: ... }` to
use the generated per-method forwarding defaults. An omitted method eventually
answers Unimplemented. `mount_if` selects services at registration; request
authorization still belongs to the chosen layers.

Keep the ordinary `(orm.message)` and `(payday.entity)` declarations, including
ID domains, tenant edges and field-number conventions, for entities backed by
memory or an external service. The generated SQL/storage artifacts can remain
unused. This path compiles without a `Database` type, SQL driver or ORM runtime.
A custom backend must enforce tenant scope **before** filtering and pagination;
omitting the SQL Sink also omits its SQL wall. It must implement the declared
reference, selection and pagination semantics itself.

For a database application, `storage::server` exposes the same composition API,
and `storage::Sink`, `storage::Audit`, `storage::Gate::new(db, public_methods)`
and `storage::intercept::Layer` are explicit choices. The existing
`storage::mount(router, database, &layers)` remains a convenience preset built
from that API, retaining its service visibility and request order. Applications
can instead assemble their own stack and select the layers they need. Whatever
its hooks, an `intercept::Layer` clears every field the schema declares
secret from each answer that leaves it, at any depth of the answer: no answer
of a generated verb or of an RPC of the app's own carries one. A select names
only the entity's fields and goes eight levels deep at most, the entity's own
fields and seven edges below them; a deeper one is `InvalidArgument`.

A method the public set names (`Layers::public_methods`) is served to a caller
with no credential as nobody: `authorize` gives the call a frame marked as
nobody's (`Frame::nobody`), in no tenant and naming no one, and the store serves
it in the least scope there is (`Scope::Nobody`): the rows of a type in no
tenant are read; a type behind the wall, and every write, are refused
`Unauthenticated`. Which methods are public is the transport's to decide; a
public RPC of the app's own that reads another type inside its call reads it as
nobody. Nobody is counted against no rate-limit bucket and asked of no relation
-- an entity the relations decide answers nobody `Unauthenticated` -- and the
access record files nobody's reads under no actor. `ResourceService/Watch` and
`Search` serve nobody where the set names them, each type only as far as the
set names its `Get` or `List`. An app's own handler sees `Some(frame)` on such
a call: where it means "somebody is signed in", it asks `Database::caller(&ctx)`,
which is `None` for nobody, or `Frame::is_nobody`. An existing app copies
`caller` and the nobody branch of `authorize_cost` from the current
`src/transport.rs` template, and its uses of `Database::caller` there and in
`src/resource.rs`, and the `watch` and search `narrowing` of the current
`src/resource.rs`; without them a public method is answered as before, and a
public entity read is refused for having no transaction.

Computed read projections participate in the same server composition; they are
not required merely because an entity has no SQL backend. The short-lived
`entities: false` schema switch has been removed: remove it from the schema and
select the implementation in the server stack instead.

The [composition consumer](tests/composition/lib.rs), run by
[`scripts/test-composition.sh`](scripts/test-composition.sh), declares a tenanted
entity and a computed projection, then tests layer order, authorization,
forwarding and default Unimplemented responses without linking any database.

### Probes, a stop, reflection and the page

What follows is of the `serving` entry of `app.json`, on both listeners.

`GET /healthz` answers `ok` while the process answers. `GET /readyz` answers `ok` when
the database does, and 503 with `not ready` when it does not within 800 ms or with
`stopping` in a drain; why is in the log and not in the answer, which anybody can read.
The question has a connection to the database of its own. Behind a `tls.client_ca`, a
prober needs a certificate as every caller does.

On `SIGTERM` the server closes its listeners, answers what it is answering, and after 5
seconds cuts what is left, an open Watch among it. Then it writes the access record that
is waiting, for 2 seconds at most; what the database does not take by then is lost, which
the log says and the exit status does not. With `drain_ms` it first goes on as it was for that
long with `/readyz` at 503, for a balancer that has to notice; whatever sends the signal
has to wait `drain_ms` and 7 seconds before it kills.

`allow_reflection: true` serves gRPC's reflection (`v1` and `v1alpha`), for `grpcurl` and
its like. It tells the whole schema to anybody, with no credential, and is off unless
said. It lists the services of the schema and not itself.

`page: {"dir": "dist"}` serves a built single-page app beside the calls: a file by its
path, 404 for one missing under `assets` (or the directory `assets` names, where files are
cached for good, so their names must change with their content), and `index.html` for
every other path. The probes, the app's own routes, the files' and the calls come first.
`headers` adds headers to each answer; no Content-Security-Policy is set unless it is
there. A file is read whole for each request, a range is one part, and nothing is
compressed: put a proxy in front for more. Everything in the directory is public.

Beside a page, a request at a service's path is a call only when it says that it is one,
as payday reads it: by a content type of gRPC's or of Connect's streams, by
`Connect-Protocol-Version`, or by the `connect=` query of a Connect GET. Every Connect and
gRPC client says so; a JSON POST by hand needs `Connect-Protocol-Version: 1`, and without
it is answered 405 as the page is. Where no page is served nothing else is at those paths,
and such a POST is still served as a call, which payday answers 404.

A call that panics is answered `internal error`, said on the log as `panic (/pkg.Service/Method): …`,
and leaves its connection and the server serving; so does one that panics in the store's
thread, whose transaction is thrown away. A method the deployment made public serves
a call whose credential names nobody here -- a session this server does not know, whose
cookie is cleared, an expired or unknown token -- as nobody's, and says why on the log; one
that could not be asked about is `Unavailable`. Whom such a call says it represents
(`payday-presence`) is not looked at, and of several `authorization` headers on it the
first `Bearer` one is the credential. An app
made before this takes `store.serve(packet)`, and `one_credential` and the uses of `refused` in
`authorize_cost`, from the current `src/transport.rs` for the last three.

What a server or a page meets here that it would not with payday is listed in
[the differences from the reference](docs/reference-tests.md#deliberate-differences-from-the-reference).

An app made before this keeps its `src/main.rs` and has `page` and the
stop once `paydirt upgrade` has run. For the probes and the drain take `ping`, `ready` and `ready.stop(told, drain)`
from the current `src/main.rs`; for reflection, `config.serving.descriptors`; for the
command, `migrate` and `migrate_files`; for the refusal to serve with no authenticator,
the reading of `PAYDIRT_PRINCIPALS`.

### Watch brokers and the outbox

Generated native apps select their Watch broker in `app.json`. Add a `watch` entry
when upgrading an older project. A new project explicitly selects `memory`.
The browser sandbox also uses the in-process broker in its server Worker. Only a
successful transaction in the SQLite Worker returns change metadata to that broker.

| Setting | Deployment |
| --- | --- |
| `{"broker":"memory"}` | Subscribers and writers share one server process. |
| `{"broker":"postgres"}` | Replicas share a PostgreSQL database. A subscriber listens on `payday_watch`. Set `dsn` to select a different broker database. |
| `{"broker":"nats","dsn":"nats://localhost:4222","namespace":"fleet"}` | Core NATS routes by deployment, service, key and notification audience. All replicas of a deployment use the same namespace. Broker credentials need publish and subscribe within that namespace, including its two-token sync subjects used to confirm a subscription before sending the initial snapshot. With `tls://`, or a server that requires TLS, its certificate is verified with the system's roots. |
| `{"broker":"none"}` | Live subscriptions are refused `Unimplemented`. |

The `postgres` broker and `"worker_lease":"postgres"` connect beside the store and read
TLS from the same URL as libpq does for it: `sslmode` (`disable`, `allow`, `prefer`,
`require`, `verify-ca`, `verify-full`), `sslrootcert` (a PEM file, or `system`),
`sslcert` and `sslkey`, their `PGSSL*` variables and libpq's default files in
`~/.postgresql`. `verify-ca` and `verify-full` need roots: with no `sslrootcert` and no
`~/.postgresql/root.crt` they are refused, as libpq refuses them. What the store would
honour and these do not is refused as the server starts, never ignored: revocation lists
(`sslcrl`, `sslcrldir`), an encrypted key (`sslpassword`), `sslcertmode`, `sslsni=0`,
`sslnegotiation=direct`, a minimum of TLS 1.3 or a maximum below it, `requirepeer`,
`gssencmode=require` and `service`. They are stricter than libpq in three ways: a
certificate file that is named must be there, a server's certificate must not itself be a
CA's, and `verify-full` looks for the host name in its subjectAltName, not its common name.

So the self-signed certificate PostgreSQL's manual makes first (`openssl req -new -x509 …
-subj "/CN=db.example.com"`) does not work with `verify-ca` or `verify-full` here, though
the store connects with it. Make a CA, sign the server's certificate with it, and name
`ca.crt` in `sslrootcert`:

```sh
openssl req -x509 -newkey rsa:2048 -nodes -days 3650 -subj "/CN=Our database CA" \
  -keyout ca.key -out ca.crt
openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=db.example.com" \
  -CA ca.crt -CAkey ca.key -addext basicConstraints=critical,CA:FALSE \
  -addext subjectAltName=DNS:db.example.com -keyout server.key -out server.crt
```

The broker connects once as the server starts, on its own `dsn` or the store's URL, and
a server whose certificate is refused does not start, nor does one whose broker is still
not reached after the ten seconds the store is given too ([Updating a stored
schema](#updating-a-stored-schema)).
A lease waits instead: one that cannot be asked for is a line in the log as it begins and
every minute after.

Subscriptions are installed before the initial snapshot or notification Ready.
The server reads current authorized state after a signal. A subscriber may have
4096 changes waiting (`paydirt::watch::BACKLOG`, payday's `watch.Backlog`), holding
32 MiB at most, on every broker. At the next one it is cut off and told to ask again,
as is one whose broker lost its place. Changes are counted, not publications, and a
subscriber with nothing waiting takes a publication of any size. A broker of your own
counts the same way with `paydirt::watch::backlog`.

Set `outbox` to record mutations durably. It needs a broker: with `none` the server does
not start. Queued rows are published every second, or every `drain_every_ms`, oldest
first, in batches of 256 (`paydirt_store::outbox::DRAIN_SIZE`, payday's `DrainSize`),
and at most 2000 changes a second (`DRAIN_RATE`), so that a long queue does not cut the
subscribers it is published to. Each pass
takes a batch after another for as long as the last one was full. A batch is
published whole and then deleted at once, in a separate SQL transaction; a pass
that fails part way deletes nothing of its batch. A restart between publication
and deletion can repeat an event. A queue whose oldest row has waited five minutes past
that interval is a warning in the log of every process, `outbox: queued changes are not
being published`. Rust applications can call `Store::drain`
(a pass) or `Store::drain_once` (one batch) with a custom `paydirt::watch::Broker` and an
`outbox::Pace` kept from one to the next. Existing outbox rows without route
metadata are delivered to matching service and key subscriptions.

### Files

A field that is a `payday.Asset` holds a file by digest (payday's
`docs/guide/files.md`). The generated gate claims each file a request sets,
after the call is admitted, for the tenant of the row: the row's first hop for an
Add, the row itself for a Patch or an Apply, read through the caller's wall. The
write goes on with the claimed file: the digest found in the tenant's namespace
(or in the tenant's own upload straight to a bucket, and nowhere else), the store's size, and a `ref.url` the server
writes. A write behind the gate is stored as written. A tenant's Add that sets a
file is refused; attach the file with a Patch. protoc-gen-pd refuses a file the
gate could not claim for one tenant.

A field may also hold files: a message with a `payday.Asset` in it at any depth,
payday's `EditableImage` among them, or a list or a map of them. Each file in it is
claimed in place, a refusal is at its path (`picture.variants[1].file.ref.digest`),
and `asset_refs` counts each place that holds one. The field is written whole: an
Apply assigns or removes it in an entry of its own, and one that writes inside it
is refused `Unimplemented`. Of protobuf's own messages an Apply writes only a
`Timestamp` inside such a field; set one that holds another with a Patch.

The native server does not start with such a field and no store. Name a directory
in `app.json`, keep the files in the app's database, or hand a store in with `Database::with_assets`
(`paydirt::asset::Config::on` over any `paydirt::asset::flob::Stores`):

```json
"assets": {"dir": "/var/lib/app/assets", "path": "/files/", "max_upload_size": 67108864,
           "max_embedded_size": 65536, "redirect_ttl_ms": 300000, "upload_ttl_ms": 300000,
           "upload_through_server": false}
```

Every key but `dir` is optional, and zero is its default.
`"database": true` in place of `dir` keeps the files in the app's own database
(`DATABASE_URL`), in Go flob's SQL tables beside the app's (`flob_blob`,
`flob_chunk`, `flob_ref`, `flob_meta`), which a payday app on the same database
reads too. The server makes them as it opens the database, connecting as it does
for its own tables (SQLite's busy timeout, PostgreSQL's `search_path` from the
URL), and does not start on tables of a layout it does not know. It is for small
files: the bytes are in the database's backups and replication.
`max_upload_size` is also the largest file the tables take, and
`max_open_conns` (zero is 8) the most connections the files hold to the database
at once; an upload or a download past it waits for one. A file erased leaves its
bytes until a reclaim of the store takes them. `dir` and `database` together are
refused.
An unknown key in the block is refused too. Nothing removes a file no row refers
to; an app erases with `Store::erase` or empties a tenant with `Store::empty`.
Under the sandbox the files are kept where the database is, in memory or in the
origin's private file system (see Browser sandbox).

Files on S3 are handed in by the app, as payday's `c.Assets.On(stores)`: there
is no S3 key in `app.json`. A generated app links flob's S3 store (the
`assets-s3` feature of `paydirt`); in `src/main.rs`, in place of
`config.assets.store()?`:

```rust
use paydirt::asset::flob::{Credentials, S3Config, S3Stores};
let s3 = S3Stores::new(S3Config {
    endpoint: "https://s3.eu-west-1.amazonaws.com".into(),
    region: "eu-west-1".into(),
    bucket: "app-files".into(),
    credentials: Some(std::sync::Arc::new(Credentials { /* ... */ ..Default::default() })),
    ..Default::default()
})?;
let assets = Some(config.assets.on(std::sync::Arc::new(s3))?);
```

On such a store the bytes go between the client and the bucket, as payday's
do. An upload asked about first is answered with a `PUT` the bucket signed, good
for `upload_ttl_ms`, whose signature covers the file's SHA-256, its length and
`content-type: application/octet-stream`. The bytes land under
`up/<namespace>/`, a place of the tenant's own, until a row of that tenant
claims them; no other tenant's row finds them there. A file over 5 GiB, more than
one `PUT` takes, is refused at the ask. A `GET` is answered `307` to a URL the
bucket signed (or with the URL, for `Accept: application/json`), and a `HEAD` or a
download the store fails to sign with the bytes. An app that has decided a file
of one tenant may be another's copies it with `Store::copy`.

What the bucket must allow, all under the store's prefix:

- The server's own credential: read, write and delete on `blob/`, `refs/`,
  `trash/` and `up/`, write and delete on `probe/`, and listing the bucket. An
  upload is signed with this credential, so a client's `PUT` needs its right to
  write `up/`; erasing a file deletes the tenant's upload of it, so it needs the
  right to delete there. `probe/checksum` is written to see that the bucket
  refuses bytes that are not their checksum's, before any upload is signed.
- A page on another origin (CORS): `PUT` with the request headers `content-type`
  and `x-amz-checksum-sha256` on `up/`, and `GET` on `blob/` and `trash/`. No
  credential is sent, and no response header has to be exposed.
- A lifecycle rule, if there is one, may expire `up/`, after longer than flob's
  reclaim grace. A rule on `blob/` is a rule on files rows hold.

A bucket that will not sign an upload -- a credential without the right to
`probe/`, a service that does not check the checksum, `S3DirectAdd::Never` --
stops the server as it starts, with what the bucket said, and an ask while serving
is `FailedPrecondition`, `NO_DIRECT_UPLOAD`. One that gave no answer does not stop
the start, and an ask is `Unavailable` until it does. The start does not prove
the right to write `up/`: upload one file after changing a policy.
`"upload_through_server": true` takes the uploads through the server instead,
wherever the bucket signs none; each is then written whole to the server's
temporary directory first. A client that sends its bytes to the server's own path
without asking is taken there on every store. An app made before this adds
`if let Some(files) = &assets { files.check().await?; }` after `check_assets` in
its `src/main.rs`. flob's S3 client is rustls on ring; the
server's TLS names aws-lc-rs, and both run in one process. An app made before
this adds `"assets-s3"` to the features of its native `paydirt` dependency to
name the S3 store.

The native server serves the files over HTTP at `path` (payday's
`asset.NewHandler`): `POST <path><tenant>` uploads the bytes, or asks with
`{"ref":{"digest","size"}}` where to send them, and `GET` or `HEAD
<path><tenant>/<digest>` downloads one, with `Range` and conditional requests. A
tenant is named by its identifier, by `@alias`, or by `_` (or nothing) for the
caller's own. Each request is a call of `/payday.AssetService/Upload` or
`/payday.AssetService/Download` through the whole gate: the credential, the rate
limit, the role policy, the tenant policy and the app's interceptors. A caller
reaches the files of its own tenant and no other: a tenant it names besides is
`NotFound`, a download as a file that is not there and an upload as a tenant that
is not. An app whose callers reach another's says so in `serve` of its
`src/lib.rs`, after `.with_aliases(...)` (payday's `asset.WithTenantRule`):

```rust
use paydirt::asset::{by_method, in_scope, own_tenant};
handler.with_tenant_rule(by_method(own_tenant(), in_scope()))
```

`own_tenant` is what is asked when nothing is said. `in_scope` admits each tenant
whose rows the caller may read: the tenant policy's answer for the file's method,
narrowed as a call is. `any_tenant` admits every one, for files that are nobody's
secret; `tenants_by` asks a function of the app's, and `by_method` one rule of an
upload and another of a download. `--files-for`, on the command line, uploads for
another tenant and needs a rule that admits it. A refusal is
answered as Connect's JSON error. The transfer is outside `deadline_ms` and
`max_message_bytes`; `max_upload_size` holds an upload. The web listener lets a
page read `ETag`, `Content-Range` and `Accept-Ranges`, as payday's `web.Cors` does.
A page on a named origin may send the headers this server reads: the request
headers payday's `web.Cors` allows and the account header, `paydirt-tenant` or
the one `PAYDIRT_ACCOUNT_HEADER` names. An existing app whose pages on another
origin send a custom account header adds, where its `src/main.rs` reads
`PAYDIRT_ACCOUNT_HEADER`, the line that sets `web.account_header` on
`config.serving.web` (as the current `src/main.rs` template does), and makes
`config` mutable there.
A page uses the `AssetClient` of `@lesomnus/payday` 0.2.0 or later. The files are
served at `/files/`, as payday serves them; every 0.1 release of the client asks at
`/assets/` when told nothing, so a page on one says `path: "/files/"`. An app whose
rows were written before keeps `"path": "/assets/"` in `assets`: a row's `ref.url`
has the path it was written at.

An app whose pages or commands name another tenant's files, which any admitted
caller could before, now needs such a rule; run `paydirt gen` with the upgrade.

An app made before this with no such field needs nothing: what is generated names
no file unless the schema has one. Once it adds one, it needs the `assets` field
(`None` in `Database::from_store`, `Store::in_memory()` in `Database::worker`),
`with_assets`, `assets` and `asset_tenant` of the current `src/transport.rs`
template, and the `assets` config field and `check_assets` call of the current
`src/main.rs` template. Then run `paydirt upgrade` and `paydirt gen`. To serve the
files over HTTP, it also needs `tenant_by_alias` and the `Option<&Arc<Store>>`
return of `assets` from the current `src/transport.rs`, `serve` from the current
`src/lib.rs`, and the call of `serve` and `asset_routes` in the current
`src/main.rs`. An app without them builds as before and serves no file route.
To serve them to the page under the sandbox, it needs `AppServer::start` (in place
of `AppServer::new`), `close` and the `Shared` router with `Bridged` in front of it
from the current `src/worker.rs`, and `AppServer.start` and `server?.close()` from
the current `sandbox/public/server.js`; then `paydirt upgrade` and `npm install`
in `sandbox/` for `@lesomnus/payday` 0.2.0. Without them the page's `box.assets`
is answered `Unimplemented`, and the files stay in memory.

Run `paydirt entity list` to see names, domain numbers and scopes from the
current schema. `paydirt buf` forwards arguments in the app's Buf workspace
and respects `PAYDIRT_BUF`. `paydirt versions` reports the active toolchain and
framework-managed Cargo and page dependencies. Preview manifest changes with
`paydirt upgrade --dry-run` and apply them with `paydirt upgrade`. Run Cargo
and the page package manager to refresh their locks after a manifest upgrade.
`paydirt doctor` checks generated outputs, source declarations, app wiring and
buildable entry points. It also reports unresolved personal-field decisions.
In an app with a sandbox, it checks the sandbox's files and that its
`@lesomnus/payday` (0.2.0) and `@lesomnus/grpc-dgram` (0.1.4), declared and
installed, are what `sandbox/sandbox.js` needs; `paydirt upgrade` raises the
declared ones. A sandbox from before `@lesomnus/payday/sandbox` (with
`client.js`, `modules.js` or `link.ts`) is named, not changed: remove it and run
`paydirt sandbox init` again.

An app made before the sandbox had its own callers and doors keeps working as it
was: `Bearer` tokens and first rows from `env`, and one door. For the rest, take
`Dev`, `believed`, `ask` and the end of `authorize_cost` from the current
`src/transport.rs`, and the current `src/worker.rs`; then remove `sandbox/`,
keeping your own changes, and run `paydirt sandbox init`.

A sandbox that has `descriptor.js` goes on working with `@lesomnus/payday` 0.2.0. To
start it as a new one is, copy `sandbox-server.js`, `sandbox.js` and the `.d.ts`
beside each from a new app's `sandbox/`, keep the `name` that is there, since a
shared sandbox's data is kept by it, and remove `descriptor.js` and
`descriptor.d.ts`. What `start` takes is unchanged.

The next `paydirt gen` of an app made before `closed` and `global` were read
closes these writes to its callers:

- Every generated write of an entity that says `global: {}` is refused
  `PermissionDenied`, whatever the policy. `paydirt entity add --global` writes
  such an entity. Where callers do write one, say `global: {writes: {}}` in its
  `(payday.entity)`. The app's own layers write either.
- A verb that `closed` names is refused `Unimplemented` with the reason
  `METHOD_CLOSED`, and its command is gone from the command line.

What such an app streams and who reads its trail do not change. A new app names
its entities in `resources.json`, and has `"holders": true` in `trail.json`, which
lets any holder read the trail of its own tenant. An older app that wants that
takes the line with `OPTIONS.holders` from the current `src/transport.rs`.

### TypeScript clients and application metadata

Install `@bufbuild/protoc-gen-es` in the application or its `ts` directory and run
`paydirt gen --ts`. The web page imports message and service descriptors from
`generated/ts`. Pass a service descriptor to Connect's `createClient`. Import
`domains.ts` to register identifier names, `entities.ts` for the store's entity
descriptions, and `events.ts` for the registry used to decode Any payloads.
Subsequent `gen` and `gen --check` include TypeScript for that application.

Rust Core can use `transport::domains()` to resolve current or historical names,
and `transport::header(&row)` to read identity, tenant, labels and timestamps
from a typed message. A declared empty field is distinguishable with `has`.
Generated entity call traits provide `list_all(&ctx, &request)`. The stream
honors the input cursor and filters, follows empty pages with a continuation,
and returns one error on a failed List or repeated token. Dropping it stops traversal.

The `page-suites` CI job runs Payday's own TypeScript suites, unchanged, from the
pinned checkout through `scripts/test-sdk.sh`: all of them with a native Rust server
in place of the Go one, and the browser suite with the Rust sandbox. It first holds
the TypeScript `paydirt gen --ts` writes from the same schema to the files Payday's
suites are compiled with. [docs/page-suites.md](docs/page-suites.md) says what the
suites ask of a server, what is still patched, and which cases do not pass yet.

Files have runners of their own beside it:

| File | Runtime and behavior exercised |
| --- | --- |
| files.test.ts (`scripts/test-asset-client.sh`) | Native Go and Rust servers on SQLite and PostgreSQL, the file route through the gate, sessions, refusals |
| files.test.ts, files-s3.test.ts, s3-browser.mjs | Rust server with its files in a bucket (versitygw): direct upload, download by `307` and by JSON, a page on another origin |

### Connect's JSON

A page's Connect transport speaks JSON unless `useBinaryFormat` says otherwise. What an
`Any` holds (an event's `value`, a search hit, a change of a resource, a notification's
`payload`) is written there as the message's own fields beside its `@type`, and read so.
The types known are the schema's and `google.protobuf`'s, at `type.googleapis.com/`. A
call that names another is refused `InvalidArgument`. The store keeps an `Any` as the
message's bytes, as it did.

One difference from Payday: **a field at its default is left out of an answer**, where
Payday writes every field. A generated client reads both alike. A reader written by hand
has to take a missing field for its default: `0`, `""`, `false`, an empty list, or
`null` for a message.

An app made before this answers as it did, with an `Any` that such a page reads as an
empty message and with no error. Run `paydirt upgrade` and `paydirt gen`, then take from
the current templates the calls of `storage::register_types` in `src/main.rs` and
`src/transport.rs`, and what uses `paydirt::any` in `src/transport.rs`, `src/past.rs`,
`src/access.rs`, `src/presence.rs` and `src/resource.rs`, and how `src/operator.rs` and
`src/display.rs` walk an `Any`. Take them together: with the types registered and the
rest as it was, what is stored would change its form.

### Notifications

What a request may ask, how it is refused and how a `Listen` ends are Payday's
(`docs/notify.md`). A publisher needs a stable producer and no reader identity: the
reader a policy answers for an `Add` may be empty.

An app made before this has a `Frame` written out in `tokens` of its `src/transport.rs`,
which needs `methods: None`. For a cursor to be refused to a credential of the same
reader that may call less, take the two lines of `methods` in `represented` from the
current `src/presence.rs`; for a `Listen` to end when its reader changes, and as one
that fell behind when its broker ends, `listen` and `next_change` from the current
`src/transport.rs`.

### Write admission

Construct a store with `Store::open(...).with_admission(ADMISSION_SCHEMA,
options, policy)?` and pass it to `Database::from_store`. Policies select
qualified entity names or whole-component wildcards such as `app.*`. They
receive the outer operation and its request, the generated write method, row
ID, verified frame, and the previous and resulting rows. The sink calls the
policy after the SQL change and before recording and committing. A failed
decision rolls back the entire request, including earlier changes in a batch.

Declare extra sensitive request fields by message name and field number in
`Options::secrets`. The policy receives schema-known fields with declared
secrets, encoded patches and Any payloads withheld. On native servers,
admission runs with a bounded number of concurrent decisions and a timeout.
For the sandbox, install the policy on the store in the database Worker
and use a synchronous local decision there.
