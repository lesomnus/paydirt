# Payday reference app tests

[reference-tests.tsv](reference-tests.tsv) lists every top-level test in the Go reference app’s cmd package. The baseline is [Payday at 714a143](https://github.com/lesomnus/payday/tree/714a1431fa880b0eb5deaf9395aa050cdd7f89ac/internal/apptest/cmd). Each Go case is identified by name and its original file and line. Subtests remain part of their parent.

A verified row identifies a Rust-side fixture exercising the corresponding observable behavior. The environment column distinguishes direct store assertions, native Connect, CLI processes, and browser dRPC with SQLite on OPFS in a separate Worker. `opensearch` in it names a running OpenSearch: `native/opensearch` is the adapter alone, and `connect/sqlite+opensearch` is the generated application's whole served stack. An evidence link in a tracked row identifies existing partial coverage. The linked issue owns the remaining assertion or implementation.

A row has one of four statuses:

- `verified`: a Rust fixture holds the case. If only the case's contract half is ported, the reason column says what was left out and why.
- `tracked`: the linked issue owns what remains.
- `deferred`: the owner has put the case's area off. The row keeps its issue, and the reason says what was decided and when.
- `not-applicable`: the case pins a Go detail and not the contract, so it is not ported. Such details are a Go API, call or statement counts, generator internals and machinery payday removes. The row has no evidence and no issue, and the reason, one line, says which detail it pins.

The verifier refuses a `deferred` or `not-applicable` row without a reason. It counts each status separately. The ledger counts cases, so a single Rust fixture may provide evidence for several rows. It does not count individual Go and Rust assertions or statements.

The reference workflow runs the original Go tests, including their PostgreSQL, SpiceDB and OpenSearch cases, and validates that every named case passed. Payday's wrapper scripts start SpiceDB and OpenSearch on a reachable Docker engine and remove them afterwards. Independently, the check and cli workflows exercise the Rust store, generated external application and Chromium. Both start OpenSearch with Payday's wrapper at the pinned commit, for the adapter's own cases and the generated application's. The cli workflow also starts SpiceDB with `scripts/spicedb.sh start <dir>`, without Docker, for the generated application's SpiceDB cases (environment `connect/sqlite+spicedb`); those cases read its address from `PDTEST_SPICEDB`, and are skipped without one except in CI. To reproduce from a clean pinned Go checkout with a disposable UTF-8 PostgreSQL database and a Docker engine:

```bash
export PAYDAY_CHECKOUT=/path/to/payday
export PDTEST_POSTGRES='postgres://user:password@127.0.0.1/reference?sslmode=disable'
(cd "$PAYDAY_CHECKOUT" && ./scripts/with-spicedb.sh ./scripts/with-opensearch.sh bash -c 'go test -C internal/apptest -json ./cmd -count=1 > /tmp/payday-reference.jsonl')
python3 scripts/reference-tests.py "$PAYDAY_CHECKOUT" --go-json /tmp/payday-reference.jsonl
```

On a baseline update, change the checkout revision in the reference workflow and verifier, then run the verifier. It reports new, removed and relocated Go cases. Update the evidence and follow-up issue for each changed behavior.

## Deliberate differences from the reference

These are choices Paydirt makes where payday answers otherwise. A row whose case one of them touches says so in its reason.

- **A call the store refuses is undone alone.** Each call of a request's transaction runs under a savepoint of its own. A call the store refuses (`InvalidArgument`, `NotFound`, `AlreadyExists`, `PermissionDenied`, `FailedPrecondition`, `OutOfRange`, `Unauthenticated`, `Unimplemented`, `ResourceExhausted`) is rolled back to it and leaves nothing: no row, no line of the trail or the outbox, no tick of the watch clock, no line on the search queue, no record of access. The transaction goes on, and commits what its other calls wrote. A failure ends it instead: a store that failed or could not be reached, a write that raced another transaction, a call out of time, and a call the relations sent to be refused by validation that reached a row. An admission policy's refusal ends it too, as payday's guard keeps a joined transaction refused. payday's sink refuses a call before it writes, so its transaction goes on in the same way, except at a constraint violation on PostgreSQL. There a key or a name already taken ends the transaction payday's sink joined, because PostgreSQL refuses everything after one until it is rolled back. Paydirt answers `AlreadyExists` and goes on, on SQLite and PostgreSQL alike, so an app's Add followed by a Get answers the same on either database (`relation_read_test.go` 2329).
- **A server migrates its store.** payday's server refuses a database whose schema is not the app's, and only `migrate` writes one. Paydirt brings a store into shape whenever it opens one, a server too, and refuses only what no migration can take there, another app's store, and one a newer Paydirt wrote. So `migrate` is a step a deployment may take, and no server says a store is not migrated.
- **The store's mark changes with the store.** payday writes its row on each `migrate`. Paydirt, which migrates at every open, writes it when an open changed the schema or found no row, so `date_migrated` and the build are of the last change. The format is Paydirt's own count and not payday's.

What a page or an operator meets, besides:

- **Sessions are in the memory of one process.** A restart signs everybody out, and a session made at one replica is unknown at another: a balancer has to keep a browser on the one it signed in at. payday can keep them in a store the replicas share.
- **All the sessions of one person cannot be ended at once.** A sign-out ends the session it is sent with, and the person's others last until they expire or the process stops.
- **The native server reads its callers when it starts.** A token or a binding added to `PAYDIRT_PRINCIPALS` or `app.json`, or taken out of it, counts from the next start.
- **Where no page is served, a JSON `POST` without `Connect-Protocol-Version` is a call.** payday answers it 404. Beside a page both answer 405.
- **More than one `authorization` header is refused where a caller is needed.** payday takes the first `Bearer` one there as well. On a public method both do.
- **A type URL is at `type.googleapis.com`.** An `Any` in JSON that names its type at another host is refused `InvalidArgument`, where payday reads what follows the last `/`.
- **The log of a panic has no stack.** It names the method and what the panic said. Start the server with `RUST_BACKTRACE=1` to have the stack beside it.
