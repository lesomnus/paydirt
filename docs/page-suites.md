# payday's page-side suites

Whether paydirt is compatible with payday is judged from a page's side: by payday's own TypeScript suites (`internal/apptest/ts`), unchanged, run against paydirt's servers. payday's [contract](https://github.com/lesomnus/payday/blob/v0.2.0/docs/conformance.md) says so in its section 8, and its [CONFORMANCE.md](https://github.com/lesomnus/payday/blob/v0.2.0/internal/apptest/ts/CONFORMANCE.md) says what the suites ask of a server.

`scripts/test-sdk.sh` runs them from the pinned payday checkout, and refuses one whose suites were changed. The `page-suites` job of `reference.yml` runs it on every pull request.

| Part | Runs | paydirt's |
| --- | --- | --- |
| `types` | nothing: compares files | the TypeScript of `paydirt gen --ts` for payday's schema, against the files the suites are compiled with |
| `native` | `npm test`, every suite but the browser's | `tests/fleet/sdk.rs`, by `PDTEST_TESTSRV` |
| `sandbox` | `npm run test:sandbox`, in Chromium | the worker and the module `paydirt sandbox init` and `build.sh` make, by `PDTEST_SANDBOX_WORKER` and `PDTEST_SANDBOX_WASM` |

Both servers are of the fleet app (`scripts/install-fleet-core.py`) with payday's `Machine` beside it, which declares a search and has no List. The types payday's app has and this one does not (`Job`, `Joint`, `Fleet` and the like) are called by no suite.

## The list

[page-suites.tsv](page-suites.tsv) names each case that does not pass yet, by server, with who will make it pass and why it fails. The job fails when a case that is not on it fails, **and when one that is on it passes**: whoever makes a case pass takes its row off in the same change, and the output prints the row. A row is not added for a case that passed before. `owner` is the issue that owns the rest of the work.

`scripts/page-suites.mjs` is the reporter that writes down what each case did and the judge that reads it. A hook that fails, an error outside any case, and a run that writes no report fail the job whatever the list says.

## What the suites ask, and what holds

Nothing of payday's is patched, replaced or skipped, and the sandbox is started with what `paydirt sandbox init` wrote. "Fixture" is what `tests/fleet` supplies and an app from `paydirt new` does not have.

### Of the native server

| Asked | |
| --- | --- |
| No arguments, two addresses on stdout, several at once | holds. The gRPC address speaks Connect too |
| Stops on SIGTERM and leaves nothing behind | holds |
| Tenant, Holder, Robot, Cell, Thing, Audit, `ResourceService/Search` | holds |
| `Patch` and `Apply` open | holds, by `allow_general_writes` |
| First rows: `acme` and `admin`, nothing else; `admin` adds holders and calls as them | fixture: `bob` is there from the start. A native server knows its callers by configuration, read when it starts, so a holder added later is a row and not a caller |
| `authorization: Plain @<tenant>/<holder>`, believed | fixture, for those two of `acme`: a native server never believes it. Anybody else is `Unauthenticated` |
| The cookie before the header; `payday-identity` held to its session | holds |
| `/session` | holds, on `paydirt_server::sign_in::session`, the route a generated app mounts. The fixture's form is its own, and `POST` with an unknown id is 401, where payday's test server believes it |
| `/files/`, 1 MiB, 413 | holds |
| `Watch` sends changes | holds |
| `Search` with no engine names the types that have no List | holds |
| The trail's reason, read back by `Audit.List` | holds. The fixture's callers are granted every method by name, which reading the trail asks |

### Of the sandbox

| Asked | |
| --- | --- |
| A module worker that listens before it waits; `start`, `ready`, `error`, `exited`, `serve`; the time limit | holds |
| Imports that Vite resolves from where the script lies | holds |
| `PAYDAY_SANDBOX_DIR`: absent, in memory; set, all under it, seeded once, waited for | holds |
| `/payday.AssetBridge/Fetch`, 64 MiB, 413 | holds |
| The `app` door closes `Patch` and `Apply`, `dev` serves them over the same rows, in every tab of a shared sandbox; a verb the schema closes (`Stint`'s `Add`) is closed on both; another door gets the goodbye | holds |
| Two servers in one page, of different names, in both modes | holds |
| A refusal's field and reason, read off the dRPC transport | holds, with `@lesomnus/grpc-dgram` 0.1.4 |
| `authorization: Plain @acme/<holder>`; one that is not there is `Unauthenticated` | holds |
| First rows with the same ids each time: `acme`, `admin`, `op-000` to `op-199` | fixture: `tests/fleet/first.rs`, in the place an app writes its own (`sandbox/database/src/first.rs`) |

Every case of the browser suite passes.

A Chromium that Playwright installs is all the browser part needs beside the build tools, so it runs outside CI too.

### Held outside the suites and the ledger

These are the contract's, and neither a page-side case nor a case of `cmd`.

| Contract | Held by |
| --- | --- |
| Section 2, a page in TypeScript starts what `sandbox init` wrote, by the published page package's types | `scripts/test-sandbox.sh`, which compiles `scripts/fixtures/sandbox-page.ts` against those files and `@lesomnus/payday` from npm |
| Section 3, one policy on both doors, asked before a method is said to be closed (`TestThePagesDoorsHaveOnePolicy`) | `web/generated-sandbox.mjs` |
| Section 5, what an identifier, an alias and a slug may be written as (`internal/vectors/vectors.json`) | `runtime/tests/vectors.rs`: every vector but the one of a number no byte holds, which a `u8` cannot say |

What only Go tests hold (payday's contract, section 8) is [the ledger](reference-tests.md)'s. `web/generated-reason.mjs` and `web/generated-search.mjs` are evidence of it and not copies of `reason.test.ts` and `search.test.ts`: they port `reason_test.go` and the search cases of `cmd`.
