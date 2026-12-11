# Payday reference app tests

[reference-tests.tsv](reference-tests.tsv) lists every top-level test in the Go reference app’s cmd package. The baseline is [Payday at 4092fb9](https://github.com/lesomnus/payday/tree/4092fb99c0a65c8b77612dfeb6d3d4a279856070/internal/apptest/cmd). Each Go case is identified by name and its original file and line. Subtests remain part of their parent.

A verified row identifies a Rust-side fixture exercising the corresponding observable behavior. The environment column distinguishes direct store assertions, native Connect, CLI processes, and browser dRPC with SQLite on OPFS in a separate Worker. `opensearch` in it names a running OpenSearch: `native/opensearch` is the adapter alone, and `connect/sqlite+opensearch` is the generated application's whole served stack. An evidence link in a tracked row identifies existing partial coverage. The linked issue owns the remaining assertion or implementation. The ledger counts cases, so a single Rust fixture may provide evidence for several rows. It does not count individual Go and Rust assertions or statements.

The reference workflow runs the original Go tests, including their PostgreSQL, SpiceDB and OpenSearch cases, and validates that every named case passed. Payday's wrapper scripts start SpiceDB and OpenSearch on a reachable Docker engine and remove them afterwards. Independently, the check and cli workflows exercise the Rust store, generated external application and Chromium. Both start OpenSearch with Payday's wrapper at the pinned commit, for the adapter's own cases and the generated application's. To reproduce from a clean pinned Go checkout with a disposable UTF-8 PostgreSQL database and a Docker engine:

```bash
export PAYDAY_CHECKOUT=/path/to/payday
export PDTEST_POSTGRES='postgres://user:password@127.0.0.1/reference?sslmode=disable'
(cd "$PAYDAY_CHECKOUT" && ./scripts/with-spicedb.sh ./scripts/with-opensearch.sh bash -c 'go test -C internal/apptest -json ./cmd -count=1 > /tmp/payday-reference.jsonl')
python3 scripts/reference-tests.py "$PAYDAY_CHECKOUT" --go-json /tmp/payday-reference.jsonl
```

On a baseline update, change the checkout revision in the reference workflow and verifier, then run the verifier. It reports new, removed and relocated Go cases. Update the evidence and follow-up issue for each changed behavior.
