//! Environment overrides supported by generated native applications, and the
//! start values of the browser sandbox's server.
macro_rules! keys {
    ($list:ident: $($name:ident),+ $(,)?) => {
        $(pub const $name: &str = stringify!($name);)+
        pub const $list: &[&str] = &[$($name),+];
    };
}
keys! {
    NAMES:
    APP_TZ,
    DATABASE_URL,
    PAYDIRT_ACCOUNT_HEADER,
    PAYDIRT_ARCHIVE_DIR,
    PAYDIRT_ARCHIVE_IDENTITIES,
    PAYDIRT_ARCHIVE_RECIPIENTS,
    PAYDIRT_ARCHIVE_KEY,
    PAYDIRT_AUDIT_KEY,
    PAYDIRT_AUDIT_PREVIOUS_KEYS,
    PAYDIRT_AUDIT_RETIRED,
    PAYDIRT_AUDIT_SINCE,
    PAYDIRT_EXPORT_DIR,
    PAYDIRT_EXPORT_KEY,
    PAYDIRT_LISTEN,
    PAYDIRT_POLICY_FILE,
    PAYDIRT_POLICY_REFRESH_MS,
    PAYDIRT_PRINCIPALS,
    PAYDIRT_SIGNER_ARGS,
    PAYDIRT_SIGNER_PROGRAM,
    PAYDIRT_SIGNER_PUBLIC_KEY,
    PAYDIRT_SIGNING_KEY,
    PAYDIRT_SLOW_MS,
    PAYDIRT_TENANT_KEY_DIR,
    PAYDIRT_TOKEN,
    PAYDIRT_TRUST_KEYS,
    PAYDIRT_URL,
    PAYDIRT_WATCH_BROKER,
    PAYDIRT_WITNESS_DIR,
    PAYDIRT_WITNESSES,
    PAYDIRT_WORKER_LEASE,
}

// The browser sandbox's server is started by Payday's page package
// (`@lesomnus/payday/sandbox`), which hands it an environment in its start
// message rather than a process environment. It reads `PAYDIRT_PRINCIPALS` and
// `PAYDIRT_ACCOUNT_HEADER` as the native server does, the names below for what
// the native server takes from `app.json` or a file, and Payday's own
// `PAYDAY_SANDBOX_DIR`. No native server reads these, so they are not in
// `NAMES`, which `config env` prints.
keys! {
    SANDBOX_NAMES:
    // `true` or `1` allows general writes, as `allow_general_writes` in app.json does.
    PAYDIRT_ALLOW_GENERAL_WRITES,
    // A role policy document (JSON), as the file `PAYDIRT_POLICY_FILE` names holds.
    PAYDIRT_POLICY,
    // Rows put into a database that has no table yet: a JSON array of `{entity, row}`.
    PAYDIRT_SEEDS,
    // The value of the public `service` Setting, as `service_name` in app.json.
    PAYDIRT_SERVICE_NAME,
    // Payday's: absent or empty keeps the database in memory; set, it is the
    // origin-private directory the database is kept under.
    PAYDAY_SANDBOX_DIR,
}
