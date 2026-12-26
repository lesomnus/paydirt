//! How the watch broker and the leases connect to PostgreSQL: over the TLS the
//! URL asks for, with libpq's meanings, since the store hands libpq the same
//! URL. tokio-postgres reads neither `verify-ca`, `verify-full`, the file
//! parameters nor the environment, so they are read here.
//!
//! - `sslmode`, or `PGSSLMODE`: `disable`; `allow` (plaintext, then TLS);
//!   `prefer`, the default (TLS, then plaintext); `require`; `verify-ca`;
//!   `verify-full`. Over a Unix socket it is not asked for, as in libpq.
//! - `sslrootcert`, or `PGSSLROOTCERT`: a PEM file, `system`, or nothing, which
//!   is `~/.postgresql/root.crt` if there is one. A chain is verified whenever
//!   there are roots, in every mode but `disable`; `verify-ca` and
//!   `verify-full` are refused without any. `system` is the operating system's
//!   roots, with `verify-full` alone.
//! - `sslcert` and `sslkey`, or `PGSSLCERT` and `PGSSLKEY`: PEM files, by
//!   default `~/.postgresql/postgresql.{crt,key}`. The key is not encrypted.
//!
//! What else libpq would honour for TLS is refused rather than ignored
//! ([`LIMITED`]). Where this is stricter than libpq: a file that is named and
//! not there is refused in every mode that would read it, a server's name is
//! looked for in its certificate's subjectAltName and not in its common name,
//! and a self-signed certificate that says it is a CA's is refused as a
//! server's, though it be the root itself.
//!
//! The files are read for every connection, so that a renewed one is taken.
use crate::reach::{self, Failed};
use rustls::{
    ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
    client::{
        WebPkiServerVerifier,
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    },
    crypto::CryptoProvider,
    pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime, pem::PemObject},
};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio_postgres::{
    Client, Config, Connection, Socket,
    config::{Host, SslMode},
    error::SqlState,
    tls::MakeTlsConnect,
};
use tokio_postgres_rustls::MakeRustlsConnect;

type Result<T> = std::result::Result<T, String>;
type Stream = <MakeRustlsConnect as MakeTlsConnect<Socket>>::Stream;

const READ: [(&str, &str); 4] = [
    ("sslmode", "PGSSLMODE"),
    ("sslrootcert", "PGSSLROOTCERT"),
    ("sslcert", "PGSSLCERT"),
    ("sslkey", "PGSSLKEY"),
];
/// What libpq reads that is not implemented here, and the values that ask for
/// no more than is done anyway.
const LIMITED: [(&str, &str, &[&str]); 12] = [
    ("sslcrl", "PGSSLCRL", &[]),
    ("sslcrldir", "PGSSLCRLDIR", &[]),
    ("sslpassword", "", &[]),
    ("sslcertmode", "PGSSLCERTMODE", &["allow"]),
    ("sslcompression", "PGSSLCOMPRESSION", &["0"]),
    ("sslsni", "PGSSLSNI", &["1"]),
    ("sslnegotiation", "PGSSLNEGOTIATION", &["postgres"]),
    (
        "ssl_min_protocol_version",
        "PGSSLMINPROTOCOLVERSION",
        &["TLSv1", "TLSv1.1", "TLSv1.2"],
    ),
    (
        "ssl_max_protocol_version",
        "PGSSLMAXPROTOCOLVERSION",
        &["TLSv1.3"],
    ),
    ("requirepeer", "PGREQUIREPEER", &[]),
    ("gssencmode", "PGGSSENCMODE", &["disable", "prefer"]),
    // A service's file may hold any of the above.
    ("service", "PGSERVICE", &[]),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Disable,
    Allow,
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

/// A PostgreSQL server as a connection string names it.
pub(crate) struct Server {
    config: Config,
    mode: Mode,
    root: Option<String>,
    cert: Option<String>,
    key: Option<String>,
    home: Option<PathBuf>,
}
impl Server {
    /// Refuses what cannot be honoured, and files that cannot be read, before
    /// anything is connected to.
    pub fn new(dsn: &str) -> Result<Self> {
        let server = Self::read(
            dsn,
            |name| std::env::var(name).ok(),
            std::env::home_dir().map(|home| home.join(".postgresql")),
        )?;
        server.tls()?;
        Ok(server)
    }

    fn read(
        dsn: &str,
        env: impl Fn(&str) -> Option<String>,
        home: Option<PathBuf>,
    ) -> Result<Self> {
        let (base, params) = parameters(dsn)?;
        let (mut tls, mut rest) = (BTreeMap::new(), Vec::new());
        for (key, value) in params {
            let known =
                READ.iter().any(|(k, _)| *k == key) || LIMITED.iter().any(|(k, ..)| *k == key);
            if base.is_some() && key == "ssl" && value == "true" {
                // libpq's alias, in a URL alone.
                tls.insert("sslmode".to_owned(), "require".to_owned());
            } else if known {
                tls.insert(key, value);
            } else {
                rest.push((key, value));
            }
        }
        let take = |name: &str, var: &str| tls.get(name).cloned().or_else(|| env(var));
        for (name, var, same) in LIMITED {
            if let Some(v) = take(name, var)
                && !v.is_empty()
                && !same.contains(&v.as_str())
            {
                let said = if tls.contains_key(name) { name } else { var };
                return Err(format!(
                    "the PostgreSQL watch broker and leases do not support this {said}, which the store's connection would honour; take it out, or give them another connection string"
                ));
            }
        }
        // tokio-postgres honours this one, and does not read the environment.
        if !rest.iter().any(|(k, _)| k == "channel_binding")
            && let Some(v) = env("PGCHANNELBINDING")
        {
            rest.push(("channel_binding".into(), v));
        }
        let [mode, root, cert, key] = READ.map(|(name, var)| take(name, var));
        let [root, cert, key] = [root, cert, key].map(|v| v.filter(|v| !v.is_empty()));
        let system = root.as_deref() == Some("system");
        let mut mode = match mode.as_deref() {
            Some("disable") => Mode::Disable,
            Some("allow") => Mode::Allow,
            Some("prefer") => Mode::Prefer,
            Some("require") => Mode::Require,
            Some("verify-ca") => Mode::VerifyCa,
            Some("verify-full") => Mode::VerifyFull,
            Some(v) => return Err(format!("invalid sslmode {v:?}")),
            None if env("PGREQUIRESSL").is_some_and(|v| v.starts_with('1')) => Mode::Require,
            None if system => Mode::VerifyFull,
            None => Mode::Prefer,
        };
        if system && mode != Mode::VerifyFull {
            return Err("sslrootcert=system may be used with sslmode=verify-full alone".into());
        }
        let mut config: Config = compose(base, &rest).parse().map_err(|e| describe(&e))?;
        let hosts = config.get_hosts();
        if !hosts.is_empty() && hosts.iter().all(|h| !matches!(h, Host::Tcp(_))) {
            mode = Mode::Disable;
        }
        if hosts.is_empty() && mode != Mode::VerifyFull {
            // tokio-postgres begins no TLS without a name, needed or not.
            for addr in config.get_hostaddrs().to_vec() {
                config.host(addr.to_string());
            }
        }
        Ok(Self {
            config,
            mode,
            root,
            cert,
            key,
            home,
        })
    }

    /// A session, and what drives it, which the caller polls.
    pub async fn connect(
        &self,
    ) -> std::result::Result<(Client, Connection<Socket, Stream>), Failed> {
        let tls = MakeRustlsConnect::new(self.tls()?);
        // tokio-postgres's own `prefer` goes on without TLS only if the server
        // has none; libpq's also if TLS, or the session within it, is refused.
        let attempts: &[(SslMode, &str)] = match self.mode {
            Mode::Disable => &[(SslMode::Disable, "")],
            Mode::Allow => &[
                (SslMode::Disable, "without TLS: "),
                (SslMode::Require, "with TLS: "),
            ],
            Mode::Prefer => &[
                (SslMode::Prefer, "with TLS: "),
                (SslMode::Disable, "without TLS: "),
            ],
            Mode::Require | Mode::VerifyCa | Mode::VerifyFull => &[(SslMode::Require, "")],
        };
        let mut failed = Vec::new();
        // One attempt that was answered is an answer.
        let mut nothing = true;
        for (mode, how) in attempts {
            let mut config = self.config.clone();
            config.ssl_mode(*mode);
            match config.connect(tls.clone()).await {
                Ok(session) => return Ok(session),
                Err(e) => {
                    nothing &= unreached(&e);
                    failed.push((how, describe(&e)));
                }
            }
        }
        if failed.iter().all(|(_, e)| *e == failed[0].1) {
            failed.truncate(1);
            failed[0].0 = &"";
        }
        let failed: Vec<_> = failed.iter().map(|(how, e)| format!("{how}{e}")).collect();
        Err(Failed {
            said: failed.join("; "),
            unreached: nothing,
        })
    }

    fn at_home(&self, name: &str) -> Option<PathBuf> {
        let path = self.home.as_ref()?.join(name);
        path.exists().then_some(path)
    }

    fn roots(&self) -> Result<Option<RootCertStore>> {
        let mut roots = RootCertStore::empty();
        let path = match &self.root {
            Some(v) if v == "system" => {
                let found = rustls_native_certs::load_native_certs();
                roots.add_parsable_certificates(found.certs);
                if roots.is_empty() {
                    return Err(format!(
                        "sslrootcert=system: no system roots were found: {:?}",
                        found.errors
                    ));
                }
                return Ok(Some(roots));
            }
            Some(v) => PathBuf::from(v),
            None => match self.at_home("root.crt") {
                Some(path) => path,
                None if matches!(self.mode, Mode::VerifyCa | Mode::VerifyFull) => {
                    return Err("sslmode asks for the server's certificate to be verified, and there are no roots to do it with: name them with sslrootcert, or use sslrootcert=system for the system's".into());
                }
                None => return Ok(None),
            },
        };
        if let Some(crl) = self.at_home("root.crl") {
            return Err(format!(
                "the PostgreSQL watch broker and leases do not support a revocation list, and the store's connection would honour {}",
                crl.display()
            ));
        }
        for cert in certificates("sslrootcert", &path)? {
            roots
                .add(cert)
                .map_err(|e| format!("sslrootcert {}: {e}", path.display()))?;
        }
        Ok(Some(roots))
    }

    /// A client certificate and its key, if there is one.
    fn identity(&self) -> Result<Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>> {
        let Some(cert) = self
            .cert
            .as_ref()
            .map(PathBuf::from)
            .or_else(|| self.at_home("postgresql.crt"))
        else {
            return Ok(None);
        };
        let key = self
            .key
            .as_ref()
            .map(PathBuf::from)
            .or_else(|| self.at_home("postgresql.key"))
            .ok_or("sslcert is of no use without its key: name it with sslkey")?;
        let certs = certificates("sslcert", &cert)?;
        let key = PrivateKeyDer::from_pem_file(&key)
            .map_err(|e| format!("sslkey {}: {e}", key.display()))?;
        Ok(Some((certs, key)))
    }

    fn tls(&self) -> Result<ClientConfig> {
        // Named, since a server has aws-lc-rs beside it and rustls would not choose.
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let (roots, identity) = match self.mode {
            Mode::Disable => (None, None),
            _ => (self.roots()?, self.identity()?),
        };
        let verifier: Arc<dyn ServerCertVerifier> = match roots {
            None => Arc::new(Unverified(provider.clone())),
            Some(roots) => {
                let full =
                    WebPkiServerVerifier::builder_with_provider(roots.into(), provider.clone())
                        .build()
                        .map_err(|e| e.to_string())?;
                match self.mode {
                    Mode::VerifyFull => full,
                    _ => Arc::new(AnyName(full)),
                }
            }
        };
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| e.to_string())?
            .dangerous()
            .with_custom_certificate_verifier(verifier);
        match identity {
            Some((certs, key)) => config
                .with_client_auth_cert(certs, key)
                .map_err(|e| format!("sslcert and sslkey: {e}")),
            None => Ok(config.with_no_client_auth()),
        }
    }
}

fn certificates(name: &str, path: &Path) -> Result<Vec<CertificateDer<'static>>> {
    let certs = CertificateDer::pem_file_iter(path)
        .and_then(Iterator::collect::<std::result::Result<Vec<_>, _>>)
        .map_err(|e| format!("{name} {}: {e}", path.display()))?;
    if certs.is_empty() {
        return Err(format!("{name} {}: no certificate in it", path.display()));
    }
    Ok(certs)
}

/// Whether an attempt to connect was answered by nothing, or by a server that
/// is starting or stopping (57P03). Of several addresses tokio-postgres says
/// what the last one did, so an answer of one before it is not known here.
fn unreached(err: &tokio_postgres::Error) -> bool {
    err.is_closed() || err.code() == Some(&SqlState::CANNOT_CONNECT_NOW) || reach::unreached(err)
}

/// A tokio-postgres error with what caused it, which its own words leave out.
pub(crate) fn describe(err: &tokio_postgres::Error) -> String {
    let mut said = err.to_string();
    let mut cause = std::error::Error::source(err);
    while let Some(e) = cause {
        said = format!("{said}: {e}");
        if stricter(e) {
            said.push_str(STRICTER);
        }
        cause = e.source();
    }
    said
}

/// What is said of a certificate that libpq may have taken.
const STRICTER: &str = " (the store's connection, through libpq, is more lenient and may accept this certificate: the watch broker and the leases need a server certificate that is not itself a CA's and, for verify-full, has the host name in its subjectAltName; sign one with a CA of your own and name that CA in sslrootcert)";

/// Whether `err` is rustls refusing a certificate by a rule libpq does not have.
fn stricter(err: &(dyn std::error::Error + 'static)) -> bool {
    use rustls::{CertificateError::*, Error::InvalidCertificate};
    let within = err
        .downcast_ref::<std::io::Error>()
        .and_then(std::io::Error::get_ref)
        .and_then(|e| e.downcast_ref::<rustls::Error>());
    match within {
        Some(InvalidCertificate(NotValidForName | NotValidForNameContext { .. })) => true,
        // webpki's own error, which rustls has no name for.
        Some(InvalidCertificate(Other(e))) => format!("{e:?}").contains("CaUsedAsEndEntity"),
        _ => false,
    }
}

/// The parameters of a connection string, and for a URL what is before them.
#[allow(clippy::type_complexity)]
fn parameters(dsn: &str) -> Result<(Option<&str>, Vec<(String, String)>)> {
    let Some(start) = ["postgres://", "postgresql://"]
        .iter()
        .find_map(|p| dsn.starts_with(p).then_some(p.len()))
    else {
        return Ok((None, words(dsn)?));
    };
    // A password may hold a bare question mark.
    let host = match dsn[start..].find(['@', '/']) {
        Some(i) if dsn[start + i..].starts_with('@') => start + i + 1,
        _ => start,
    };
    let Some(query) = dsn[host..].find('?').map(|i| host + i) else {
        return Ok((Some(dsn), Vec::new()));
    };
    let decode = |v: &str| {
        percent_encoding::percent_decode_str(v)
            .decode_utf8()
            .map(|v| v.into_owned())
            .map_err(|_| "invalid connection string: a parameter is not UTF-8".to_owned())
    };
    let params = dsn[query + 1..]
        .split('&')
        .filter(|v| !v.is_empty())
        .map(|v| {
            let (key, value) = v
                .split_once('=')
                .ok_or("invalid connection string: a parameter has no value")?;
            Ok((decode(key)?, decode(value)?))
        })
        .collect::<Result<_>>()?;
    Ok((Some(&dsn[..query]), params))
}

/// libpq's `key = value` form: a value is quoted or ends at a space, and a
/// backslash takes the next character as it is.
fn words(dsn: &str) -> Result<Vec<(String, String)>> {
    let mut found = Vec::new();
    let mut rest = dsn.trim_start();
    while !rest.is_empty() {
        let (key, value) = rest
            .split_once('=')
            .filter(|(key, _)| !key.trim_end().contains(char::is_whitespace))
            .ok_or("invalid connection string: a parameter has no value")?;
        let value = value.trim_start();
        let quoted = value.strip_prefix('\'');
        let text = quoted.unwrap_or(value);
        let (mut said, mut end) = (String::new(), None);
        let mut chars = text.char_indices();
        while let Some((i, c)) = chars.next() {
            match c {
                '\\' => said.extend(chars.next().map(|(_, c)| c)),
                '\'' if quoted.is_some() => {
                    end = Some(i + 1);
                    break;
                }
                c if quoted.is_none() && c.is_whitespace() => {
                    end = Some(i);
                    break;
                }
                c => said.push(c),
            }
        }
        if quoted.is_some() && end.is_none() {
            return Err("invalid connection string: a quoted value has no end".into());
        }
        found.push((key.trim_end().to_owned(), said));
        rest = text[end.unwrap_or(text.len())..].trim_start();
    }
    Ok(found)
}

/// The connection string of `params`, for tokio-postgres to read.
fn compose(base: Option<&str>, params: &[(String, String)]) -> String {
    use percent_encoding::{NON_ALPHANUMERIC, utf8_percent_encode as encode};
    let Some(base) = base else {
        let word = |(k, v): &(String, String)| {
            format!("{k}='{}'", v.replace('\\', "\\\\").replace('\'', "\\'"))
        };
        return params.iter().map(word).collect::<Vec<_>>().join(" ");
    };
    let mut url = base.to_owned();
    for (i, (k, v)) in params.iter().enumerate() {
        let sep = if i == 0 { '?' } else { '&' };
        let (k, v) = (encode(k, NON_ALPHANUMERIC), encode(v, NON_ALPHANUMERIC));
        url.push_str(&format!("{sep}{k}={v}"));
    }
    url
}

/// The chain is verified, and whose certificate it is is not (`verify-ca`).
#[derive(Debug)]
struct AnyName(Arc<WebPkiServerVerifier>);
impl ServerCertVerifier for AnyName {
    fn verify_server_cert(
        &self,
        cert: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        name: &ServerName<'_>,
        ocsp: &[u8],
        now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        use rustls::{CertificateError::*, Error::InvalidCertificate};
        // The name is looked at last: this error is of a chain that holds.
        match self
            .0
            .verify_server_cert(cert, intermediates, name, ocsp, now)
        {
            Err(InvalidCertificate(NotValidForName | NotValidForNameContext { .. })) => {
                Ok(ServerCertVerified::assertion())
            }
            other => other,
        }
    }
    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls12_signature(message, cert, dss)
    }
    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        self.0.verify_tls13_signature(message, cert, dss)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_verify_schemes()
    }
}

/// Encrypted, to whoever answers: `require`, `prefer` and `allow` with no
/// roots. A signature by a certificate nobody vouches for says nothing.
#[derive(Debug)]
struct Unverified(Arc<CryptoProvider>);
impl ServerCertVerifier for Unverified {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }
    fn verify_tls13_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(dsn: &str, env: &[(&str, &str)]) -> Result<Server> {
        let env: BTreeMap<_, _> = env.iter().copied().collect();
        Server::read(dsn, |k| env.get(k).map(|v| (*v).to_owned()), None)
    }
    fn refused(dsn: &str, env: &[(&str, &str)]) -> String {
        match read(dsn, env).and_then(|s| s.tls()) {
            Ok(_) => panic!("{dsn} {env:?} was taken"),
            Err(e) => e,
        }
    }

    #[test]
    fn a_mode_is_what_libpq_reads() {
        let url = "postgres://app@db/app";
        for (dsn, env, want) in [
            (url.to_owned(), &[][..], Mode::Prefer),
            (format!("{url}?sslmode=disable"), &[], Mode::Disable),
            (format!("{url}?sslmode=allow"), &[], Mode::Allow),
            (format!("{url}?sslmode=verify%2Dca"), &[], Mode::VerifyCa),
            (format!("{url}?ssl=true"), &[], Mode::Require),
            // The last one said.
            (
                format!("{url}?sslmode=disable&sslmode=verify-full"),
                &[],
                Mode::VerifyFull,
            ),
            (url.to_owned(), &[("PGSSLMODE", "require")], Mode::Require),
            (url.to_owned(), &[("PGREQUIRESSL", "1")], Mode::Require),
            (
                format!("{url}?sslmode=verify-full"),
                &[("PGSSLMODE", "disable")],
                Mode::VerifyFull,
            ),
            (format!("{url}?sslrootcert=system"), &[], Mode::VerifyFull),
            (
                "host=db sslmode = 'verify-full' user=app".into(),
                &[],
                Mode::VerifyFull,
            ),
            // A password's question mark begins no parameters.
            (
                "postgres://app:a?sslmode=disable&b@db/app?sslmode=require".into(),
                &[],
                Mode::Require,
            ),
            // A Unix socket has no TLS.
            (
                "postgres:///app?host=/run/pg&sslmode=verify-full".into(),
                &[],
                Mode::Disable,
            ),
        ] {
            assert_eq!(read(&dsn, env).unwrap().mode, want, "{dsn} {env:?}");
        }
    }

    #[test]
    fn what_is_not_tls_is_handed_on() {
        let password = r"a'b\c d";
        for dsn in [
            "postgres://app:a%27b%5Cc%20d@db:6432/ledger?application_name=x%26y&sslmode=require&connect_timeout=3",
            r"host=db port=6432 user=app dbname=ledger password='a\'b\\c d' sslmode=require application_name=x&y connect_timeout=3",
        ] {
            let config = read(dsn, &[("PGCHANNELBINDING", "require")])
                .unwrap()
                .config;
            assert_eq!(config.get_hosts(), [Host::Tcp("db".into())]);
            assert_eq!(config.get_ports(), [6432]);
            assert_eq!(config.get_user(), Some("app"));
            assert_eq!(config.get_password(), Some(password.as_bytes()));
            assert_eq!(config.get_dbname(), Some("ledger"));
            assert_eq!(config.get_application_name(), Some("x&y"));
            assert_eq!(config.get_connect_timeout().unwrap().as_secs(), 3);
            assert_eq!(
                config.get_channel_binding(),
                tokio_postgres::config::ChannelBinding::Require
            );
        }
        let config = read("hostaddr=127.0.0.1 sslmode=require", &[])
            .unwrap()
            .config;
        assert_eq!(config.get_hosts(), [Host::Tcp("127.0.0.1".into())]);
    }

    #[test]
    fn what_is_not_honoured_is_refused_and_no_secret_is_said() {
        let url = "postgres://app:hunter2@db/app?sslmode=require";
        for (name, var, same) in LIMITED {
            let err = refused(&format!("{url}&{name}=TLSv9"), &[]);
            assert!(err.contains(name) && !err.contains("hunter2"), "{err}");
            for v in same {
                read(&format!("{url}&{name}={v}"), &[]).unwrap();
            }
            if !var.is_empty() {
                assert!(refused(url, &[(var, "TLSv9")]).contains(var));
            }
        }
        for (dsn, want) in [
            ("postgres://db/app?sslmode=verify-full", "sslrootcert"),
            ("postgres://db/app?sslmode=verify-ca", "sslrootcert"),
            ("postgres://db/app?sslmode=Verify-Full", "invalid sslmode"),
            ("postgres://db/app?sslmode=", "invalid sslmode"),
            ("postgres://db/app?sslmode", "no value"),
            (
                "postgres://db/app?sslmode=require&sslrootcert=system",
                "verify-full alone",
            ),
            (
                "postgres://db/app?sslmode=require&sslrootcert=/nowhere/ca.crt",
                "/nowhere/ca.crt",
            ),
            (
                "postgres://db/app?sslcert=/nowhere/me.crt",
                "without its key",
            ),
            (
                "postgres://db/app?sslcert=/nowhere/me.crt&sslkey=/nowhere/me.key",
                "/nowhere/me.crt",
            ),
            ("postgres://db/app?sslfuture=1", "sslfuture"),
            ("host=db password='hunter2", "no end"),
        ] {
            let err = refused(dsn, &[]);
            assert!(err.contains(want) && !err.contains("hunter2"), "{err}");
        }
        // libpq reads none of the files either.
        read(
            "postgres://db/app?sslmode=disable&sslrootcert=/nowhere",
            &[],
        )
        .and_then(|s| s.tls())
        .unwrap();
    }

    /// Which refusals of a connection are of nothing there, from what
    /// tokio-postgres says at addresses that refuse, hang up or answer.
    #[tokio::test]
    async fn an_answer_is_told_from_nothing_there() {
        use crate::refusing::{Address, Does::*};
        let (starting, password) = (
            Postgres("57P03", "the database system is starting up"),
            Postgres("28P01", "password authentication failed"),
        );
        let database = Postgres("3D000", "database \"app\" does not exist");
        for (what, params, does, nothing) in [
            ("refused", "", None, true),
            ("refused", "?sslmode=disable", None, true),
            ("reset", "", Some(Reset), true),
            ("reset", "?sslmode=disable", Some(Reset), true),
            ("closed", "", Some(HangUp), true),
            ("closed", "?sslmode=disable", Some(HangUp), true),
            ("starting", "", Some(starting.clone()), true),
            ("starting", "?sslmode=disable", Some(starting), true),
            ("password", "", Some(password.clone()), false),
            (
                "password",
                "?sslmode=disable",
                Some(password.clone()),
                false,
            ),
            ("database", "", Some(database), false),
            ("no TLS", "?sslmode=require", Some(password), false),
            ("not TLS", "?sslmode=require", Some(NoTls), false),
        ] {
            let at = does.map_or_else(Address::refusing, Address::that);
            let dsn = format!("postgres://app@127.0.0.1:{}/app{params}", at.port);
            let failed = match read(&dsn, &[]).unwrap().connect().await {
                Ok(_) => panic!("{what}: connected"),
                Err(e) => e,
            };
            println!("{what} {params}: {}", failed.said);
            assert_eq!(
                failed.unreached, nothing,
                "{what} {params}: {}",
                failed.said
            );
        }
        let dir = std::env::temp_dir().join("paydirt-no-such-directory");
        let dsn = format!("host={} user=app", dir.display());
        let failed = read(&dsn, &[]).unwrap().connect().await.err().unwrap();
        assert!(failed.unreached, "{}", failed.said);
        // RFC 6761: no resolver knows a name in it. One that cannot be asked
        // is nothing there.
        let dsn = "postgres://app@db.invalid/app";
        let failed = read(dsn, &[]).unwrap().connect().await.err().unwrap();
        let unasked = failed.said.contains("Temporary failure");
        assert_eq!(failed.unreached, unasked, "{}", failed.said);
    }
}
