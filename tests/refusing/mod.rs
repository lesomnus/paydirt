//! Addresses on the loopback that refuse, hang up or answer as they are told,
//! for the tests of a first contact (`paydirt::reach`), and the log they read.
#![allow(dead_code)]
use std::{sync::Mutex, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpSocket, TcpStream},
    runtime::Runtime,
};

/// What an address does with a connection it takes.
#[derive(Clone)]
pub enum Does {
    /// Closes it at once.
    Close,
    /// Closes it with what it was sent unread, which is a reset.
    Reset,
    /// Reads what it is sent, and closes it without a word.
    HangUp,
    /// Says nothing.
    Hang,
    /// Refuses a session as PostgreSQL does, with this SQLSTATE and message,
    /// after saying no to TLS.
    Postgres(&'static str, &'static str),
    /// Says yes to PostgreSQL's TLS, and then speaks none.
    NoTls,
    /// Says the first at once, and the second to what it is sent.
    Says(&'static str, &'static str),
    /// Hands it on to this address.
    Forward(String),
}

pub struct Address {
    pub port: u16,
    socket: Mutex<Option<TcpSocket>>,
    run: Option<Runtime>,
}
impl Address {
    /// One that refuses until it is opened. Its port is held meanwhile by a
    /// socket that does not listen, so that nothing else answers on it.
    pub fn refusing() -> Self {
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        Self {
            port: socket.local_addr().unwrap().port(),
            socket: Mutex::new(Some(socket)),
            run: Some(
                tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(1)
                    .enable_all()
                    .build()
                    .unwrap(),
            ),
        }
    }
    pub fn that(does: Does) -> Self {
        let at = Self::refusing();
        at.open(does);
        at
    }
    pub fn open(&self, does: Does) {
        let run = self.run.as_ref().unwrap();
        let _in = run.enter();
        let socket = self.socket.lock().unwrap().take().unwrap();
        run.spawn(take(socket.listen(64).unwrap(), does));
    }
    /// Closes it and every connection through it.
    pub fn close(&mut self) {
        if let Some(run) = self.run.take() {
            run.shutdown_background();
        }
    }
}
impl Drop for Address {
    fn drop(&mut self) {
        self.close();
    }
}

async fn take(listener: TcpListener, does: Does) {
    while let Ok((c, _)) = listener.accept().await {
        let does = does.clone();
        tokio::spawn(async move {
            let _ = answer(c, does).await;
        });
    }
}
async fn answer(mut c: TcpStream, does: Does) -> std::io::Result<()> {
    let mut sent = [0; 4096];
    match does {
        Does::Close => {}
        Does::Reset => {
            c.read_exact(&mut sent[..1]).await?;
        }
        Does::HangUp => {
            c.read(&mut sent).await?;
        }
        Does::Hang => while c.read(&mut sent).await? > 0 {},
        Does::Postgres(code, message) => {
            // An SSLRequest and a GSSENCRequest are of eight bytes.
            while c.read(&mut sent).await? == 8 {
                c.write_all(b"N").await?;
            }
            let said = format!("SFATAL\0VFATAL\0C{code}\0M{message}\0\0");
            c.write_all(b"E").await?;
            c.write_all(&(said.len() as u32 + 4).to_be_bytes()).await?;
            c.write_all(said.as_bytes()).await?;
            c.shutdown().await?;
        }
        Does::NoTls => {
            c.read(&mut sent).await?;
            c.write_all(b"S").await?;
            c.read(&mut sent).await?;
            c.write_all(b"this is not TLS").await?;
        }
        Does::Says(first, then) => {
            c.write_all(first.as_bytes()).await?;
            c.read(&mut sent).await?;
            c.write_all(then.as_bytes()).await?;
            c.shutdown().await?;
        }
        Does::Forward(to) => {
            let mut back = TcpStream::connect(to).await?;
            tokio::io::copy_bidirectional(&mut c, &mut back).await?;
        }
    }
    Ok(())
}

type Then = Box<dyn FnOnce() + Send>;
static WHEN: Mutex<Vec<(String, Then)>> = Mutex::new(Vec::new());
static SAID: Mutex<Vec<String>> = Mutex::new(Vec::new());
fn listen() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        paydirt::log::hear(|line| {
            SAID.lock().unwrap().push(line.into());
            let mut when = WHEN.lock().unwrap();
            while let Some(i) = when.iter().position(|(said, _)| line.contains(said)) {
                when.swap_remove(i).1();
            }
        })
    });
}
/// Calls `then` as a line with `said` in it is first logged, before what
/// logged it goes on.
pub fn when(said: &str, then: impl FnOnce() + Send + 'static) {
    listen();
    WHEN.lock().unwrap().push((said.into(), Box::new(then)));
}
/// The lines logged with `said` in them, since the first of these calls.
pub fn logged(said: &str) -> Vec<String> {
    listen();
    let lines = SAID.lock().unwrap();
    lines.iter().filter(|l| l.contains(said)).cloned().collect()
}

/// `url` at this port of the loopback, and where `url` was: host and port.
pub fn at(url: &str, port: u16) -> (String, String) {
    let start = url.find("://").unwrap() + 3;
    let end = url[start..]
        .find(['/', '?'])
        .map_or(url.len(), |i| start + i);
    let host = url[start..end].rfind('@').map_or(start, |i| start + i + 1);
    (
        format!("{}127.0.0.1:{port}{}", &url[..host], &url[end..]),
        url[host..end].into(),
    )
}

/// Less than this is at once, on a machine however loaded: the first
/// attempts alone would take the ten seconds.
pub const AT_ONCE: Duration = Duration::from_secs(5);
