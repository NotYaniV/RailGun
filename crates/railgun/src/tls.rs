//! Downstream TLS: rustls over completion-based sockets.
//!
//! rustls does no I/O itself. Ciphertext is received into `rx` and fed to it;
//! what it wants sent is collected in `tx` and written in one go. One
//! connection may be read and written at the same time (a tunnel), so the
//! state sits behind `RefCell`s that are never held across an await, and only
//! the writing side ever writes: records must leave in the order rustls
//! produced them.

use std::cell::RefCell;
use std::io::{self, BufRead, IoSlice, Write};
use std::path::Path;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use compio::BufResult;
use compio::io::{AsyncRead, AsyncWriteExt};
use compio::net::TcpStream;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::{NoServerSessionStorage, ProducesTickets};
use rustls::{ProtocolVersion, ServerConfig, ServerConnection};

use crate::relay::{self, Duplex, Io, timed_out};
use crate::timer::timeout;

/// Room for one full-size TLS record.
const RX_BUF: usize = 17 << 10;

/// Session ticket keys, shared by every core and kept across reloads: a
/// resuming client may land on any worker. rustls rotates them itself.
fn ticketer() -> Result<Arc<dyn ProducesTickets>, String> {
    static TICKETER: OnceLock<Arc<dyn ProducesTickets>> = OnceLock::new();
    if let Some(t) = TICKETER.get() {
        return Ok(t.clone());
    }
    let t = rustls::crypto::aws_lc_rs::Ticketer::new().map_err(|e| format!("ticket keys: {e}"))?;
    Ok(TICKETER.get_or_init(|| t).clone())
}

/// Load a PEM certificate chain and key into a server configuration.
///
/// TLS 1.2 and 1.3 with AEAD suites only and no renegotiation: rustls offers
/// nothing else. No 0-RTT: early data can be replayed.
pub fn load(cert: &Path, key: &Path) -> Result<Arc<ServerConfig>, String> {
    let chain = CertificateDer::pem_file_iter(cert)
        .and_then(|certs| certs.collect::<Result<Vec<_>, _>>())
        .map_err(|e| format!("{}: {e}", cert.display()))?;
    if chain.is_empty() {
        return Err(format!("{}: no certificate found", cert.display()));
    }
    let key_der =
        PrivateKeyDer::from_pem_file(key).map_err(|e| format!("{}: {e}", key.display()))?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_no_client_auth()
        .with_single_cert(chain, key_der)
        .map_err(|e| format!("{}: {e}", cert.display()))?;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    config.ticketer = ticketer()?;
    // Resumption state travels in the tickets; nothing is kept here.
    config.session_storage = Arc::new(NoServerSessionStorage {});
    Ok(Arc::new(config))
}

/// Ciphertext received but not yet taken by rustls: `buf[pos..]`.
#[derive(Default)]
struct Rx {
    buf: Vec<u8>,
    pos: usize,
}

pub struct TlsStream {
    tcp: TcpStream,
    conn: RefCell<ServerConnection>,
    rx: RefCell<Rx>,
    tx: RefCell<Vec<u8>>,
}

fn tls_error(e: rustls::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e)
}

impl TlsStream {
    /// Complete the handshake, all within `limit`.
    pub async fn accept(
        tcp: TcpStream,
        config: Arc<ServerConfig>,
        limit: Duration,
    ) -> io::Result<TlsStream> {
        let mut conn = ServerConnection::new(config).map_err(tls_error)?;
        // Every write is flushed before the next, so what is queued is bounded
        // by the caller's buffers; a limit here would silently shorten writes.
        conn.set_buffer_limit(None);
        let s = TlsStream {
            tcp,
            conn: RefCell::new(conn),
            rx: RefCell::default(),
            tx: RefCell::default(),
        };
        match timeout(limit, s.handshake()).await {
            Ok(r) => r.map(|()| s),
            Err(_) => Err(timed_out()),
        }
    }

    async fn handshake(&self) -> io::Result<()> {
        while self.conn.borrow().is_handshaking() {
            self.flush().await?;
            if self.receive().await? == 0 {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
        }
        // What a TLS 1.3 server has left to say is session tickets: they go
        // out with the first response instead of in a packet of their own. A
        // 1.2 client is still waiting for our Finished.
        if self.conn.borrow().protocol_version() != Some(ProtocolVersion::TLSv1_3) {
            self.flush().await?;
        }
        Ok(())
    }

    /// Feed rustls more ciphertext, from `rx` or else the socket. Returns the
    /// bytes it took: 0 is the end of the TCP stream.
    pub(crate) async fn receive(&self) -> io::Result<usize> {
        let mut rx = self.rx.take();
        if rx.pos == rx.buf.len() {
            rx.pos = 0;
            rx.buf.clear();
            rx.buf.reserve(RX_BUF);
            let BufResult(res, buf) = (&self.tcp).read(rx.buf).await;
            rx.buf = buf;
            res?;
        }
        let (n, res) = {
            let mut conn = self.conn.borrow_mut();
            let n = conn.read_tls(&mut &rx.buf[rx.pos..])?;
            (n, conn.process_new_packets())
        };
        rx.pos += n;
        *self.rx.borrow_mut() = rx;
        if let Err(e) = res {
            // Tell the peer why (the alert is queued), then give up.
            let _ = self.flush().await;
            return Err(tls_error(e));
        }
        Ok(n)
    }

    /// Append decrypted bytes to the spare capacity of `buf`; 0 is a clean end
    /// (close_notify). A TCP close without one is an error: the stream may
    /// have been cut short by an attacker.
    async fn recv_into(&self, buf: &mut Vec<u8>) -> io::Result<usize> {
        loop {
            let room = buf.capacity() - buf.len();
            match self.read_plain(room, |plain| buf.extend_from_slice(plain)) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                r => return r,
            }
            self.receive().await?;
        }
    }

    /// Hand `f` up to `max` bytes already decrypted; 0 is a clean end, and
    /// `WouldBlock` means [`receive`](Self::receive) more first.
    pub(crate) fn read_plain(&self, max: usize, f: impl FnOnce(&[u8])) -> io::Result<usize> {
        let mut conn = self.conn.borrow_mut();
        let mut reader = conn.reader();
        let plain = reader.fill_buf()?;
        let n = plain.len().min(max);
        f(&plain[..n]);
        reader.consume(n);
        Ok(n)
    }

    /// Encrypt `plain`; it leaves with the next [`flush`](Self::flush).
    pub(crate) fn write_plain(&self, plain: &[u8]) -> io::Result<()> {
        self.conn.borrow_mut().writer().write_all(plain)
    }

    /// [`write_plain`](Self::write_plain) for all of `parts` in turn.
    pub(crate) fn write_plain_vectored(&self, parts: &[IoSlice<'_>]) -> io::Result<()> {
        let n = self.conn.borrow_mut().writer().write_vectored(parts)?;
        // Without a buffer limit rustls takes everything.
        debug_assert_eq!(n, parts.iter().map(|p| p.len()).sum::<usize>());
        Ok(())
    }

    pub(crate) fn wants_write(&self) -> bool {
        self.conn.borrow().wants_write()
    }

    /// Whether the client chose HTTP/2 (ALPN).
    pub fn is_h2(&self) -> bool {
        self.conn.borrow().alpn_protocol() == Some(b"h2")
    }

    /// Collect everything rustls has queued into `tx` and take it.
    fn queued(&self) -> io::Result<Vec<u8>> {
        let mut tx = self.tx.take();
        tx.clear();
        let mut conn = self.conn.borrow_mut();
        while conn.wants_write() {
            conn.write_tls(&mut tx)?;
        }
        Ok(tx)
    }

    pub(crate) async fn flush(&self) -> io::Result<()> {
        let tx = self.queued()?;
        if tx.is_empty() {
            return Ok(());
        }
        let BufResult(res, tx) = (&self.tcp).write_all(tx).await;
        *self.tx.borrow_mut() = tx;
        res
    }

    async fn send(&self, plain: &[u8]) -> io::Result<()> {
        self.write_plain(plain)?;
        self.flush().await
    }
}

impl Io for TlsStream {
    async fn read_more(&mut self, buf: &mut Vec<u8>, t: Duration) -> io::Result<usize> {
        debug_assert!(buf.len() < buf.capacity());
        timeout(t, self.recv_into(buf))
            .await
            .unwrap_or_else(|_| Err(timed_out()))
    }

    async fn write_prefix(&mut self, buf: &mut Vec<u8>, k: usize, t: Duration) -> io::Result<()> {
        let r = timeout(t, self.send(&buf[..k])).await;
        buf.drain(..k);
        r.unwrap_or_else(|_| Err(timed_out()))
    }

    /// The data, close_notify and FIN leave together.
    async fn write_last(&mut self, buf: &mut Vec<u8>, t: Duration) -> io::Result<()> {
        {
            let mut conn = self.conn.borrow_mut();
            conn.writer().write_all(buf)?;
            conn.send_close_notify();
        }
        buf.clear();
        let mut tx = self.queued()?;
        let r = relay::write_last(&mut self.tcp, &mut tx, t).await;
        *self.tx.borrow_mut() = tx;
        r
    }
}

impl Duplex for TlsStream {
    async fn recv(&self, mut buf: Vec<u8>) -> io::Result<Vec<u8>> {
        self.recv_into(&mut buf).await?;
        Ok(buf)
    }

    async fn send(&self, buf: Vec<u8>) -> io::Result<Vec<u8>> {
        TlsStream::send(self, &buf).await?;
        Ok(buf)
    }
}
