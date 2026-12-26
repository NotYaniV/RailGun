//! Per-core upstream connection pool with passive health.
//!
//! One `Pool` per worker core, never shared, so no locks: interior mutability
//! through `RefCell` on a single thread. Idle connections are reused newest
//! first; a member that refuses a connection is skipped for an exponentially
//! growing backoff (50 ms doubling to 5 s).

use std::cell::RefCell;
use std::collections::HashMap;
use std::io;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use compio::net::TcpStream;

use crate::config::{Snapshot, UpstreamId};
use crate::timer::timeout;

const BACKOFF_MIN: Duration = Duration::from_millis(50);
const BACKOFF_MAX: Duration = Duration::from_secs(5);

/// A connection to one upstream member, checked out of the pool.
pub struct Upstream {
    pub stream: TcpStream,
    /// True if this connection carried a previous exchange (a keepalive race
    /// with the origin closing it is possible; see conn retry).
    pub reused: bool,
    member: SocketAddr,
}

impl Upstream {
    pub fn member(&self) -> SocketAddr {
        self.member
    }
}

#[derive(Default)]
struct Member {
    idle: Vec<(TcpStream, Instant)>,
    down_until: Option<Instant>,
    backoff: Duration,
}

pub struct Pool {
    max_idle_per_member: usize,
    max_idle_time: Duration,
    connect_timeout: Duration,
    members: RefCell<HashMap<SocketAddr, Member>>,
    next: RefCell<HashMap<u16, usize>>,
}

impl Pool {
    pub fn new(
        max_idle_per_member: usize,
        max_idle_time: Duration,
        connect_timeout: Duration,
    ) -> Pool {
        Pool {
            max_idle_per_member,
            max_idle_time,
            connect_timeout,
            members: RefCell::default(),
            next: RefCell::default(),
        }
    }

    /// An idle connection to a healthy member of `up`, or a new one.
    pub async fn acquire(&self, up: UpstreamId, members: &[SocketAddr]) -> io::Result<Upstream> {
        if members.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "upstream has no members",
            ));
        }
        let start = {
            let mut next = self.next.borrow_mut();
            let n = next.entry(up.0).or_insert(0);
            let s = *n;
            *n = n.wrapping_add(1);
            s
        };
        let now = Instant::now();
        let mut last_err = None;
        // Members in backoff are skipped; if every member is in backoff, all
        // are tried anyway rather than failing without a single attempt.
        let all_down = members.iter().all(|&a| self.down(a, now));
        for i in 0..members.len() {
            let addr = members[(start + i) % members.len()];
            if !all_down && self.down(addr, now) {
                continue;
            }
            if let Some(stream) = self.take_idle(addr, now) {
                return Ok(Upstream {
                    stream,
                    reused: true,
                    member: addr,
                });
            }
            match self.connect(addr).await {
                Ok(u) => return Ok(u),
                Err(e) => last_err = Some(e),
            }
        }
        Err(last_err.unwrap_or_else(|| io::Error::other("no upstream member available")))
    }

    /// A new connection to `addr`, bypassing the idle list (used to retry a
    /// request whose pooled connection turned out to be stale).
    pub async fn connect(&self, addr: SocketAddr) -> io::Result<Upstream> {
        match timeout(self.connect_timeout, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => {
                let _ = stream.set_nodelay(true);
                self.mark_up(addr);
                Ok(Upstream {
                    stream,
                    reused: false,
                    member: addr,
                })
            }
            Ok(Err(e)) => {
                self.mark_down(addr);
                Err(e)
            }
            Err(_) => {
                self.mark_down(addr);
                Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "upstream connect timed out",
                ))
            }
        }
    }

    /// Return a connection that finished an exchange cleanly.
    pub fn release(&self, up: Upstream) {
        let mut members = self.members.borrow_mut();
        let m = members.entry(up.member).or_default();
        if m.idle.len() < self.max_idle_per_member {
            m.idle.push((up.stream, Instant::now()));
        }
    }

    /// Drop state for members no longer in the configuration.
    pub fn prune(&self, live: &Snapshot) {
        self.members
            .borrow_mut()
            .retain(|addr, _| live.upstreams().iter().any(|u| u.addrs.contains(addr)));
    }

    pub fn idle_count(&self, addr: SocketAddr) -> usize {
        self.members.borrow().get(&addr).map_or(0, |m| m.idle.len())
    }

    pub fn is_down(&self, addr: SocketAddr) -> bool {
        self.down(addr, Instant::now())
    }

    fn down(&self, addr: SocketAddr, now: Instant) -> bool {
        self.members
            .borrow()
            .get(&addr)
            .and_then(|m| m.down_until)
            .is_some_and(|t| t > now)
    }

    fn take_idle(&self, addr: SocketAddr, now: Instant) -> Option<TcpStream> {
        let mut members = self.members.borrow_mut();
        let m = members.get_mut(&addr)?;
        while let Some((stream, since)) = m.idle.pop() {
            if now.duration_since(since) >= self.max_idle_time {
                // Expired: everything older is expired too.
                m.idle.clear();
                break;
            }
            if usable(&stream) {
                return Some(stream);
            }
        }
        None
    }

    fn mark_up(&self, addr: SocketAddr) {
        let mut members = self.members.borrow_mut();
        let m = members.entry(addr).or_default();
        m.down_until = None;
        m.backoff = Duration::ZERO;
    }

    fn mark_down(&self, addr: SocketAddr) {
        let mut members = self.members.borrow_mut();
        let m = members.entry(addr).or_default();
        m.backoff = if m.backoff.is_zero() {
            BACKOFF_MIN
        } else {
            (m.backoff * 2).min(BACKOFF_MAX)
        };
        m.down_until = Some(Instant::now() + m.backoff);
    }
}

/// An idle connection is reusable only if nothing is waiting on it: EOF means
/// the origin closed it while idle (reusing it would fail the request, and a
/// POST cannot be retried), and stray bytes are an overrun of the previous
/// response that would be read as the next one's. One non-blocking peek.
fn usable(stream: &TcpStream) -> bool {
    use rustix::net::{RecvFlags, recv};
    let mut b = [0u8; 1];
    matches!(
        recv(stream, &mut b, RecvFlags::PEEK | RecvFlags::DONTWAIT),
        Err(rustix::io::Errno::AGAIN)
    )
}
