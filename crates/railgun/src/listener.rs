//! `SO_REUSEPORT` listeners: one per worker, all on the same port, so the
//! kernel distributes connections and no userspace lock is involved.

use std::io;
use std::net::SocketAddr;

use socket2::{Domain, Protocol, Socket, Type};

/// Bind a listener that can share `addr` with others in its reuseport group.
///
/// Left blocking: compio's `TcpListener::from_std` switches it to nonblocking
/// itself when it runs on the polling driver, and io_uring wants it as is.
pub fn bind_reuseport(addr: SocketAddr, backlog: i32) -> io::Result<std::net::TcpListener> {
    let socket = Socket::new(Domain::for_address(addr), Type::STREAM, Some(Protocol::TCP))?;
    socket.set_reuse_address(true)?;
    socket.set_reuse_port(true)?;
    socket.set_tcp_nodelay(true)?;
    socket.bind(&addr.into())?;
    socket.listen(backlog)?;
    Ok(socket.into())
}
