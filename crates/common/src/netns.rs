//! Reaching a pod from outside its network namespace.
//!
//! On rootless Podman a pod's address lives in a network namespace that Podman
//! made inside its own user namespace, and nothing on the host routes to it. A
//! socket belongs to the network namespace it was created in, so [`connect`]
//! has a forked child join the pod's user and network namespaces, create the
//! socket there and hand it back over a socket pair; the caller then connects
//! it as usual. Joining a user namespace needs a single-threaded process, which
//! is why this forks instead of moving one thread.

use rustix::fd::{AsFd, OwnedFd};
use rustix::net::{
    recvmsg, sendmsg, socket_with, AddressFamily, RecvAncillaryBuffer, RecvAncillaryMessage,
    RecvFlags, SendAncillaryBuffer, SendAncillaryMessage, SendFlags, SocketFlags, SocketType,
};
use rustix::process::{waitpid, Pid, WaitOptions};
use rustix::thread::{move_into_link_name_space, LinkNameSpaceType};
use std::fs::{self, File};
use std::io::{self, IoSlice, IoSliceMut};
use std::mem::MaybeUninit;
use std::net::SocketAddr;
use std::os::unix::fs::MetadataExt;
use std::os::unix::net::UnixStream;
use std::time::Duration;
use tokio::net::{TcpSocket, TcpStream};

/// Connect to `addr` as seen from the network namespace of process `pid`.
///
/// A process in our own user namespace (rootful Docker, a node that runs its
/// containers itself) or one we cannot see is not entered: its addresses are
/// routable from here, or there is nothing to enter, so `addr` is dialled
/// directly.
pub async fn connect(
    pid: Option<i64>,
    addr: SocketAddr,
    timeout: Duration,
) -> io::Result<TcpStream> {
    let socket = match pid.filter(|&pid| in_another_user_namespace(pid)) {
        Some(pid) => {
            let pid = i32::try_from(pid).map_err(io::Error::other)?;
            let fd = tokio::task::spawn_blocking(move || socket_in(pid, addr.is_ipv4()))
                .await
                .map_err(io::Error::other)??;
            let stream = std::net::TcpStream::from(fd);
            stream.set_nonblocking(true)?;
            TcpSocket::from_std_stream(stream)
        }
        None if addr.is_ipv4() => TcpSocket::new_v4()?,
        None => TcpSocket::new_v6()?,
    };
    tokio::time::timeout(timeout, socket.connect(addr))
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                format!("connecting to {addr} timed out"),
            )
        })?
}

/// An address on our loopback that leads to `addr` as seen from the network
/// namespace of process `pid`, for clients that dial by address themselves
/// (an HTTP or gRPC client). It is `addr` itself when [`connect`] would dial
/// it directly; otherwise the connection is made now and a loopback port
/// relays one client onto it. A relay nobody uses closes after `timeout`.
pub async fn reachable(
    pid: Option<i64>,
    addr: SocketAddr,
    timeout: Duration,
) -> io::Result<SocketAddr> {
    if !pid.is_some_and(in_another_user_namespace) {
        return Ok(addr);
    }
    let mut upstream = connect(pid, addr, timeout).await?;
    let listener = tokio::net::TcpListener::bind((std::net::Ipv4Addr::LOCALHOST, 0)).await?;
    let relay = listener.local_addr()?;
    tokio::spawn(async move {
        if let Ok(Ok((mut client, _))) = tokio::time::timeout(timeout, listener.accept()).await {
            let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
        }
    });
    Ok(relay)
}

/// Whether process `pid` runs in a user namespace other than ours.
fn in_another_user_namespace(pid: i64) -> bool {
    if pid <= 0 {
        return false;
    }
    let (Ok(ours), Ok(theirs)) = (
        fs::metadata("/proc/self/ns/user"),
        fs::metadata(format!("/proc/{pid}/ns/user")),
    ) else {
        return false;
    };
    (ours.dev(), ours.ino()) != (theirs.dev(), theirs.ino())
}

/// A TCP socket created in the user and network namespaces of process `pid`.
fn socket_in(pid: i32, ipv4: bool) -> io::Result<OwnedFd> {
    let user = File::open(format!("/proc/{pid}/ns/user"))?;
    let net = File::open(format!("/proc/{pid}/ns/net"))?;
    let (ours, theirs) = UnixStream::pair()?;
    let family = if ipv4 {
        AddressFamily::INET
    } else {
        AddressFamily::INET6
    };
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];

    // SAFETY: the child only makes system calls on memory prepared above and
    // leaves through `_exit`: it never allocates, takes a lock or unwinds, so
    // the other threads of this process that fork left behind cannot matter.
    let child = unsafe { libc::fork() };
    if child < 0 {
        return Err(io::Error::last_os_error());
    }
    if child == 0 {
        let code = match make_and_send(&user, &net, family, &theirs, &mut space) {
            Ok(()) => 0,
            Err(errno) => errno.raw_os_error(),
        };
        // SAFETY: see above.
        unsafe { libc::_exit(code) }
    }
    drop(theirs);

    let received = receive(&ours);
    let status = waitpid(Pid::from_raw(child), WaitOptions::empty())?;
    match (
        received,
        status.and_then(|(_, status)| status.exit_status()),
    ) {
        (Ok(Some(fd)), _) => Ok(fd),
        (Err(err), _) => Err(err.into()),
        (Ok(None), Some(code)) if code != 0 => Err(io::Error::new(
            io::Error::from_raw_os_error(code).kind(),
            format!(
                "cannot open a socket in the network namespace of process {pid}: {}",
                io::Error::from_raw_os_error(code)
            ),
        )),
        (Ok(None), _) => Err(io::Error::other(format!(
            "the helper for the network namespace of process {pid} sent no socket"
        ))),
    }
}

/// The forked child's half: enter the namespaces, create the socket, send it.
fn make_and_send(
    user: &File,
    net: &File,
    family: AddressFamily,
    to: &UnixStream,
    space: &mut [MaybeUninit<u8>],
) -> rustix::io::Result<()> {
    move_into_link_name_space(user.as_fd(), Some(LinkNameSpaceType::User))?;
    move_into_link_name_space(net.as_fd(), Some(LinkNameSpaceType::Network))?;
    let socket = socket_with(family, SocketType::STREAM, SocketFlags::CLOEXEC, None)?;
    let fds = [socket.as_fd()];
    let mut control = SendAncillaryBuffer::new(space);
    control.push(SendAncillaryMessage::ScmRights(&fds));
    sendmsg(to, &[IoSlice::new(b"s")], &mut control, SendFlags::empty())?;
    Ok(())
}

/// The socket the child sent, or `None` when it closed its end without one.
fn receive(from: &UnixStream) -> rustix::io::Result<Option<OwnedFd>> {
    let mut space = [MaybeUninit::uninit(); rustix::cmsg_space!(ScmRights(1))];
    let mut control = RecvAncillaryBuffer::new(&mut space);
    let mut byte = [0u8; 1];
    recvmsg(
        from,
        &mut [IoSliceMut::new(&mut byte)],
        &mut control,
        RecvFlags::CMSG_CLOEXEC,
    )?;
    let fd = control.drain().find_map(|message| match message {
        RecvAncillaryMessage::ScmRights(mut fds) => fds.next(),
        _ => None,
    });
    Ok(fd)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::process::{Command, Stdio};

    #[tokio::test]
    async fn a_process_in_our_own_namespaces_is_dialled_directly() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let own = Some(i64::from(std::process::id()));
        connect(own, addr, Duration::from_secs(5)).await.unwrap();
        connect(None, addr, Duration::from_secs(5)).await.unwrap();
    }

    #[tokio::test]
    async fn a_process_in_another_user_namespace_is_dialled_from_its_network() {
        // A process with its own user and network namespace, as a rootless
        // Podman container has. Its loopback is down and has no listener, so a
        // connection that reaches our listener did not go through it.
        let Ok(mut child) = Command::new("unshare")
            .args(["--user", "--map-root-user", "--net", "sleep", "30"])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        else {
            eprintln!("no unshare: skipping");
            return;
        };
        let pid = i64::from(child.id());
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while !in_another_user_namespace(pid) {
            if std::time::Instant::now() > deadline || child.try_wait().unwrap().is_some() {
                let _ = child.kill();
                eprintln!("cannot make a user namespace here: skipping");
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let result = connect(Some(pid), addr, Duration::from_secs(5)).await;
        let _ = child.kill();
        let _ = child.wait();
        // Entering worked, and the namespace's loopback is down.
        let err = result.expect_err("the connection reached the host's listener");
        assert_eq!(err.raw_os_error(), Some(libc::ENETUNREACH), "{err}");
    }

    #[tokio::test]
    async fn a_relay_reaches_a_server_inside_another_network() {
        use tokio::io::AsyncReadExt;

        // A server on the loopback of its own network namespace, which the
        // host's loopback cannot reach.
        let server = "import socket; s = socket.socket(); \
                      s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); \
                      s.bind(('127.0.0.1', 7357)); s.listen(); \
                      c, _ = s.accept(); c.sendall(b'from inside'); c.close()";
        let Ok(mut child) = Command::new("unshare")
            .args(["--user", "--map-root-user", "--net", "sh", "-c"])
            .arg(format!("ip link set lo up && exec python3 -c \"{server}\""))
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        else {
            eprintln!("no unshare: skipping");
            return;
        };
        let pid = Some(i64::from(child.id()));
        let inside: SocketAddr = "127.0.0.1:7357".parse().unwrap();
        let timeout = Duration::from_secs(5);

        let deadline = std::time::Instant::now() + timeout;
        let relay = loop {
            match reachable(pid, inside, timeout).await {
                Ok(relay) if relay != inside => break relay,
                _ if std::time::Instant::now() > deadline
                    || child.try_wait().unwrap().is_some() =>
                {
                    let _ = child.kill();
                    eprintln!("cannot run a server in a network namespace here: skipping");
                    return;
                }
                _ => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        };
        let mut client = TcpStream::connect(relay).await.unwrap();
        let mut greeting = String::new();
        client.read_to_string(&mut greeting).await.unwrap();
        let _ = child.kill();
        let _ = child.wait();
        assert_eq!(greeting, "from inside");
    }

    #[tokio::test]
    async fn an_address_we_can_route_to_needs_no_relay() {
        let addr: SocketAddr = "10.1.2.3:80".parse().unwrap();
        let own = Some(i64::from(std::process::id()));
        let timeout = Duration::from_secs(1);
        assert_eq!(reachable(own, addr, timeout).await.unwrap(), addr);
        assert_eq!(reachable(None, addr, timeout).await.unwrap(), addr);
    }
}
