//! Unix socket setup and timeout transitions for compiler handoff.

use super::PREPARE_TIMEOUT;
use crate::prelude::*;
use anyhow::Result;
use interprocess::local_socket::traits::StreamCommon as _;
use std::io::{Read, Write};
use std::path::Path;

pub(super) struct Connection {
    inner: crate::SyncStream,
}

#[cfg(unix)]
impl std::os::fd::AsFd for Connection {
    fn as_fd(&self) -> std::os::fd::BorrowedFd<'_> {
        let crate::SyncStream::UdSocket(socket) = &self.inner;
        socket.inner().as_fd()
    }
}

impl Connection {
    pub(super) fn connect(socket: &Path) -> Result<Self> {
        let inner = crate::SyncStream::connect(crate::socket_name(socket)?)?;
        crate::require_self_peer(inner.peer_creds()?.euid())?;
        inner.set_recv_timeout(Some(PREPARE_TIMEOUT))?;
        inner.set_send_timeout(Some(PREPARE_TIMEOUT))?;
        Ok(Self { inner })
    }

    pub(super) fn commit_written(&self) -> Result<()> {
        clear_deadline_result(self.inner.set_recv_timeout(None), cfg!(target_os = "macos"))?;
        Ok(())
    }
}

/// macOS refuses socket options once the peer has closed both directions.
/// Reads then return the buffered reply or EOF at once, so the setup deadline
/// can no longer cut a compile short and the reply decides the outcome.
fn clear_deadline_result(result: std::io::Result<()>, macos: bool) -> std::io::Result<()> {
    match result {
        Err(error) if macos && error.raw_os_error() == Some(libc::EINVAL) => Ok(()),
        result => result,
    }
}

impl Read for &Connection {
    fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
        (&self.inner).read(bytes)
    }
}

impl Write for &Connection {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        (&self.inner).write(bytes)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        (&self.inner).flush()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::AsRawFd;

    fn timeout(connection: &Connection, option: libc::c_int) -> std::time::Duration {
        let crate::SyncStream::UdSocket(socket) = &connection.inner;
        let mut value: libc::timeval = unsafe { std::mem::zeroed() };
        let mut length = std::mem::size_of_val(&value) as libc::socklen_t;
        assert_eq!(
            unsafe {
                libc::getsockopt(
                    socket.inner().as_raw_fd(),
                    libc::SOL_SOCKET,
                    option,
                    (&mut value as *mut libc::timeval).cast(),
                    &mut length,
                )
            },
            0
        );
        assert!(value.tv_sec >= 0 && value.tv_usec >= 0);
        std::time::Duration::from_secs(value.tv_sec as u64)
            + std::time::Duration::from_micros(value.tv_usec as u64)
    }

    #[test]
    fn commit_removes_the_setup_read_deadline_for_long_compiler_runs() {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let path = root.path().join("control");
        let _listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
        let connection = Connection::connect(&path).unwrap();
        assert_eq!(
            timeout(&connection, libc::SO_RCVTIMEO),
            std::time::Duration::from_secs(5)
        );
        connection.commit_written().unwrap();
        assert_eq!(
            timeout(&connection, libc::SO_RCVTIMEO),
            std::time::Duration::ZERO
        );
        assert_eq!(
            timeout(&connection, libc::SO_SNDTIMEO),
            std::time::Duration::from_secs(5)
        );
    }

    #[test]
    fn commit_after_the_daemon_closed_still_reads_its_last_reply() {
        let root = tempfile::tempdir_in("/tmp").unwrap();
        let path = root.path().join("control");
        let listener = std::os::unix::net::UnixListener::bind(&path).unwrap();
        let connection = Connection::connect(&path).unwrap();
        let (mut daemon, _) = listener.accept().unwrap();
        daemon.write_all(b"handed back\n").unwrap();
        drop(daemon);
        connection.commit_written().unwrap();
        let mut reply = String::new();
        (&connection).read_to_string(&mut reply).unwrap();
        assert_eq!(reply, "handed back\n");
    }

    #[test]
    fn only_a_macos_closed_peer_error_is_tolerated() {
        let einval = || Err(std::io::Error::from_raw_os_error(libc::EINVAL));
        assert!(clear_deadline_result(einval(), true).is_ok());
        assert!(clear_deadline_result(einval(), false).is_err());
        let epipe = Err(std::io::Error::from_raw_os_error(libc::EPIPE));
        assert!(clear_deadline_result(epipe, true).is_err());
        assert!(clear_deadline_result(Ok(()), false).is_ok());
    }
}
