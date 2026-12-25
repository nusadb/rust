//! The sync byte transport under a [`Connection`](crate::Connection): a plaintext TCP socket or, with
//! the `tls` feature, a rustls TLS 1.3 stream. Both implement `Read + Write`, so the framing codec is
//! oblivious to which is in use.

pub(crate) mod tls;

use std::io::{Error as IoError, ErrorKind, Read, Result as IoResult, Write};
use std::net::TcpStream;
use std::time::Instant;

/// A connection's underlying byte stream, and the moment its reads and writes must end by, if any.
pub(crate) struct Transport {
    stream: Stream,
    deadline: Option<Instant>,
}

enum Stream {
    /// Plaintext TCP.
    Plain(TcpStream),
    /// TLS 1.3 over TCP (feature `tls`).
    #[cfg(feature = "tls")]
    Tls(Box<rustls::StreamOwned<rustls::ClientConnection, TcpStream>>),
}

impl Transport {
    /// A plaintext transport.
    pub(crate) fn plain(tcp: TcpStream) -> Self {
        Self {
            stream: Stream::Plain(tcp),
            deadline: None,
        }
    }

    /// A TLS transport; the handshake runs on its first read or write.
    #[cfg(feature = "tls")]
    pub(crate) fn tls(stream: rustls::StreamOwned<rustls::ClientConnection, TcpStream>) -> Self {
        Self {
            stream: Stream::Tls(Box::new(stream)),
            deadline: None,
        }
    }

    /// The underlying TCP socket, used to set a read timeout for the notification poll path
    /// (`poll_notification`). For TLS it is the socket beneath the rustls stream.
    pub(crate) fn tcp(&self) -> &TcpStream {
        match &self.stream {
            Stream::Plain(s) => s,
            #[cfg(feature = "tls")]
            Stream::Tls(s) => &s.sock,
        }
    }

    /// Make every read and write (the TLS handshake included) fail with
    /// [`ErrorKind::TimedOut`] once `deadline` has passed, however the bytes trickle in. `None`
    /// lifts the limit and clears the socket timeouts the deadline set.
    pub(crate) fn set_deadline(&mut self, deadline: Option<Instant>) -> IoResult<()> {
        let had = std::mem::replace(&mut self.deadline, deadline);
        if deadline.is_none() && had.is_some() {
            self.tcp().set_read_timeout(None)?;
            self.tcp().set_write_timeout(None)?;
        }
        Ok(())
    }

    /// Run one read or write on the stream. With a deadline the socket waits no longer than what
    /// is left of it (both directions, since a TLS read can write and a TLS write can read), and
    /// a socket timeout is retried until the deadline has passed, so the call fails with
    /// [`ErrorKind::TimedOut`] then and not before, whatever the platform reports.
    fn io<T>(&mut self, mut op: impl FnMut(&mut Stream) -> IoResult<T>) -> IoResult<T> {
        let Some(deadline) = self.deadline else {
            return op(&mut self.stream);
        };
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(IoError::new(ErrorKind::TimedOut, "deadline passed"));
            }
            self.tcp().set_read_timeout(Some(left))?;
            self.tcp().set_write_timeout(Some(left))?;
            match op(&mut self.stream) {
                Err(e) if matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut) => {}
                done => return done,
            }
        }
    }
}

impl Read for Transport {
    fn read(&mut self, buf: &mut [u8]) -> IoResult<usize> {
        self.io(|stream| match stream {
            Stream::Plain(s) => s.read(buf),
            #[cfg(feature = "tls")]
            Stream::Tls(s) => s.read(buf),
        })
    }
}

impl Write for Transport {
    fn write(&mut self, buf: &[u8]) -> IoResult<usize> {
        self.io(|stream| match stream {
            Stream::Plain(s) => s.write(buf),
            #[cfg(feature = "tls")]
            Stream::Tls(s) => s.write(buf),
        })
    }

    fn flush(&mut self) -> IoResult<()> {
        self.io(|stream| match stream {
            Stream::Plain(s) => s.flush(),
            #[cfg(feature = "tls")]
            Stream::Tls(s) => s.flush(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;
    use std::time::Duration;

    fn pair() -> (Transport, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (server, _) = listener.accept().unwrap();
        (Transport::plain(client), server)
    }

    #[test]
    fn a_read_ends_at_the_deadline() {
        let (mut transport, _server) = pair();
        let started = Instant::now();
        transport
            .set_deadline(Some(started + Duration::from_millis(200)))
            .unwrap();
        let err = transport.read(&mut [0_u8; 8]).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        let took = started.elapsed();
        assert!(took >= Duration::from_millis(200), "{took:?}");
        assert!(took < Duration::from_secs(3), "{took:?}");
    }

    #[test]
    fn bytes_that_trickle_in_do_not_extend_the_deadline() {
        let (mut transport, mut server) = pair();
        std::thread::spawn(move || {
            // One byte every 50 ms: each read gets data long before its own timeout.
            while server.write_all(b"x").is_ok() {
                std::thread::sleep(Duration::from_millis(50));
            }
        });
        let started = Instant::now();
        transport
            .set_deadline(Some(started + Duration::from_millis(300)))
            .unwrap();
        let err = transport.read_exact(&mut [0_u8; 1000]).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        assert!(started.elapsed() < Duration::from_secs(3));
    }

    #[test]
    fn lifting_the_deadline_clears_the_socket_timeouts() {
        let (mut transport, mut server) = pair();
        transport
            .set_deadline(Some(Instant::now() + Duration::from_secs(5)))
            .unwrap();
        server.write_all(b"ab").unwrap();
        let mut buf = [0_u8; 2];
        transport.read_exact(&mut buf).unwrap();
        assert_eq!(&buf, b"ab");
        assert!(transport.tcp().read_timeout().unwrap().is_some());
        transport.set_deadline(None).unwrap();
        assert_eq!(transport.tcp().read_timeout().unwrap(), None);
        assert_eq!(transport.tcp().write_timeout().unwrap(), None);
    }

    #[test]
    fn a_deadline_already_past_fails_at_once() {
        let (mut transport, mut server) = pair();
        server.write_all(b"ab").unwrap();
        transport.set_deadline(Some(Instant::now())).unwrap();
        let err = transport.read(&mut [0_u8; 2]).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
        let err = transport.write(b"x").unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
    }
}
