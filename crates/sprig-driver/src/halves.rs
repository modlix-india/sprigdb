//! A connection's stream and its two halves, for the reader and writer
//! tasks (SE2601).
//!
//! `tokio::io::split` puts both halves behind one mutex, held for the
//! whole of each `poll_read` and `poll_write`. The reader's `recvfrom` then
//! waits for the writer's `sendto`, and the other way round, with the
//! waiting worker thread asleep on the mutex. On a socket shared by many
//! sessions, every request queues behind it. A plaintext TCP stream is
//! split into tokio's owned halves instead, which need no lock, so a read
//! and a write run at once. A TLS stream keeps `tokio::io::split`, because
//! its read and write share the TLS state.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use crate::connection::Io;

/// A logged-in connection's stream.
pub(crate) enum Stream {
    /// Plaintext TCP.
    Plain(TcpStream),
    /// TLS.
    Tls(Box<dyn Io>),
}

/// The read half.
pub(crate) enum ReadHalf {
    /// Plaintext TCP: no lock.
    Plain(OwnedReadHalf),
    /// TLS, behind `tokio::io::split`'s lock.
    Shared(tokio::io::ReadHalf<Box<dyn Io>>),
}

/// The write half.
pub(crate) enum WriteHalf {
    /// Plaintext TCP: no lock.
    Plain(OwnedWriteHalf),
    /// TLS, behind `tokio::io::split`'s lock.
    Shared(tokio::io::WriteHalf<Box<dyn Io>>),
}

impl Stream {
    /// Splits the stream into halves a read and a write can use at once.
    pub(crate) fn split(self) -> (ReadHalf, WriteHalf) {
        match self {
            Self::Plain(s) => {
                let (r, w) = s.into_split();
                (ReadHalf::Plain(r), WriteHalf::Plain(w))
            }
            Self::Tls(s) => {
                let (r, w) = tokio::io::split(s);
                (ReadHalf::Shared(r), WriteHalf::Shared(w))
            }
        }
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_read(cx, buf),
            Self::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_write(cx, buf),
            Self::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_flush(cx),
            Self::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(s) => Pin::new(s).poll_shutdown(cx),
            Self::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

impl AsyncRead for ReadHalf {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(r) => Pin::new(r).poll_read(cx, buf),
            Self::Shared(r) => Pin::new(r).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for WriteHalf {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match self.get_mut() {
            Self::Plain(w) => Pin::new(w).poll_write(cx, buf),
            Self::Shared(w) => Pin::new(w).poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(w) => Pin::new(w).poll_flush(cx),
            Self::Shared(w) => Pin::new(w).poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match self.get_mut() {
            Self::Plain(w) => Pin::new(w).poll_shutdown(cx),
            Self::Shared(w) => Pin::new(w).poll_shutdown(cx),
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::*;

    /// SE2601: a plaintext stream splits into tokio's owned halves (no lock
    /// shared by a read and a write), and they carry bytes both ways while
    /// a read waits.
    #[tokio::test]
    async fn a_plain_stream_splits_without_a_lock() {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let tcp = TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
        let (mut server, _) = l.accept().await.unwrap();
        let (mut rd, mut wr) = Stream::Plain(tcp).split();
        assert!(matches!(rd, ReadHalf::Plain(_)));
        assert!(matches!(wr, WriteHalf::Plain(_)));
        let read = tokio::spawn(async move {
            let mut b = [0u8; 4];
            rd.read_exact(&mut b).await.unwrap();
            b
        });
        wr.write_all(b"ping").await.unwrap();
        wr.flush().await.unwrap();
        let mut got = [0u8; 4];
        server.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"ping");
        server.write_all(b"pong").await.unwrap();
        assert_eq!(&read.await.unwrap(), b"pong");
    }
}
