//! The connection's two halves, for its reader and writer tasks (SE2600).
//!
//! `tokio::io::split` puts both halves behind one mutex, held for the
//! whole of each `poll_read` and `poll_write`: the reader's `recvfrom`
//! waited for the writer's `sendto` (tens of microseconds on loopback) and
//! the other way round, with the waiting worker thread asleep on the
//! mutex. Every session sharing the socket queued behind it. A plaintext
//! TCP stream is split into tokio's owned halves instead, which need no
//! lock: a read and a write run at once. TLS and handed-over streams keep
//! `tokio::io::split`, as their read and write share state.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};

use crate::frontend::MaybeTls;

/// The read half.
#[derive(Debug)]
pub(super) enum ReadHalf {
    /// Plaintext TCP: no lock.
    Plain(OwnedReadHalf),
    /// TLS or a handed-over stream, behind `tokio::io::split`'s lock.
    Shared(tokio::io::ReadHalf<MaybeTls<TcpStream>>),
}

/// The write half.
#[derive(Debug)]
pub(super) enum WriteHalf {
    /// Plaintext TCP: no lock.
    Plain(OwnedWriteHalf),
    /// TLS or a handed-over stream, behind `tokio::io::split`'s lock.
    Shared(tokio::io::WriteHalf<MaybeTls<TcpStream>>),
}

/// Splits `stream` into halves a read and a write can use at once.
pub(super) fn split(stream: MaybeTls<TcpStream>) -> (ReadHalf, WriteHalf) {
    match stream {
        MaybeTls::Plain(s) => {
            let (r, w) = s.into_split();
            (ReadHalf::Plain(r), WriteHalf::Plain(w))
        }
        other => {
            let (r, w) = tokio::io::split(other);
            (ReadHalf::Shared(r), WriteHalf::Shared(w))
        }
    }
}

/// The stream again, from the halves `split` made of it; `None` when they
/// are halves of different streams.
pub(super) fn unsplit(rd: ReadHalf, wr: WriteHalf) -> Option<MaybeTls<TcpStream>> {
    match (rd, wr) {
        (ReadHalf::Plain(r), WriteHalf::Plain(w)) => r.reunite(w).ok().map(MaybeTls::Plain),
        (ReadHalf::Shared(r), WriteHalf::Shared(w)) if r.is_pair_of(&w) => Some(r.unsplit(w)),
        _ => None,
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

    async fn pair() -> (TcpStream, TcpStream) {
        let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(l.local_addr().unwrap()).await.unwrap();
        let (server, _) = l.accept().await.unwrap();
        (server, client)
    }

    /// SE2600: a plaintext stream's halves are tokio's owned halves (no
    /// lock shared by a read and a write), carry bytes both ways, and make
    /// the stream again for a hand-off.
    #[tokio::test]
    async fn a_plain_stream_splits_without_a_lock_and_comes_back_whole() {
        let (server, mut client) = pair().await;
        let (mut rd, mut wr) = split(MaybeTls::Plain(server));
        assert!(matches!(rd, ReadHalf::Plain(_)), "{rd:?}");
        assert!(matches!(wr, WriteHalf::Plain(_)), "{wr:?}");
        // A read waiting on the socket and a write at the same time.
        let read = tokio::spawn(async move {
            let mut b = [0u8; 5];
            rd.read_exact(&mut b).await.unwrap();
            (rd, b)
        });
        wr.write_all(b"from server").await.unwrap();
        wr.flush().await.unwrap();
        let mut got = [0u8; 11];
        client.read_exact(&mut got).await.unwrap();
        assert_eq!(&got, b"from server");
        client.write_all(b"hello").await.unwrap();
        let (rd, b) = read.await.unwrap();
        assert_eq!(&b, b"hello");
        let Some(MaybeTls::Plain(mut s)) = unsplit(rd, wr) else {
            panic!("not whole again");
        };
        s.write_all(b"!").await.unwrap();
        let mut one = [0u8; 1];
        client.read_exact(&mut one).await.unwrap();
        assert_eq!(&one, b"!");
    }

    /// Halves of two different streams don't make a stream.
    #[tokio::test]
    async fn halves_of_two_streams_stay_apart() {
        let (a, _ca) = pair().await;
        let (b, _cb) = pair().await;
        let (ra, _wa) = split(MaybeTls::Plain(a));
        let (_rb, wb) = split(MaybeTls::Plain(b));
        assert!(unsplit(ra, wb).is_none());
    }
}
