//! One stream of a connection, as WireWeaver takes it.

use core::fmt;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::io;
use std::sync::Arc;

use iroh::endpoint::{RecvStream, SendStream};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_util::compat::{Compat, TokioAsyncReadCompatExt};

use crate::dial::Dialled;

/// One bidirectional QUIC stream, a futures-io stream. It carries one WireWeaver connection.
///
/// A dialled stream keeps its connection open. An accepted one ends with the connection, which the link holds.
pub type Stream = Compat<LinkStream>;

/// The stream inside a [`Stream`].
pub struct LinkStream {
    send: SendStream,
    recv: RecvStream,
    held: Held,
}

/// What a stream holds for as long as it is open.
enum Held {
    /// The dialled connection, which closes after its last stream.
    Dialled { _connection: Arc<Dialled> },
    /// The stream's place among the open ones of its connection, and the one among those waiting for their opening.
    #[cfg(feature = "accept")]
    Accepted {
        _open: crate::accept::OpenStream,
        opening: Option<tokio::sync::OwnedSemaphorePermit>,
    },
}

impl LinkStream {
    pub(crate) fn dialled(send: SendStream, recv: RecvStream, connection: Arc<Dialled>) -> Stream {
        Self {
            send,
            recv,
            held: Held::Dialled {
                _connection: connection,
            },
        }
        .compat()
    }

    #[cfg(feature = "accept")]
    pub(crate) fn accepted(
        send: SendStream,
        recv: RecvStream,
        open: crate::accept::OpenStream,
        opening: tokio::sync::OwnedSemaphorePermit,
    ) -> Stream {
        Self {
            send,
            recv,
            held: Held::Accepted {
                _open: open,
                opening: Some(opening),
            },
        }
        .compat()
    }

    /// The server answered: the stream no longer waits for its opening.
    fn answered(&mut self) {
        match &mut self.held {
            Held::Dialled { .. } => {}
            #[cfg(feature = "accept")]
            Held::Accepted { opening, .. } => *opening = None,
        }
    }
}

impl fmt::Debug for LinkStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinkStream")
            .field("id", &self.send.id())
            .finish_non_exhaustive()
    }
}

impl AsyncRead for LinkStream {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.recv).poll_read(cx, buf)
    }
}

impl AsyncWrite for LinkStream {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        let written = AsyncWrite::poll_write(Pin::new(&mut self.send), cx, buf);
        if matches!(written, Poll::Ready(Ok(_))) {
            self.answered();
        }
        written
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.send).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.send).poll_shutdown(cx)
    }
}
