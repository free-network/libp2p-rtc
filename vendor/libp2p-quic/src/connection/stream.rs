// Copyright 2022 Protocol Labs.
//
// Permission is hereby granted, free of charge, to any person obtaining a
// copy of this software and associated documentation files (the "Software"),
// to deal in the Software without restriction, including without limitation
// the rights to use, copy, modify, merge, publish, distribute, sublicense,
// and/or sell copies of the Software, and to permit persons to whom the
// Software is furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
// OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
// DEALINGS IN THE SOFTWARE.

use std::{
    io::{self},
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

use futures::{AsyncRead, AsyncWrite};

/// A stream's quinn halves, shared with its [`super::Connection`]: when libp2p drops the
/// connection it takes them (libp2p-rtc, PATCHED.md), so a stream held on to doesn't keep the
/// connection, and the endpoint's UDP socket, alive.
pub(super) type Parts = Arc<Mutex<Option<(quinn::SendStream, quinn::RecvStream)>>>;

/// A single stream on a connection
pub struct Stream {
    parts: Parts,
    /// Whether the stream is closed or not
    close_result: Option<Result<(), io::ErrorKind>>,
    /// Whether reading reached the peer's end of the stream (it finished sending).
    read_eof: bool,
}

impl Stream {
    pub(super) fn new(send: quinn::SendStream, recv: quinn::RecvStream) -> Self {
        Self {
            parts: Arc::new(Mutex::new(Some((send, recv)))),
            close_result: None,
            read_eof: false,
        }
    }

    pub(super) fn parts(&self) -> std::sync::Weak<Mutex<Option<(quinn::SendStream, quinn::RecvStream)>>> {
        Arc::downgrade(&self.parts)
    }

    /// Runs `f` on the halves, or fails once the connection is gone.
    fn with<T>(&self, f: impl FnOnce(&mut quinn::SendStream, &mut quinn::RecvStream) -> Poll<io::Result<T>>) -> Poll<io::Result<T>> {
        match self.parts.lock().unwrap().as_mut() {
            Some((send, recv)) => f(send, recv),
            None => Poll::Ready(Err(io::Error::new(io::ErrorKind::ConnectionAborted, "the connection is closed"))),
        }
    }
}

// Patched for libp2p-rtc (PATCHED.md): like yamux, a stream dropped before it was closed is
// reset, so the peer reads an error instead of a clean end of what it got; quinn would finish
// it. But, also like yamux, not once the peer has finished sending: then the exchange is over
// for it except for reading our side, so we finish ours. A QUIC reset drops what the peer
// hasn't read yet, and a request-response peer that half-closed is reading our answer.
impl Drop for Stream {
    fn drop(&mut self) {
        if self.close_result.is_none()
            && let Some((send, _)) = self.parts.lock().unwrap().as_mut()
        {
            let _ = if self.read_eof { send.finish() } else { send.reset(quinn::VarInt::from_u32(0)) };
        }
    }
}

impl AsyncRead for Stream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        if let Some(close_result) = self.close_result
            && close_result.is_err()
        {
            return Poll::Ready(Ok(0));
        }
        let read = self.with(|_, recv| Pin::new(recv).poll_read(cx, buf));
        if matches!(read, Poll::Ready(Ok(0))) && !buf.is_empty() {
            self.read_eof = true;
        }
        read
    }
}

impl AsyncWrite for Stream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.with(|send, _| Pin::new(send).poll_write(cx, buf).map_err(Into::into))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context) -> Poll<io::Result<()>> {
        self.with(|send, _| Pin::new(send).poll_flush(cx))
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<io::Result<()>> {
        if let Some(close_result) = self.close_result {
            // For some reason poll_close needs to be 'fuse'able
            return Poll::Ready(close_result.map_err(Into::into));
        }
        let close_result = futures::ready!(self.with(|send, _| Pin::new(send).poll_close(cx)));
        self.close_result = Some(close_result.as_ref().map_err(|e| e.kind()).copied());
        Poll::Ready(close_result)
    }
}
