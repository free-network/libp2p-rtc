//! Channels on app-registered protocols: message channels and raw streams. See PROTOCOL.md.

use std::collections::HashMap;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, StreamExt};
use libp2p::{PeerId, Stream, StreamProtocol};
use tokio::sync::mpsc;

use crate::{lock, Error, Meter, Node, Result, Shared, WeakNode, MAX_MESSAGE};

/// Who gets new inbound streams, per protocol. Once a protocol is registered with libp2p it stays
/// registered: open channels keep working after `unregister` (dropping the `Incoming*` handle).
/// ponytail: peers then get a reset instead of "unsupported protocol"; drop the libp2p
/// registration once no channels are left if that distinction matters.
#[derive(Default)]
pub(crate) struct Protocols(HashMap<StreamProtocol, Sink>);

#[derive(Clone)]
enum Sink {
    Messages(mpsc::Sender<Channel>),
    Raw(mpsc::Sender<RawStream>),
}

impl Sink {
    fn is_closed(&self) -> bool {
        match self {
            Sink::Messages(tx) => tx.is_closed(),
            Sink::Raw(tx) => tx.is_closed(),
        }
    }
}

pub(crate) fn parse_protocol(protocol: &str) -> Result<StreamProtocol> {
    StreamProtocol::try_from_owned(protocol.to_owned()).map_err(|e| Error::BadProtocol(format!("{protocol:?}: {e}")))
}

impl Node {
    /// Accepts message channels that peers open on `protocol` (e.g. `/myapp/chat/1`). Fails with
    /// [`Error::ProtocolTaken`] while another handle accepts it; dropping the handle frees it.
    pub fn accept(&self, protocol: &str) -> Result<IncomingChannels> {
        let (tx, rx) = mpsc::channel(16);
        self.register(protocol, Sink::Messages(tx))?;
        Ok(IncomingChannels { rx })
    }

    /// Like [`Node::accept`], for raw streams: the bytes as they are, e.g. to serve a protocol
    /// other libp2p implementations speak.
    pub fn accept_raw(&self, protocol: &str) -> Result<IncomingStreams> {
        let (tx, rx) = mpsc::channel(16);
        self.register(protocol, Sink::Raw(tx))?;
        Ok(IncomingStreams { rx })
    }

    fn register(&self, protocol: &str, sink: Sink) -> Result<()> {
        let protocol = parse_protocol(protocol)?;
        let mut protocols = lock(&self.protocols);
        match protocols.0.get(&protocol) {
            Some(existing) if !existing.is_closed() => return Err(Error::ProtocolTaken(protocol.to_string())),
            Some(_) => {}
            None => {
                let incoming = self
                    .streams
                    .clone()
                    .accept(protocol.clone())
                    .map_err(|_| Error::ProtocolTaken(protocol.to_string()))?;
                tokio::spawn(accept_loop(self.downgrade(), protocol.clone(), incoming));
            }
        }
        protocols.0.insert(protocol, sink);
        Ok(())
    }

    /// Opens a reliable, ordered message channel on `protocol` to a connected peer.
    pub async fn open_channel(&self, peer: PeerId, protocol: &str) -> Result<Channel> {
        let protocol = parse_protocol(protocol)?;
        let stream = self.open_stream(peer, protocol.clone()).await?;
        Ok(Channel { peer, protocol, stream, meter: self.meter.clone() })
    }

    /// Opens a raw stream on `protocol` to a connected peer.
    pub async fn open_raw(&self, peer: PeerId, protocol: &str) -> Result<RawStream> {
        let stream = self.open_stream(peer, parse_protocol(protocol)?).await?;
        Ok(RawStream { peer, stream, meter: self.meter.clone() })
    }

    pub(crate) async fn open_stream(&self, peer: PeerId, protocol: StreamProtocol) -> Result<Stream> {
        use libp2p_stream::OpenStreamError;
        match self.streams.clone().open_stream(peer, protocol).await {
            Ok(stream) => Ok(stream),
            Err(OpenStreamError::UnsupportedProtocol(p)) => Err(Error::UnsupportedProtocol(p.to_string())),
            Err(e) => Err(Error::OpenChannel(e.to_string())),
        }
    }
}

async fn accept_loop(node: WeakNode, protocol: StreamProtocol, mut incoming: libp2p_stream::IncomingStreams) {
    while let Some((peer, stream)) = incoming.next().await {
        let Some(node) = node.upgrade() else { return };
        let sink = lock(&node.protocols).0.get(&protocol).cloned();
        let meter = node.meter.clone();
        // An unregistered protocol, or an app that dropped its handle: the stream is dropped (reset).
        match sink {
            Some(Sink::Messages(tx)) => {
                let _ = tx.try_send(Channel { peer, protocol: protocol.clone(), stream, meter });
            }
            Some(Sink::Raw(tx)) => {
                let _ = tx.try_send(RawStream { peer, stream, meter });
            }
            None => tracing::debug!(%peer, %protocol, "dropping stream for an unregistered protocol"),
        }
    }
}

/// Message channels peers opened on one protocol.
pub struct IncomingChannels {
    rx: mpsc::Receiver<Channel>,
}

impl IncomingChannels {
    /// Next incoming channel, or `None` once the node has shut down.
    pub async fn next(&mut self) -> Option<Channel> {
        self.rx.recv().await
    }
}

/// Raw streams peers opened on one protocol.
pub struct IncomingStreams {
    rx: mpsc::Receiver<RawStream>,
}

impl IncomingStreams {
    /// Next incoming stream, or `None` once the node has shut down.
    pub async fn next(&mut self) -> Option<RawStream> {
        self.rx.recv().await
    }
}

/// A raw libp2p stream, counted in [`crate::Status::traffic`] and relay receipts.
pub struct RawStream {
    peer: PeerId,
    stream: Stream,
    meter: Shared<Meter>,
}

impl RawStream {
    pub fn peer(&self) -> PeerId {
        self.peer
    }
}

impl AsyncRead for RawStream {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut [u8]) -> Poll<std::io::Result<usize>> {
        let poll = Pin::new(&mut self.stream).poll_read(cx, buf);
        if let Poll::Ready(Ok(n)) = poll {
            lock(&self.meter).record_received(self.peer, n);
        }
        poll
    }
}

impl AsyncWrite for RawStream {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        let poll = Pin::new(&mut self.stream).poll_write(cx, buf);
        if let Poll::Ready(Ok(n)) = poll {
            lock(&self.meter).record(self.peer, n);
        }
        poll
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    /// Half-close: we send nothing more; the peer reads EOF.
    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_close(cx)
    }
}

/// A reliable, ordered message channel to one peer (the counterpart of an `RTCDataChannel`).
pub struct Channel {
    peer: PeerId,
    protocol: StreamProtocol,
    stream: Stream,
    meter: Shared<Meter>,
}

impl Channel {
    pub fn peer(&self) -> PeerId {
        self.peer
    }

    pub fn protocol(&self) -> &str {
        self.protocol.as_ref()
    }

    /// Sends one message; waits while the peer's receive window is full.
    pub async fn send(&mut self, message: &[u8]) -> Result<()> {
        write_frame(&mut self.stream, message, self.peer, &self.meter).await
    }

    /// Next message, or `None` once the peer closed the channel.
    pub async fn recv(&mut self) -> Result<Option<Vec<u8>>> {
        let message = read_frame(&mut self.stream).await?;
        count_received(&self.meter, self.peer, &message);
        Ok(message)
    }

    pub async fn close(mut self) -> Result<()> {
        self.stream.close().await?;
        Ok(())
    }

    /// Separate halves, so one task can receive while another sends.
    pub fn split(self) -> (ChannelReader, ChannelWriter) {
        let (read, write) = self.stream.split();
        let reader = ChannelReader { peer: self.peer, read, meter: self.meter.clone() };
        (reader, ChannelWriter { peer: self.peer, write, meter: self.meter })
    }
}

/// Receiving half of a [`Channel`].
pub struct ChannelReader {
    peer: PeerId,
    read: futures::io::ReadHalf<Stream>,
    meter: Shared<Meter>,
}

impl ChannelReader {
    /// Next message, or `None` once the peer closed the channel.
    pub async fn recv(&mut self) -> Result<Option<Vec<u8>>> {
        let message = read_frame(&mut self.read).await?;
        count_received(&self.meter, self.peer, &message);
        Ok(message)
    }
}

fn count_received(meter: &Shared<Meter>, peer: PeerId, message: &Option<Vec<u8>>) {
    if let Some(message) = message {
        lock(meter).record_received(peer, 4 + message.len());
    }
}

/// Sending half of a [`Channel`].
pub struct ChannelWriter {
    peer: PeerId,
    write: futures::io::WriteHalf<Stream>,
    meter: Shared<Meter>,
}

impl ChannelWriter {
    /// Sends one message; waits while the peer's receive window is full.
    pub async fn send(&mut self, message: &[u8]) -> Result<()> {
        write_frame(&mut self.write, message, self.peer, &self.meter).await
    }

    /// Closes our sending side; the peer's `recv` returns `None`.
    pub async fn close(mut self) -> Result<()> {
        self.write.close().await?;
        Ok(())
    }
}

async fn write_frame(
    stream: &mut (impl AsyncWrite + Unpin),
    message: &[u8],
    peer: PeerId,
    meter: &Shared<Meter>,
) -> Result<()> {
    if message.len() > MAX_MESSAGE {
        return Err(Error::Io(std::io::Error::new(std::io::ErrorKind::InvalidInput, "message too large")));
    }
    stream.write_all(&(message.len() as u32).to_be_bytes()).await?;
    stream.write_all(message).await?;
    stream.flush().await?;
    lock(meter).record(peer, 4 + message.len());
    Ok(())
}

async fn read_frame(stream: &mut (impl AsyncRead + Unpin)) -> Result<Option<Vec<u8>>> {
    let mut len = [0u8; 4];
    match stream.read_exact(&mut len).await {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let len = u32::from_be_bytes(len) as usize;
    if len > MAX_MESSAGE {
        return Err(Error::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, "message too large")));
    }
    let mut message = vec![0u8; len];
    stream.read_exact(&mut message).await?;
    Ok(Some(message))
}
