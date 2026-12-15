use anyhow::{anyhow, Result};
use bytes::Bytes;
use futures::stream::{SplitSink, SplitStream};
use futures::{SinkExt, StreamExt};
use serde::{de::DeserializeOwned, Serialize};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::codec::{Framed, LengthDelimitedCodec};

/// Maximum message frame size (16 MB)
pub const MAX_FRAME_LENGTH: usize = 16 * 1024 * 1024;

/// Bi-directional length-delimited framed stream for typed messages
pub struct FramedStream<S> {
    inner: Framed<S, LengthDelimitedCodec>,
}

impl<S: AsyncRead + AsyncWrite + Unpin> FramedStream<S> {
    pub fn new(stream: S) -> Self {
        let codec = LengthDelimitedCodec::builder()
            .length_field_length(4)
            .max_frame_length(MAX_FRAME_LENGTH)
            .new_codec();
        Self {
            inner: Framed::new(stream, codec),
        }
    }

    /// Serialize and send a typed message
    pub async fn send<M: Serialize>(&mut self, msg: &M) -> Result<()> {
        let bytes = bincode::serialize(msg)
            .map_err(|e| anyhow!("Failed to serialize message: {}", e))?;
        self.inner
            .send(Bytes::from(bytes))
            .await
            .map_err(|e| anyhow!("Failed to send framed message: {}", e))?;
        Ok(())
    }

    /// Receive and deserialize a typed message
    pub async fn recv<M: DeserializeOwned>(&mut self) -> Result<Option<M>> {
        match self.inner.next().await {
            Some(Ok(bytes)) => {
                let msg = bincode::deserialize::<M>(&bytes)
                    .map_err(|e| anyhow!("Failed to deserialize message: {}", e))?;
                Ok(Some(msg))
            }
            Some(Err(e)) => Err(anyhow!("Framed decode error: {}", e)),
            None => Ok(None),
        }
    }

    /// Consume the framed stream and return the raw underlying stream
    pub fn into_inner(self) -> S {
        self.inner.into_inner()
    }

    /// Consume the framed stream and return the raw stream along with any buffered unread bytes
    pub fn into_parts(self) -> (S, bytes::BytesMut) {
        let parts = self.inner.into_parts();
        (parts.io, parts.read_buf)
    }

    /// Split stream into write and read halves for concurrent duplex processing
    pub fn split(
        self,
    ) -> (
        FramedWriter<SplitSink<Framed<S, LengthDelimitedCodec>, Bytes>>,
        FramedReader<SplitStream<Framed<S, LengthDelimitedCodec>>>,
    ) {
        let (sink, stream) = self.inner.split();
        (FramedWriter { sink }, FramedReader { stream })
    }
}

/// Send half of a split framed stream
pub struct FramedWriter<W> {
    sink: W,
}

impl<W: futures::Sink<Bytes, Error = std::io::Error> + Unpin> FramedWriter<W> {
    pub async fn send<M: Serialize>(&mut self, msg: &M) -> Result<()> {
        let bytes = bincode::serialize(msg)
            .map_err(|e| anyhow!("Failed to serialize message: {}", e))?;
        self.sink
            .send(Bytes::from(bytes))
            .await
            .map_err(|e| anyhow!("Failed to send message: {}", e))?;
        Ok(())
    }
}

/// Receive half of a split framed stream
pub struct FramedReader<R> {
    stream: R,
}

impl<R: futures::Stream<Item = std::result::Result<bytes::BytesMut, std::io::Error>> + Unpin>
    FramedReader<R>
{
    pub async fn recv<M: DeserializeOwned>(&mut self) -> Result<Option<M>> {
        match self.stream.next().await {
            Some(Ok(bytes)) => {
                let msg = bincode::deserialize::<M>(&bytes)
                    .map_err(|e| anyhow!("Failed to deserialize message: {}", e))?;
                Ok(Some(msg))
            }
            Some(Err(e)) => Err(anyhow!("Framed read error: {}", e)),
            None => Ok(None),
        }
    }
}
