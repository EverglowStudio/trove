use std::{
    io,
    os::fd::OwnedFd,
    pin::Pin,
    task::{Context, Poll, ready},
};

use nix::fcntl::{FcntlArg, OFlag, fcntl};
use serde::{Serialize, de::DeserializeOwned};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf, unix::AsyncFd};

use super::Error;

/// Cancellable pipe I/O on the reactor; never starts Tokio's blocking stdin task.
pub struct Pipe(AsyncFd<OwnedFd>);

impl Pipe {
    pub fn new(fd: OwnedFd) -> Result<Self, Error> {
        let flags = fcntl(&fd, FcntlArg::F_GETFL).map_err(|_| Error::Disconnected)?;
        fcntl(
            &fd,
            FcntlArg::F_SETFL(OFlag::from_bits_truncate(flags) | OFlag::O_NONBLOCK),
        )
        .map_err(|_| Error::Disconnected)?;
        #[allow(deprecated)]
        AsyncFd::new(fd).map(Self).map_err(|_| Error::Disconnected)
    }
}

impl AsyncRead for Pipe {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buffer.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        loop {
            let mut ready = ready!(self.0.poll_read_ready(cx))?;
            match ready.try_io(|fd| {
                nix::unistd::read(fd.get_ref(), buffer.initialize_unfilled())
                    .map_err(io::Error::from)
            }) {
                Ok(Ok(count)) => {
                    buffer.advance(count);
                    return Poll::Ready(Ok(()));
                }
                Ok(Err(error)) if error.kind() == io::ErrorKind::Interrupted => continue,
                Ok(Err(error)) => return Poll::Ready(Err(error)),
                Err(_) => continue,
            }
        }
    }
}

impl AsyncWrite for Pipe {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buffer: &[u8],
    ) -> Poll<io::Result<usize>> {
        loop {
            let mut ready = ready!(self.0.poll_write_ready(cx))?;
            match ready
                .try_io(|fd| nix::unistd::write(fd.get_ref(), buffer).map_err(io::Error::from))
            {
                Ok(Err(error)) if error.kind() == io::ErrorKind::Interrupted => continue,
                Ok(result) => return Poll::Ready(result),
                Err(_) => continue,
            }
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

pub(super) async fn read<R: AsyncRead + Unpin, T: DeserializeOwned>(
    reader: &mut R,
    limit: usize,
) -> Result<Option<T>, Error> {
    Ok(read_with_size(reader, limit).await?.map(|(value, _)| value))
}

/// Retain the received byte count for operation-specific control-frame limits,
/// including JSON whitespace, on the shared capture/control native pipe.
pub(super) async fn read_with_size<R: AsyncRead + Unpin, T: DeserializeOwned>(
    reader: &mut R,
    limit: usize,
) -> Result<Option<(T, usize)>, Error> {
    let mut prefix = [0_u8; 4];
    // Only EOF before the first length byte is a clean transport EOF.
    if reader
        .read(&mut prefix[..1])
        .await
        .map_err(|_| Error::Disconnected)?
        == 0
    {
        return Ok(None);
    }
    reader
        .read_exact(&mut prefix[1..])
        .await
        .map_err(|_| Error::Protocol)?;
    let length = u32::from_ne_bytes(prefix) as usize;
    if length == 0 || length > limit {
        return Err(Error::Protocol);
    }
    let mut bytes = vec![0; length];
    reader
        .read_exact(&mut bytes)
        .await
        .map_err(|_| Error::Protocol)?;
    serde_json::from_slice(&bytes)
        .map(|value| Some((value, length)))
        .map_err(|_| Error::Protocol)
}

pub(super) async fn write<W: AsyncWrite + Unpin, T: Serialize>(
    writer: &mut W,
    value: &T,
    limit: usize,
) -> Result<(), Error> {
    let bytes = serde_json::to_vec(value).map_err(|_| Error::Protocol)?;
    if bytes.is_empty() || bytes.len() > limit {
        return Err(Error::Protocol);
    }
    let length = u32::try_from(bytes.len()).map_err(|_| Error::Protocol)?;
    writer
        .write_all(&length.to_ne_bytes())
        .await
        .map_err(|_| Error::Disconnected)?;
    writer
        .write_all(&bytes)
        .await
        .map_err(|_| Error::Disconnected)?;
    writer.flush().await.map_err(|_| Error::Disconnected)
}
