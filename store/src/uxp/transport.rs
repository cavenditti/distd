//! Adapter for one authenticated UXP request stream, after HELLO/ATTACH.
//! TLS, session establishment and capability parsing belong to the caller.
use super::{wire, Error, Service};
use std::io;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    mms: usize,
) -> io::Result<Option<Vec<u8>>> {
    let mut first = [0u8; 1];
    if reader.read(&mut first).await? == 0 {
        return Ok(None);
    }
    let width = 1usize << (first[0] >> 6);
    let mut value = u64::from(first[0] & 63);
    let mut rest = [0u8; 7];
    reader.read_exact(&mut rest[..width - 1]).await?;
    for byte in &rest[..width - 1] {
        value = (value << 8) | u64::from(*byte);
    }
    if value == 0 || value > mms as u64 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "UXP physical frame exceeds mms",
        ));
    }
    let mut bytes = vec![0; value as usize];
    reader.read_exact(&mut bytes).await?;
    Ok(Some(bytes))
}
async fn write_frame<W: AsyncWrite + Unpin>(writer: &mut W, bytes: &[u8]) -> io::Result<()> {
    let len = bytes.len() as u64;
    if len < 64 {
        writer.write_all(&[len as u8]).await?;
    } else if len < 16384 {
        writer
            .write_all(&((len as u16) | 0x4000).to_be_bytes())
            .await?;
    } else {
        writer
            .write_all(&((len as u32) | 0x80000000).to_be_bytes())
            .await?;
    }
    writer.write_all(bytes).await?;
    writer.flush().await
}
async fn error<W: AsyncWrite + Unpin>(writer: &mut W, error: Error) -> io::Result<()> {
    write_frame(writer, &error.response().encode()).await?;
    writer.shutdown().await
}

/// Serve one request stream with bounded frames and blocking storage off the
/// async executor. Dropping this future cancels the current upload. The Service
/// retains only completed uploads until the namespace layer commits/discards.
pub async fn serve<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
    service: Service,
    mms: usize,
    mut reader: R,
    mut writer: W,
) -> io::Result<()> {
    let mut exchange = service.exchange(mms).map_err(io::Error::other)?;
    loop {
        let Some(frame) = read_frame(&mut reader, mms).await? else {
            let (next, result) = tokio::task::spawn_blocking(move || {
                let result = exchange.finish();
                (exchange, result)
            })
            .await
            .map_err(io::Error::other)?;
            drop(next);
            match result {
                Ok(frames) => {
                    for frame in frames {
                        write_frame(&mut writer, &frame).await?;
                    }
                }
                Err(e) => {
                    error(&mut writer, e).await?;
                    return Err(io::Error::other(e));
                }
            }
            return writer.shutdown().await;
        };
        let (next, result) = tokio::task::spawn_blocking(move || {
            let result = exchange.receive(&frame);
            (exchange, result)
        })
        .await
        .map_err(io::Error::other)?;
        exchange = next;
        match result {
            Ok(frames) => {
                for frame in frames {
                    write_frame(&mut writer, &frame).await?;
                }
            }
            Err(e) => {
                error(&mut writer, e).await?;
                return Err(io::Error::other(e));
            }
        }
        loop {
            let (next, result) = tokio::task::spawn_blocking(move || {
                let result = exchange.next_response();
                (exchange, result)
            })
            .await
            .map_err(io::Error::other)?;
            exchange = next;
            match result {
                Ok(Some(frames)) => {
                    for frame in frames {
                        write_frame(&mut writer, &frame).await?;
                    }
                }
                Ok(None) => break,
                Err(e) => {
                    error(&mut writer, e).await?;
                    return Err(io::Error::other(e));
                }
            }
        }
        if exchange.terminal {
            return writer.shutdown().await;
        }
    }
}

/// Encode a request with the same bounded continuation and QUIC framing rules.
pub async fn write_message<W: AsyncWrite + Unpin>(
    writer: &mut W,
    value: &wire::Value,
    mms: usize,
) -> io::Result<()> {
    for frame in wire::fragment(value, mms, false).map_err(io::Error::other)? {
        write_frame(writer, &frame).await?;
    }
    Ok(())
}
pub async fn read_message<R: AsyncRead + Unpin>(
    reader: &mut R,
    mms: usize,
) -> io::Result<Option<wire::Value>> {
    let mut assembler = wire::Assembler::default();
    while let Some(frame) = read_frame(reader, mms).await? {
        if let Some(value) = assembler
            .push(&frame, mms, true)
            .map_err(io::Error::other)?
        {
            return Ok(Some(value));
        }
    }
    if assembler.incomplete() {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "truncated STORE message",
        ));
    }
    Ok(None)
}
