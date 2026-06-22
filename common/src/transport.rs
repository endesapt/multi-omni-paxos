use bincode::Options;
use bytes::{Buf, BufMut, BytesMut};
use serde::{Deserialize, Serialize};
use std::io;
use std::marker::PhantomData;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio_util::codec::{Decoder, Encoder, Framed, FramedRead, FramedWrite};

const LENGTH_FIELD: usize = 4;

pub fn bincode() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .allow_trailing_bytes()
}

/// Length-delimited bincode codec for arbitrary serializable types.
pub struct BincodeCodec<T> {
    _marker: PhantomData<T>,
}

impl<T> Default for BincodeCodec<T> {
    fn default() -> Self {
        Self {
            _marker: PhantomData,
        }
    }
}

impl<T: for<'de> Deserialize<'de> + Serialize> Decoder for BincodeCodec<T> {
    type Item = T;
    type Error = io::Error;

    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        if src.len() < LENGTH_FIELD {
            return Ok(None);
        }
        let len = u32::from_be_bytes([src[0], src[1], src[2], src[3]]) as usize;
        if src.len() < LENGTH_FIELD + len {
            src.reserve(LENGTH_FIELD + len - src.len());
            return Ok(None);
        }
        src.advance(LENGTH_FIELD);
        let payload = src.split_to(len);
        let item = bincode()
            .deserialize(&payload)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        Ok(Some(item))
    }
}

impl<T: Serialize> Encoder<T> for BincodeCodec<T> {
    type Error = io::Error;

    fn encode(&mut self, item: T, dst: &mut BytesMut) -> Result<(), Self::Error> {
        let payload = bincode()
            .serialize(&item)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        dst.reserve(LENGTH_FIELD + payload.len());
        dst.put_u32(payload.len() as u32);
        dst.put_slice(&payload);
        Ok(())
    }
}

pub type FramedBincode<T, IO> = Framed<IO, BincodeCodec<T>>;
pub type FramedBincodeRead<T, R> = FramedRead<R, BincodeCodec<T>>;
pub type FramedBincodeWrite<T, W> = FramedWrite<W, BincodeCodec<T>>;

/// Wrap a byte stream into length-delimited bincode frames (bidirectional).
pub fn framed_bincode<T, IO>(io: IO) -> FramedBincode<T, IO>
where
    IO: AsyncRead + AsyncWrite,
    T: for<'de> Deserialize<'de> + Serialize,
{
    Framed::new(io, BincodeCodec::<T>::default())
}

/// Wrap an async reader into length-delimited bincode frames.
pub fn framed_bincode_read<T, R>(read: R) -> FramedBincodeRead<T, R>
where
    R: AsyncRead,
    T: for<'de> Deserialize<'de> + Serialize,
{
    FramedRead::new(read, BincodeCodec::<T>::default())
}

/// Wrap an async writer into length-delimited bincode frames.
pub fn framed_bincode_write<T, W>(write: W) -> FramedBincodeWrite<T, W>
where
    W: AsyncWrite,
    T: Serialize,
{
    FramedWrite::new(write, BincodeCodec::<T>::default())
}
