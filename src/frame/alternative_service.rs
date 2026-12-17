use super::constants::ORIGIN_LENGTH_SIZE;
use crate::frame::{self, Error, Head, Kind, StreamId};

use bytes::{BufMut, Bytes};

#[derive(Clone, Eq, PartialEq)]
pub struct AlternativeService {
  stream_id: StreamId,
  origin: Bytes,
  value: Bytes,
}

impl std::fmt::Debug for AlternativeService {
  fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    formatter
      .debug_struct("AlternativeService")
      .field("stream_id", &self.stream_id)
      .field("origin_length", &self.origin.len())
      .field("value_length", &self.value.len())
      .finish()
  }
}

impl AlternativeService {
  pub fn stream_id(&self) -> StreamId {
    self.stream_id
  }

  pub fn origin(&self) -> &[u8] {
    &self.origin
  }

  pub fn value(&self) -> &[u8] {
    &self.value
  }

  #[cfg(feature = "unstable")]
  pub fn new(
    stream_id: StreamId,
    origin: Bytes,
    value: Bytes,
  ) -> AlternativeService {
    AlternativeService {
      stream_id,
      origin,
      value,
    }
  }

  pub fn load(head: Head, payload: Bytes) -> Result<AlternativeService, Error> {
    let Some(origin_length) = payload.get(..ORIGIN_LENGTH_SIZE) else {
      return Err(Error::BadFrameSize);
    };
    let origin_end = ORIGIN_LENGTH_SIZE
      + usize::from(u16::from_be_bytes([origin_length[0], origin_length[1]]));

    if origin_end > payload.len() {
      return Err(Error::BadFrameSize);
    }

    Ok(AlternativeService {
      stream_id: head.stream_id(),
      origin: payload.slice(ORIGIN_LENGTH_SIZE..origin_end),
      value: payload.slice(origin_end..),
    })
  }

  pub(crate) fn encode_with_limit<B: BufMut>(
    &self,
    destination: &mut B,
    maximum: usize,
  ) -> Result<(), Error> {
    let origin_length =
      u16::try_from(self.origin.len()).map_err(|_| Error::BadFrameSize)?;
    let payload_length =
      ORIGIN_LENGTH_SIZE + usize::from(origin_length) + self.value.len();
    if payload_length > maximum.min(frame::MAX_MAX_FRAME_SIZE as usize) {
      return Err(Error::BadFrameSize);
    }
    let head = Head::new(Kind::AlternativeService, 0, self.stream_id);
    head.encode(payload_length, destination);
    destination.put_u16(origin_length);
    destination.put_slice(&self.origin);
    destination.put_slice(&self.value);
    Ok(())
  }

  #[cfg(feature = "unstable")]
  pub fn encode<B: BufMut>(&self, destination: &mut B) -> Result<(), Error> {
    self.encode_with_limit(destination, frame::MAX_MAX_FRAME_SIZE as usize)
  }
}

impl<B> From<AlternativeService> for frame::Frame<B> {
  fn from(service: AlternativeService) -> Self {
    frame::Frame::AlternativeService(service)
  }
}
