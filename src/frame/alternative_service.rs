use crate::frame::{self, Error, Head, Kind, StreamId};

use bytes::{BufMut, Bytes};

const ORIGIN_LENGTH_SIZE: usize = 2;

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct AlternativeService {
    stream_id: StreamId,
    origin: Bytes,
    value: Bytes,
}

impl AlternativeService {
    #[cfg(feature = "unstable")]
    pub fn new(stream_id: StreamId, origin: Bytes, value: Bytes) -> AlternativeService {
        AlternativeService {
            stream_id,
            origin,
            value,
        }
    }

    pub fn stream_id(&self) -> StreamId {
        self.stream_id
    }

    pub fn origin(&self) -> &[u8] {
        &self.origin
    }

    pub fn value(&self) -> &[u8] {
        &self.value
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

    pub fn encode<B: BufMut>(&self, dst: &mut B) {
        let head = Head::new(Kind::AlternativeService, 0, self.stream_id);
        let origin_length = u16::try_from(self.origin.len()).unwrap_or(u16::MAX);

        head.encode(
            ORIGIN_LENGTH_SIZE + usize::from(origin_length) + self.value.len(),
            dst,
        );
        dst.put_u16(origin_length);
        dst.put_slice(&self.origin[..usize::from(origin_length)]);
        dst.put_slice(&self.value);
    }
}

impl<B> From<AlternativeService> for frame::Frame<B> {
    fn from(src: AlternativeService) -> Self {
        frame::Frame::AlternativeService(src)
    }
}
