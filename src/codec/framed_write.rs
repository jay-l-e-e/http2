use super::constants::{
  DEFAULT_BUFFER_CAPACITY, MAXIMUM_RETAINED_BUFFER_CAPACITY,
  MAX_HEADER_FRAGMENT_SIZE, MINIMUM_BUFFER_CAPACITY,
};
use super::UploadFlush;
use crate::codec::UserError;
use crate::codec::UserError::*;
use crate::frame::{self, Frame, FrameSize};
use crate::{hpack, tracing};

use bytes::{Buf, BufMut, BytesMut};
use std::collections::VecDeque;
use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use std::io::{self, Cursor};

// A macro to get around a method needing to borrow &mut self
macro_rules! encode_joined_headers {
  ($writer:expr, $frame:expr) => {{
    $frame.encode_joined(
      &mut $writer.hpack,
      $writer.buf.get_mut(),
      MAX_HEADER_FRAGMENT_SIZE,
    );
  }};
}

#[derive(Debug)]
pub struct FramedWrite<T, B> {
  /// Upstream `AsyncWrite`
  inner: T,
  is_final_flush_done: bool,
  pub(super) upload_flush: UploadFlush,
  preface_end: u64,

  encoder: Encoder<B>,
}

#[derive(Debug)]
struct Encoder<B> {
  /// HPACK encoder
  hpack: hpack::Encoder,

  /// Write buffer
  ///
  /// TODO: Should this be a ring buffer?
  buf: Cursor<BytesMut>,

  /// Last data frame
  last_data_frame: Option<frame::Data<B>>,

  /// Max frame size, this is specified by the peer
  max_frame_size: FrameSize,

  write_ends: VecDeque<usize>,

  is_joined_write_open: bool,
}

// TODO: Make generic
impl<T, B> FramedWrite<T, B>
where
  T: AsyncWrite + Unpin,
  B: Buf,
{
  pub fn new(inner: T) -> FramedWrite<T, B> {
    FramedWrite {
      inner,
      is_final_flush_done: false,
      upload_flush: UploadFlush::Idle,
      preface_end: 0,
      encoder: Encoder {
        hpack: hpack::Encoder::default(),
        buf: Cursor::new(BytesMut::with_capacity(DEFAULT_BUFFER_CAPACITY)),
        last_data_frame: None,
        max_frame_size: frame::DEFAULT_MAX_FRAME_SIZE,
        write_ends: VecDeque::new(),
        is_joined_write_open: false,
      },
    }
  }

  /// Returns `Ready` when `send` is able to accept a frame
  ///
  /// Calling this function may result in the current contents of the buffer
  /// to be flushed to `T`.
  pub fn poll_ready(&mut self, cx: &mut Context) -> Poll<io::Result<()>> {
    if !self.encoder.check_capacity() {
      // Try flushing
      ready!(self.flush(cx))?;

      if !self.encoder.check_capacity() {
        return Poll::Pending;
      }
    }

    Poll::Ready(Ok(()))
  }

  /// Buffer a frame.
  ///
  /// `poll_ready` must be called first to ensure that a frame may be
  /// accepted.
  pub fn buffer(&mut self, item: Frame<B>) -> Result<(), UserError> {
    let is_preface =
      self.encoder.is_joined_write_open && matches!(item, Frame::Settings(_));
    self.encoder.buffer(item, self.inner.is_write_vectored())?;
    if is_preface {
      self.preface_end = self.encoder.buf.get_ref().len() as u64;
    }
    Ok(())
  }

  pub(super) fn check_preface_written(&self) -> bool {
    self.preface_end > 0 && self.encoder.buf.position() >= self.preface_end
  }

  pub(super) fn check_buffered_preface(&self) -> bool {
    self.preface_end > 0 && self.encoder.check_empty()
  }

  pub(crate) fn open_joined_write(&mut self) {
    self.encoder.is_joined_write_open = true;
  }

  pub(crate) fn close_joined_write(&mut self) {
    if self.encoder.is_joined_write_open {
      self.encoder.is_joined_write_open = false;
      self.encoder.end_write();
    }
  }

  pub(crate) fn buffer_bytes(&mut self, bytes: &[u8]) {
    self.encoder.buf.get_mut().put_slice(bytes);
    self.encoder.end_write();
  }

  /// Flush buffered data to the wire
  pub fn flush(&mut self, cx: &mut Context) -> Poll<io::Result<()>> {
    let _span = tracing::trace_span!("FramedWrite::flush");

    while !self.encoder.check_empty() {
      let start = self.encoder.buf.position() as usize;
      let end = self.encoder.read_write_end();
      let bytes = self.encoder.buf.get_ref();
      let pending = &bytes[start..end];
      let written = match self.encoder.last_data_frame.as_mut() {
        Some(frame)
          if end == bytes.len() && frame.payload().has_remaining() =>
        {
          let data = frame.payload_mut();
          let output = Pin::new(&mut self.inner);
          let written = if output.is_write_vectored() {
            let mut slices = [io::IoSlice::new(&[]); 64];
            let offset = usize::from(!pending.is_empty());
            if offset != 0 {
              slices[0] = io::IoSlice::new(pending);
            }
            let count = data.chunks_vectored(&mut slices[offset..]);
            ready!(output.poll_write_vectored(cx, &slices[..offset + count]))?
          } else if pending.is_empty() {
            ready!(output.poll_write(cx, data.chunk()))?
          } else {
            ready!(output.poll_write(cx, pending))?
          };
          data.advance(written.saturating_sub(pending.len()));
          written
        }
        _ => ready!(Pin::new(&mut self.inner).poll_write(cx, pending))?,
      };
      self.encoder.buf.advance(written.min(end - start));
      self.encoder.release_written();
      if written == 0 {
        // No progress is possible; retrying would busy-loop.
        tracing::trace!("write returned zero, but non-zero bytes remaining");
        return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
      }
    }

    self.encoder.unset_frame();

    tracing::trace!("flushing buffer");
    // Flush the upstream
    ready!(Pin::new(&mut self.inner).poll_flush(cx))?;
    if let UploadFlush::Pending(id) = self.upload_flush {
      self.upload_flush = UploadFlush::Complete(id);
    }

    Poll::Ready(Ok(()))
  }

  /// Close the codec
  pub fn shutdown(&mut self, cx: &mut Context) -> Poll<io::Result<()>> {
    if !self.is_final_flush_done {
      ready!(self.flush(cx))?;
      self.is_final_flush_done = true;
    }
    Pin::new(&mut self.inner).poll_shutdown(cx)
  }
}

impl<B> Encoder<B>
where
  B: Buf,
{
  fn read_write_end(&self) -> usize {
    self
      .write_ends
      .front()
      .copied()
      .unwrap_or_else(|| self.buf.get_ref().len())
  }

  fn end_write(&mut self) {
    if self.is_joined_write_open {
      return;
    }

    let end = self.buf.get_ref().len();

    if self.write_ends.back() != Some(&end) {
      self.write_ends.push_back(end);
    }
  }

  fn release_written(&mut self) {
    let position = self.buf.position() as usize;

    while matches!(self.write_ends.front(), Some(end) if *end <= position) {
      self.write_ends.pop_front();
    }
  }

  fn unset_frame(&mut self) {
    // Clear internal buffer
    self.buf.set_position(0);
    self.buf.get_mut().clear();
    self.write_ends.clear();

    if self.buf.get_ref().capacity() > MAXIMUM_RETAINED_BUFFER_CAPACITY {
      *self.buf.get_mut() = BytesMut::with_capacity(DEFAULT_BUFFER_CAPACITY);
    }
  }

  fn buffer(
    &mut self,
    item: Frame<B>,
    can_write_vectors: bool,
  ) -> Result<(), UserError> {
    // Ensure that we have enough capacity to accept the write.
    assert!(self.check_capacity());
    let _span = tracing::trace_span!("FramedWrite::buffer", frame = ?item);

    tracing::debug!(frame = ?item, "send");

    match item {
      Frame::Data(mut v) => {
        // Ensure that the payload is not greater than the max frame.
        let len = v.flow_controlled_len();

        if len > self.max_frame_size() {
          return Err(PayloadTooBig);
        }

        let is_over_retained_capacity =
          len > MAXIMUM_RETAINED_BUFFER_CAPACITY - frame::HEADER_LEN;
        if (can_write_vectors || is_over_retained_capacity)
          && !self.is_joined_write_open
          && len >= MINIMUM_BUFFER_CAPACITY
          && len == v.payload().remaining()
        {
          v.head().encode(len, self.buf.get_mut());
        } else {
          v.encode_chunk(self.buf.get_mut());

          // The chunk has been fully encoded, so there is no need to
          // keep it around
          assert_eq!(v.payload().remaining(), 0, "chunk not fully encoded");
        }

        // Save off the last frame...
        self.last_data_frame = Some(v);
      }
      Frame::Headers(v) => {
        encode_joined_headers!(self, v);
      }
      Frame::PushPromise(v) => {
        encode_joined_headers!(self, v);
      }
      Frame::Settings(v) => {
        v.encode(self.buf.get_mut());
        tracing::trace!(rem = self.buf.remaining(), "encoded settings");
      }
      Frame::GoAway(mut v) => {
        v.limit_debug_data(self.max_frame_size());
        v.encode(self.buf.get_mut());
        tracing::trace!(rem = self.buf.remaining(), "encoded go_away");
      }
      Frame::Ping(v) => {
        v.encode(self.buf.get_mut());
        tracing::trace!(rem = self.buf.remaining(), "encoded ping");
      }
      Frame::WindowUpdate(v) => {
        v.encode(self.buf.get_mut());
        tracing::trace!(rem = self.buf.remaining(), "encoded window_update");
      }

      Frame::Priority(v) => {
        v.encode(self.buf.get_mut());
        tracing::trace!("encoded priority; rem={:?}", self.buf.remaining());
      }
      Frame::Reset(v) => {
        v.encode(self.buf.get_mut());
        tracing::trace!(rem = self.buf.remaining(), "encoded reset");
      }
      Frame::AlternativeService(v) => {
        let maximum = self.max_frame_size();
        v.encode_with_limit(self.buf.get_mut(), maximum)
          .map_err(|_| PayloadTooBig)?;
      }
    }

    self.end_write();

    Ok(())
  }

  fn check_data_payload(&self) -> bool {
    matches!(&self.last_data_frame, Some(frame) if frame.payload().has_remaining())
  }

  fn check_capacity(&self) -> bool {
    !self.check_data_payload()
      && DEFAULT_BUFFER_CAPACITY.saturating_sub(self.buf.get_ref().len())
        >= MINIMUM_BUFFER_CAPACITY
  }

  fn check_empty(&self) -> bool {
    !self.buf.has_remaining() && !self.check_data_payload()
  }
}

impl<B> Encoder<B> {
  fn max_frame_size(&self) -> usize {
    self.max_frame_size as usize
  }
}

impl<T, B> FramedWrite<T, B> {
  /// Returns the max frame size that can be sent
  pub fn max_frame_size(&self) -> usize {
    self.encoder.max_frame_size()
  }

  /// Set the peer's max frame size.
  pub fn set_max_frame_size(&mut self, val: usize) {
    assert!(val >= frame::DEFAULT_MAX_FRAME_SIZE as usize);
    assert!(val <= frame::MAX_MAX_FRAME_SIZE as usize);
    self.encoder.max_frame_size = val as FrameSize;
  }

  /// Set the peer's header table size.
  pub fn set_header_table_size(&mut self, val: usize) {
    self.encoder.hpack.update_max_size(val);
  }

  /// Retrieve the last data frame that has been sent
  pub fn take_last_data_frame(&mut self) -> Option<frame::Data<B>> {
    self.encoder.last_data_frame.take()
  }

  pub fn get_mut(&mut self) -> &mut T {
    &mut self.inner
  }
}

impl<T: AsyncRead + Unpin, B> AsyncRead for FramedWrite<T, B> {
  fn poll_read(
    mut self: Pin<&mut Self>,
    cx: &mut Context<'_>,
    buf: &mut ReadBuf,
  ) -> Poll<io::Result<()>> {
    Pin::new(&mut self.inner).poll_read(cx, buf)
  }
}

// We never project the Pin to `B`.
impl<T: Unpin, B> Unpin for FramedWrite<T, B> {}

#[cfg(feature = "unstable")]
mod unstable {
  use super::*;

  impl<T, B> FramedWrite<T, B> {
    pub fn get_ref(&self) -> &T {
      &self.inner
    }
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use bytes::Bytes;
  use std::sync::Arc;
  use std::task::{Wake, Waker};

  struct IdleWaker;

  impl Wake for IdleWaker {
    fn wake(self: Arc<Self>) {}
  }

  #[test]
  fn go_away_debug_data_fits_the_peer_limit() {
    let mut writer = FramedWrite::<Vec<u8>, Bytes>::new(Vec::new());
    let maximum = writer.max_frame_size();
    let frame = frame::GoAway::with_debug_data(
      frame::StreamId::zero(),
      frame::Reason::NO_ERROR,
      Bytes::from(vec![1; maximum]),
    );

    writer.buffer(frame.into()).unwrap();
    assert_eq!(writer.encoder.buf.remaining(), maximum + 9);
  }

  #[test]
  fn partial_vector_writes_preserve_the_payload_and_frame_boundaries() {
    #[derive(Default)]
    struct Output(Vec<u8>, bool);
    impl AsyncWrite for Output {
      fn is_write_vectored(&self) -> bool {
        self.1
      }
      fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        parts: &[io::IoSlice<'_>],
      ) -> Poll<io::Result<usize>> {
        let start = self.0.len();
        for part in parts {
          let remaining = 7 - (self.0.len() - start);
          self.0.extend_from_slice(&part[..part.len().min(remaining)]);
        }
        Poll::Ready(Ok(self.0.len() - start))
      }
      fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        data: &[u8],
      ) -> Poll<io::Result<usize>> {
        let size = data.len().min(11);
        self.0.extend_from_slice(&data[..size]);
        Poll::Ready(Ok(size))
      }
      fn poll_flush(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
      ) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
      }
      fn poll_shutdown(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
      ) -> Poll<io::Result<()>> {
        self.poll_flush(cx)
      }
    }
    for (can_write_vectors, size) in [(true, 4096), (false, 65_537)] {
      let mut writer = FramedWrite::new(Output(Vec::new(), can_write_vectors));
      writer.set_max_frame_size(size.max(16_384));
      writer.buffer_bytes(&[9; 13]);
      let body = Bytes::from((0..=255).cycle().take(size).collect::<Vec<u8>>());
      let frame = frame::Data::new(frame::StreamId::from(1), body.clone());
      writer.buffer(frame.into()).unwrap();
      assert_eq!(writer.encoder.buf.remaining(), 13 + frame::HEADER_LEN);
      let waker = Waker::from(Arc::new(IdleWaker));
      assert!(matches!(
        writer.flush(&mut Context::from_waker(&waker)),
        Poll::Ready(Ok(()))
      ));
      assert_eq!(&writer.inner.0[..13], &[9; 13]);
      assert_eq!(&writer.inner.0[13..16], &(size as u32).to_be_bytes()[1..]);
      assert_eq!(&writer.inner.0[16..22], &[0, 0, 0, 0, 0, 1]);
      assert_eq!(&writer.inner.0[22..], body.as_ref());
      assert!(writer.take_last_data_frame().unwrap().payload().is_empty());
    }
  }

  #[test]
  fn a_full_data_frame_can_reuse_its_buffer() {
    let mut framed = FramedWrite::<Vec<u8>, Bytes>::new(Vec::new());
    let waker = Waker::from(Arc::new(IdleWaker));
    let mut context = Context::from_waker(&waker);
    let size = 4 * DEFAULT_BUFFER_CAPACITY;
    framed.set_max_frame_size(size);
    let frame =
      frame::Data::new(frame::StreamId::from(1), Bytes::from(vec![1; size]));
    framed.encoder.buffer(frame.into(), false).unwrap();
    assert!(framed.flush(&mut context).is_ready());
    assert!(
      framed.encoder.buf.get_ref().capacity() >= size + frame::HEADER_LEN
    );
  }

  #[test]
  fn a_buffer_grown_past_the_retained_capacity_is_released_after_a_flush() {
    let mut framed = FramedWrite::<Vec<u8>, Bytes>::new(Vec::new());
    let waker = Waker::from(Arc::new(IdleWaker));
    let mut context = Context::from_waker(&waker);

    framed.buffer_bytes(&[0; 2 * MAXIMUM_RETAINED_BUFFER_CAPACITY]);

    assert!(framed.flush(&mut context).is_ready());
    assert_eq!(framed.inner.len(), 2 * MAXIMUM_RETAINED_BUFFER_CAPACITY);
    assert!(
      framed.encoder.buf.get_ref().capacity()
        <= MAXIMUM_RETAINED_BUFFER_CAPACITY
    );
  }
}
