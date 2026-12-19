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
macro_rules! limited_write_buf {
    ($self:expr) => {{
        let limit =
            ($self.max_frame_size() + frame::HEADER_LEN).min(CHROMIUM_MAX_CONTROL_FRAME_SEND_SIZE);
        $self.buf.get_mut().limit(limit)
    }};
}

#[derive(Debug)]
pub struct FramedWrite<T, B> {
    /// Upstream `AsyncWrite`
    inner: T,
    final_flush_done: bool,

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

/// Initialize the connection with this amount of write buffer.
///
/// The minimum MAX_FRAME_SIZE is 16kb, so always be able to send a HEADERS
/// frame that big.
const DEFAULT_BUFFER_CAPACITY: usize = 16 * 1_024;

const MINIMUM_BUFFER_CAPACITY: usize = 1024 + frame::HEADER_LEN;

const MAXIMUM_RETAINED_BUFFER_CAPACITY: usize = 4 * DEFAULT_BUFFER_CAPACITY;

const CHROMIUM_MAX_CONTROL_FRAME_SEND_SIZE: usize = 16 * 1_024 - 1;

// TODO: Make generic
impl<T, B> FramedWrite<T, B>
where
    T: AsyncWrite + Unpin,
    B: Buf,
{
    pub fn new(inner: T) -> FramedWrite<T, B> {
        FramedWrite {
            inner,
            final_flush_done: false,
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
        if !self.encoder.has_capacity() {
            // Try flushing
            ready!(self.flush(cx))?;

            if !self.encoder.has_capacity() {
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
        self.encoder.buffer(item)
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

        while !self.encoder.is_empty() {
            let start = self.encoder.buf.position() as usize;
            let end = self.encoder.read_write_end();
            let n =
                ready!(Pin::new(&mut self.inner)
                    .poll_write(cx, &self.encoder.buf.get_ref()[start..end]))?;
            self.encoder.buf.advance(n);
            self.encoder.release_written();
            if n == 0 {
                // No progress is possible; retrying would busy-loop.
                tracing::trace!("write returned zero, but non-zero bytes remaining");
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
        }

        self.encoder.unset_frame();

        tracing::trace!("flushing buffer");
        // Flush the upstream
        ready!(Pin::new(&mut self.inner).poll_flush(cx))?;

        Poll::Ready(Ok(()))
    }

    /// Close the codec
    pub fn shutdown(&mut self, cx: &mut Context) -> Poll<io::Result<()>> {
        if !self.final_flush_done {
            ready!(self.flush(cx))?;
            self.final_flush_done = true;
        }
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

impl<B> Encoder<B>
where
    B: Buf,
{
    fn read_write_end(&self) -> usize {
        let position = self.buf.position() as usize;

        self.write_ends
            .iter()
            .copied()
            .find(|end| *end > position)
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

    fn buffer_continuations(&mut self, mut next: Option<frame::Continuation>) {
        while let Some(continuation) = next {
            let mut buf = limited_write_buf!(self);

            next = continuation.encode(&mut buf);
        }
    }

    fn buffer(&mut self, item: Frame<B>) -> Result<(), UserError> {
        // Ensure that we have enough capacity to accept the write.
        assert!(self.has_capacity());
        let _span = tracing::trace_span!("FramedWrite::buffer", frame = ?item);

        tracing::debug!(frame = ?item, "send");

        match item {
            Frame::Data(mut v) => {
                // Ensure that the payload is not greater than the max frame.
                let len = v.payload().remaining();

                if len > self.max_frame_size() {
                    return Err(PayloadTooBig);
                }

                v.encode_chunk(self.buf.get_mut());

                // The chunk has been fully encoded, so there is no need to
                // keep it around
                assert_eq!(v.payload().remaining(), 0, "chunk not fully encoded");

                // Save off the last frame...
                self.last_data_frame = Some(v);
            }
            Frame::Headers(v) => {
                let mut buf = limited_write_buf!(self);
                let continuation = v.encode(&mut self.hpack, &mut buf);

                self.buffer_continuations(continuation);
            }
            Frame::PushPromise(v) => {
                let mut buf = limited_write_buf!(self);
                let continuation = v.encode(&mut self.hpack, &mut buf);

                self.buffer_continuations(continuation);
            }
            Frame::Settings(v) => {
                v.encode(self.buf.get_mut());
                tracing::trace!(rem = self.buf.remaining(), "encoded settings");
            }
            Frame::GoAway(v) => {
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
                v.encode(self.buf.get_mut());
            }
        }

        self.end_write();

        Ok(())
    }

    fn has_capacity(&self) -> bool {
        DEFAULT_BUFFER_CAPACITY.saturating_sub(self.buf.get_ref().len()) >= MINIMUM_BUFFER_CAPACITY
    }

    fn is_empty(&self) -> bool {
        !self.buf.has_remaining()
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
    fn a_buffer_grown_past_the_retained_capacity_is_released_after_a_flush() {
        let mut framed = FramedWrite::<Vec<u8>, Bytes>::new(Vec::new());
        let waker = Waker::from(Arc::new(IdleWaker));
        let mut context = Context::from_waker(&waker);

        framed.buffer_bytes(&[0; 2 * MAXIMUM_RETAINED_BUFFER_CAPACITY]);

        assert!(framed.flush(&mut context).is_ready());
        assert_eq!(framed.inner.len(), 2 * MAXIMUM_RETAINED_BUFFER_CAPACITY);
        assert!(framed.encoder.buf.get_ref().capacity() <= MAXIMUM_RETAINED_BUFFER_CAPACITY);
    }
}
