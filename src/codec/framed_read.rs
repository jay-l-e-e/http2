use crate::frame::{
  self, Frame, Kind, Reason, DEFAULT_SETTINGS_MAX_HEADER_LIST_SIZE,
};
use crate::frame::{
  DEFAULT_MAX_FRAME_SIZE, DEFAULT_SETTINGS_HEADER_TABLE_SIZE,
  MAX_MAX_FRAME_SIZE,
};
use crate::proto::Error;

use crate::hpack;
use crate::tracing;

use futures_core::Stream;

use bytes::{Buf, BytesMut};

use std::collections::VecDeque;
use std::io;

use std::pin::Pin;
use std::task::{Context, Poll};
use tokio::io::AsyncRead;
use tokio_util::codec::FramedRead as InnerFramedRead;
use tokio_util::codec::{LengthDelimitedCodec, LengthDelimitedCodecError};

#[derive(Debug)]
pub struct FramedRead<T> {
  inner: InnerFramedRead<T, LengthDelimitedCodec>,

  // hpack decoder state
  hpack: hpack::Decoder,

  max_header_list_size: usize,

  max_continuation_frames: usize,

  partial: Option<Partial>,
  should_require_settings: bool,
  initial_frames: VecDeque<BytesMut>,
}

/// Partially loaded headers frame
#[derive(Debug)]
struct Partial {
  /// Empty frame
  frame: Continuable,

  /// Partial header payload
  buf: BytesMut,

  continuation_frames_count: usize,
}

#[derive(Debug)]
enum Continuable {
  Headers(frame::Headers),
  PushPromise(frame::PushPromise),
}

impl<T> FramedRead<T> {
  pub fn new(inner: InnerFramedRead<T, LengthDelimitedCodec>) -> FramedRead<T> {
    let max_header_list_size = DEFAULT_SETTINGS_MAX_HEADER_LIST_SIZE;
    let max_continuation_frames = calc_max_continuation_frames(
      max_header_list_size,
      inner.decoder().max_frame_length(),
    );
    FramedRead {
      inner,
      hpack: hpack::Decoder::new(DEFAULT_SETTINGS_HEADER_TABLE_SIZE),
      max_header_list_size,
      max_continuation_frames,
      partial: None,
      should_require_settings: false,
      initial_frames: VecDeque::new(),
    }
  }

  pub(super) fn require_initial_settings(&mut self) {
    self.should_require_settings = true;
  }

  pub fn get_ref(&self) -> &T {
    self.inner.get_ref()
  }

  pub fn get_mut(&mut self) -> &mut T {
    self.inner.get_mut()
  }

  /// Returns the current max frame size setting
  #[inline]
  pub fn max_frame_size(&self) -> usize {
    self.inner.decoder().max_frame_length()
  }

  /// Updates the max frame size setting.
  ///
  /// Must be within 16,384 and 16,777,215.
  #[inline]
  pub fn set_max_frame_size(&mut self, val: usize) {
    assert!(
      DEFAULT_MAX_FRAME_SIZE as usize <= val
        && val <= MAX_MAX_FRAME_SIZE as usize
    );
    self.inner.decoder_mut().set_max_frame_length(val);
    // Update max CONTINUATION frames too, since its based on this
    self.max_continuation_frames =
      calc_max_continuation_frames(self.max_header_list_size, val);
  }

  /// Update the max header list size setting.
  #[inline]
  pub fn set_max_header_list_size(&mut self, val: usize) {
    self.max_header_list_size = val;
    // Update max CONTINUATION frames too, since its based on this
    self.max_continuation_frames =
      calc_max_continuation_frames(val, self.max_frame_size());
  }

  /// Update the header table size setting.
  #[inline]
  pub fn set_header_table_size(&mut self, val: usize) {
    self.hpack.queue_size_update(val);
  }
}

fn calc_max_continuation_frames(header_max: usize, frame_max: usize) -> usize {
  // At least this many frames needed to use max header list size
  let fragment = frame_max.min(super::constants::MAX_HEADER_FRAGMENT_SIZE);
  let min_frames_for_list = (header_max / fragment).max(1);
  // Some padding for imperfectly packed frames
  // 25% without floats
  let padding = min_frames_for_list >> 2;
  min_frames_for_list.saturating_add(padding).max(5)
}

fn frame_error(_kind: &str, error: frame::Error) -> Error {
  let reason = match error {
    frame::Error::BadFrameSize
    | frame::Error::InvalidPayloadLength
    | frame::Error::InvalidPayloadAckSettings => Reason::FRAME_SIZE_ERROR,
    frame::Error::InvalidInitialWindowSize => Reason::FLOW_CONTROL_ERROR,
    frame::Error::Hpack(
      hpack::DecoderError::InvalidUtf8
      | hpack::DecoderError::InvalidStatusCode
      | hpack::DecoderError::InvalidPseudoheader,
    ) => Reason::PROTOCOL_ERROR,
    frame::Error::Hpack(_) => Reason::COMPRESSION_ERROR,
    _ => Reason::PROTOCOL_ERROR,
  };
  tracing::debug!(
    "connection error {:?} decoding {}: {:?}",
    reason,
    _kind,
    error
  );
  Error::library_go_away(reason)
}

fn read_go_away(
  head: frame::Head,
  bytes: &[u8],
) -> Result<frame::GoAway, Error> {
  if !head.stream_id().is_zero() {
    return Err(Error::library_go_away(Reason::PROTOCOL_ERROR));
  }
  frame::GoAway::load(&bytes[frame::HEADER_LEN..])
    .map_err(|error| frame_error("GO_AWAY", error))
}

fn check_header_block(
  result: Result<(), frame::Error>,
  id: frame::StreamId,
  is_end_headers: bool,
) -> Result<(), Error> {
  match result {
    Ok(()) => Ok(()),
    Err(frame::Error::Hpack(hpack::DecoderError::NeedMore(_)))
      if !is_end_headers =>
    {
      Ok(())
    }
    Err(frame::Error::MalformedMessage) if !is_end_headers => Ok(()),
    Err(frame::Error::MalformedMessage) => {
      proto_err!(stream: "malformed header block; stream={:?}", id);
      Err(Error::library_reset(id, Reason::PROTOCOL_ERROR))
    }
    Err(frame::Error::HeaderListWayTooLarge) => {
      let reason = Reason::ENHANCE_YOUR_CALM;
      tracing::debug!(
        "connection error {:?}: decoded header list size over limit",
        reason
      );
      Err(Error::library_go_away_data(
        reason,
        "header_list_way_too_large",
      ))
    }
    Err(error) => Err(frame_error("HPACK", error)),
  }
}

/// Decodes a frame.
///
/// This method is intentionally de-generified and outlined because it is very large.
fn decode_frame(
  hpack: &mut hpack::Decoder,
  max_header_list_size: usize,
  max_continuation_frames: usize,
  partial_inout: &mut Option<Partial>,
  head: frame::Head,
  mut bytes: BytesMut,
) -> Result<Option<Frame>, Error> {
  let _span =
    tracing::trace_span!("FramedRead::decode_frame", offset = bytes.len());

  tracing::trace!("decoding frame from {}B", bytes.len());

  if partial_inout.is_some() && head.kind() != Kind::Continuation {
    proto_err!(conn: "expected CONTINUATION, got {:?}", head.kind());
    return Err(Error::library_go_away(Reason::PROTOCOL_ERROR));
  }

  let kind = head.kind();

  tracing::trace!(frame.kind = ?kind);

  macro_rules! header_block {
    ($frame:ident, $head:ident, $bytes:ident) => {{
      // Drop the frame header
      $bytes.advance(frame::HEADER_LEN);

      // Parse the header frame w/o parsing the payload
      let (mut frame, mut payload) = match frame::$frame::load($head, $bytes) {
        Ok(res) => res,
        Err(error) => return Err(frame_error(stringify!($frame), error)),
      };

      let is_end_headers = frame.is_end_headers();

      // Load the HPACK encoded headers
      check_header_block(
        frame.load_hpack(&mut payload, max_header_list_size, hpack),
        $head.stream_id(),
        is_end_headers,
      )?;

      if is_end_headers {
        hpack
          .finish_block()
          .map_err(|error| frame_error("HPACK", error.into()))?;
        frame.into()
      } else {
        tracing::trace!("loaded partial header block");
        // Defer returning the frame
        *partial_inout = Some(Partial {
          frame: Continuable::$frame(frame),
          buf: payload,
          continuation_frames_count: 0,
        });

        return Ok(None);
      }
    }};
  }

  let frame = match kind {
    Kind::Settings => {
      let res = frame::Settings::load(head, &bytes[frame::HEADER_LEN..]);

      res.map_err(|error| frame_error("SETTINGS", error))?.into()
    }
    Kind::Ping => {
      let res = frame::Ping::load(head, &bytes[frame::HEADER_LEN..]);

      res.map_err(|error| frame_error("PING", error))?.into()
    }
    Kind::WindowUpdate => {
      let res = frame::WindowUpdate::load(head, &bytes[frame::HEADER_LEN..]);

      res
        .map_err(|error| frame_error("WINDOW_UPDATE", error))?
        .into()
    }
    Kind::Data => {
      bytes.advance(frame::HEADER_LEN);
      let res = frame::Data::load(head, bytes.freeze());

      // TODO: Should this always be connection level? Probably not...
      res.map_err(|error| frame_error("DATA", error))?.into()
    }
    Kind::Headers => header_block!(Headers, head, bytes),
    Kind::Reset => {
      let res = frame::Reset::load(head, &bytes[frame::HEADER_LEN..]);
      res.map_err(|error| frame_error("RESET", error))?.into()
    }
    Kind::GoAway => read_go_away(head, &bytes)?.into(),
    Kind::PushPromise => header_block!(PushPromise, head, bytes),
    Kind::Priority => {
      if head.stream_id() == 0 {
        // Invalid stream identifier
        proto_err!(conn: "invalid stream ID 0");
        return Err(Error::library_go_away(Reason::PROTOCOL_ERROR));
      }

      match frame::Priority::load(head, &bytes[frame::HEADER_LEN..]) {
        Ok(frame) => frame.into(),
        Err(frame::Error::InvalidPayloadLength) => {
          return Err(Error::library_reset(
            head.stream_id(),
            Reason::FRAME_SIZE_ERROR,
          ));
        }
        Err(frame::Error::InvalidDependencyId) => {
          // A stream cannot depend on itself. An endpoint MUST
          // treat this as a stream error (Section 5.4.2) of type
          // `PROTOCOL_ERROR`.
          let id = head.stream_id();
          proto_err!(stream: "PRIORITY invalid dependency ID; stream={:?}", id);
          return Err(Error::library_reset(id, Reason::PROTOCOL_ERROR));
        }
        Err(_e) => {
          proto_err!(conn: "failed to load PRIORITY frame; err={:?};", _e);
          return Err(Error::library_go_away(Reason::PROTOCOL_ERROR));
        }
      }
    }
    Kind::Continuation => {
      let is_end_headers = (head.flag() & 0x4) == 0x4;

      let mut partial = match partial_inout.take() {
        Some(partial) => partial,
        None => {
          proto_err!(conn: "received unexpected CONTINUATION frame");
          return Err(Error::library_go_away(Reason::PROTOCOL_ERROR));
        }
      };

      // The stream identifiers must match
      if partial.frame.stream_id() != head.stream_id() {
        proto_err!(conn: "CONTINUATION frame stream ID does not match previous frame stream ID");
        return Err(Error::library_go_away(Reason::PROTOCOL_ERROR));
      }

      // Check for CONTINUATION flood
      if is_end_headers {
        partial.continuation_frames_count = 0;
      } else {
        let cnt = partial.continuation_frames_count + 1;
        if cnt > max_continuation_frames {
          tracing::debug!(
            "too_many_continuations, max = {}",
            max_continuation_frames
          );
          return Err(Error::library_go_away_data(
            Reason::ENHANCE_YOUR_CALM,
            "too_many_continuations",
          ));
        } else {
          partial.continuation_frames_count = cnt;
        }
      }

      // Extend the buf
      if partial.buf.is_empty() {
        partial.buf = bytes.split_off(frame::HEADER_LEN);
      } else {
        if partial.frame.is_over_size() {
          // If there was left over bytes previously, they may be
          // needed to continue decoding, even though we will
          // be ignoring this frame. This is done to keep the HPACK
          // decoder state up-to-date.
          //
          // Still, we need to be careful, because if a malicious
          // attacker were to try to send a gigantic string, such
          // that it fits over multiple header blocks, we could
          // grow memory uncontrollably again, and that'd be a shame.
          //
          // Instead, we use a simple heuristic to determine if
          // we should continue to ignore decoding, or to tell
          // the attacker to go away.
          if partial.buf.len() + bytes.len() > max_header_list_size {
            let reason = Reason::COMPRESSION_ERROR;
            tracing::debug!(
              "connection error {:?}: CONTINUATION header block too large",
              reason
            );
            return Err(Error::library_go_away(reason));
          }
        }
        partial.buf.extend_from_slice(&bytes[frame::HEADER_LEN..]);
      }

      check_header_block(
        partial
          .frame
          .load_hpack(&mut partial.buf, max_header_list_size, hpack),
        head.stream_id(),
        is_end_headers,
      )?;

      if is_end_headers {
        hpack
          .finish_block()
          .map_err(|error| frame_error("HPACK", error.into()))?;
        partial.frame.into()
      } else {
        *partial_inout = Some(partial);
        return Ok(None);
      }
    }
    Kind::AlternativeService => {
      bytes.advance(frame::HEADER_LEN);
      let res = frame::AlternativeService::load(head, bytes.freeze());

      res
        .map_err(|_error| Error::library_go_away(Reason::FRAME_SIZE_ERROR))?
        .into()
    }
    Kind::Unknown => {
      // Unknown frames are ignored
      return Ok(None);
    }
  };

  Ok(Some(frame))
}

impl<T: AsyncRead + Unpin> FramedRead<T> {
  pub(super) fn poll_read_ahead(
    &mut self,
    cx: &mut Context<'_>,
    can_defer: bool,
  ) -> Poll<Result<(), Error>> {
    loop {
      match Pin::new(&mut self.inner).poll_next(cx) {
        Poll::Ready(Some(Ok(frame))) => {
          let head = frame::Head::parse(&frame);
          if head.kind() == Kind::GoAway {
            let remote = read_go_away(head, &frame)?;
            return Poll::Ready(Err(Error::remote_go_away(
              remote.debug_data().clone(),
              remote.reason(),
            )));
          }
          if self.initial_frames.len() >= super::MAX_FRAMES_PER_POLL {
            return Poll::Ready(Err(Error::library_go_away(
              Reason::ENHANCE_YOUR_CALM,
            )));
          }
          self.initial_frames.push_back(frame);
        }
        Poll::Ready(Some(Err(error))) => {
          return Poll::Ready(Err(map_err(error)))
        }
        Poll::Ready(None) => {
          return Poll::Ready(Err(io::ErrorKind::UnexpectedEof.into()))
        }
        Poll::Pending
          if can_defer
            && (!self.initial_frames.is_empty()
              || !self.inner.read_buffer().is_empty()) =>
        {
          return Poll::Ready(Ok(()))
        }
        Poll::Pending => return Poll::Pending,
      }
    }
  }

  pub(super) fn poll_frame(
    &mut self,
    cx: &mut Context<'_>,
    remaining: &mut usize,
  ) -> Poll<Option<Result<Frame, (Kind, Error)>>> {
    let _span = tracing::trace_span!("FramedRead::poll_frame");
    while *remaining > 0 {
      tracing::trace!("poll");
      let frame = match self.initial_frames.pop_front() {
        Some(frame) => Some(Ok(frame)),
        None => ready!(Pin::new(&mut self.inner).poll_next(cx)),
      };
      let bytes = match frame {
        Some(Ok(bytes)) => bytes,
        Some(Err(e)) => {
          return Poll::Ready(Some(Err((Kind::Unknown, map_err(e)))))
        }
        None => return Poll::Ready(None),
      };

      *remaining -= 1;
      tracing::trace!(read.bytes = bytes.len());
      // Parse the head
      let head = frame::Head::parse(&bytes);
      if self.should_require_settings {
        if head.kind() != Kind::Settings || head.flag() & frame::ACK != 0 {
          return Poll::Ready(Some(Err((
            head.kind(),
            Error::library_go_away(Reason::PROTOCOL_ERROR),
          ))));
        }
        self.should_require_settings = false;
      }
      let Self {
        ref mut hpack,
        max_header_list_size,
        ref mut partial,
        max_continuation_frames,
        ..
      } = *self;
      if let Some(frame) = decode_frame(
        hpack,
        max_header_list_size,
        max_continuation_frames,
        partial,
        head,
        bytes,
      )
      .map_err(|error| (head.kind(), error))?
      {
        tracing::debug!(?frame, "received");
        return Poll::Ready(Some(Ok(frame)));
      }
    }
    cx.waker().wake_by_ref();
    Poll::Pending
  }
}

fn map_err(err: io::Error) -> Error {
  if let io::ErrorKind::InvalidData = err.kind() {
    if let Some(custom) = err.get_ref() {
      if custom.is::<LengthDelimitedCodecError>() {
        return Error::library_go_away(Reason::FRAME_SIZE_ERROR);
      }
    }
  }
  err.into()
}

// ===== impl Continuable =====

impl Continuable {
  fn stream_id(&self) -> frame::StreamId {
    match *self {
      Continuable::Headers(ref h) => h.stream_id(),
      Continuable::PushPromise(ref p) => p.stream_id(),
    }
  }

  fn is_over_size(&self) -> bool {
    match *self {
      Continuable::Headers(ref h) => h.is_over_size(),
      Continuable::PushPromise(ref p) => p.is_over_size(),
    }
  }

  fn load_hpack(
    &mut self,
    src: &mut BytesMut,
    max_header_list_size: usize,
    decoder: &mut hpack::Decoder,
  ) -> Result<(), frame::Error> {
    match *self {
      Continuable::Headers(ref mut h) => {
        h.load_hpack(src, max_header_list_size, decoder)
      }
      Continuable::PushPromise(ref mut p) => {
        p.load_hpack(src, max_header_list_size, decoder)
      }
    }
  }
}

impl<T> From<Continuable> for Frame<T> {
  fn from(cont: Continuable) -> Self {
    match cont {
      Continuable::Headers(mut headers) => {
        headers.set_end_headers();
        headers.into()
      }
      Continuable::PushPromise(mut push) => {
        push.set_end_headers();
        push.into()
      }
    }
  }
}
