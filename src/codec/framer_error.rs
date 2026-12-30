//! What Chrome finds wrong with a frame, in its order, and the GOAWAY that it
//! sends for it.
//!
//! <https://quiche.googlesource.com/quiche/+/ac027f3065b8dcdf268386040785a5dc759f79a9/quiche/http2/core/http2_frame_decoder_adapter.cc>
//! <https://chromium.googlesource.com/chromium/src/+/refs/tags/159.0.8154.104/net/spdy/spdy_session.cc>

use crate::frame::{Head, Kind, Reason, StreamId, HEADER_LEN};
use crate::hpack::{DecoderError, Part};
use crate::proto::Error;

const ACK: u8 = 0x1;
const END_STREAM: u8 = 0x1;
const PADDED: u8 = 0x8;
const PRIORITY: u8 = 0x20;

const PRIORITY_UPDATE_KIND: u8 = 0x10;

#[derive(Debug)]
pub(crate) struct FramerError {
    number: u8,
    name: &'static str,
    reason: Reason,
}

const fn error(number: u8, name: &'static str, reason: Reason) -> FramerError {
    FramerError {
        number,
        name,
        reason,
    }
}

const INVALID_STREAM_ID: FramerError = error(1, "INVALID_STREAM_ID", Reason::PROTOCOL_ERROR);
pub(crate) const INVALID_CONTROL_FRAME: FramerError =
    error(2, "INVALID_CONTROL_FRAME", Reason::PROTOCOL_ERROR);
const CONTROL_PAYLOAD_TOO_LARGE: FramerError =
    error(3, "CONTROL_PAYLOAD_TOO_LARGE", Reason::FRAME_SIZE_ERROR);
const INVALID_PADDING: FramerError = error(5, "INVALID_PADDING", Reason::PROTOCOL_ERROR);
const INVALID_DATA_FRAME_FLAGS: FramerError =
    error(6, "INVALID_DATA_FRAME_FLAGS", Reason::PROTOCOL_ERROR);
const UNEXPECTED_FRAME: FramerError = error(7, "UNEXPECTED_FRAME", Reason::PROTOCOL_ERROR);
pub(super) const INVALID_CONTROL_FRAME_SIZE: FramerError =
    error(9, "INVALID_CONTROL_FRAME_SIZE", Reason::FRAME_SIZE_ERROR);
const OVERSIZED_PAYLOAD: FramerError = error(10, "OVERSIZED_PAYLOAD", Reason::FRAME_SIZE_ERROR);

impl From<FramerError> for Error {
    fn from(error: FramerError) -> Error {
        Error::library_go_away_data(
            error.reason,
            format!("Framer error: {} ({}).", error.number, error.name),
        )
    }
}

/// `bytes` need to hold no more than the head of a frame that is larger than
/// `max_frame_size`.
pub(super) fn check_frame(
    bytes: &[u8],
    max_frame_size: usize,
    block_id: Option<StreamId>,
    last_id: StreamId,
) -> Result<(), FramerError> {
    let head = Head::parse(bytes);
    let id = head.stream_id();
    let has_flag = |flag| head.flag() & flag != 0;
    let length = usize::from(bytes[0]) << 16 | usize::from(bytes[1]) << 8 | usize::from(bytes[2]);
    let is_priority_update = bytes[3] == PRIORITY_UPDATE_KIND;

    let is_continuation = head.kind() == Kind::Continuation;

    if block_id.is_some() && !is_continuation {
        return Err(UNEXPECTED_FRAME);
    }

    match head.kind() {
        Kind::Unknown if is_priority_update => {}
        Kind::Unknown => {
            let is_known =
                id.is_zero() || id.is_client_initiated() && u32::from(id) <= u32::from(last_id) + 2;

            if !is_known {
                return Err(INVALID_CONTROL_FRAME);
            }
        }
        Kind::WindowUpdate | Kind::AlternativeService => {}
        kind => {
            let is_for_connection = matches!(kind, Kind::Settings | Kind::Ping | Kind::GoAway);

            if id.is_zero() != is_for_connection {
                return Err(INVALID_STREAM_ID);
            }
        }
    }

    if block_id.is_none() && is_continuation {
        return Err(UNEXPECTED_FRAME);
    }

    if head.kind() == Kind::Data && has_flag(!(END_STREAM | PADDED)) {
        return Err(INVALID_DATA_FRAME_FLAGS);
    }

    if length > max_frame_size {
        return Err(if head.kind() == Kind::Data {
            OVERSIZED_PAYLOAD
        } else {
            CONTROL_PAYLOAD_TOO_LARGE
        });
    }

    let mut payload = &bytes[HEADER_LEN..];

    if has_flag(PADDED) && matches!(head.kind(), Kind::Data | Kind::Headers | Kind::PushPromise) {
        payload = match payload.split_first() {
            None if head.kind() == Kind::Data => return Err(INVALID_DATA_FRAME_FLAGS),
            Some((padding, rest)) if usize::from(*padding) <= rest.len() => {
                &rest[..rest.len() - usize::from(*padding)]
            }
            _ => return Err(INVALID_PADDING),
        };
    }

    let is_size_valid = match head.kind() {
        Kind::Headers => !has_flag(PRIORITY) || payload.len() >= 5,
        Kind::Priority => payload.len() == 5,
        Kind::Reset | Kind::WindowUpdate => payload.len() == 4,
        Kind::Settings => !has_flag(ACK) || payload.is_empty(),
        Kind::PushPromise => payload.len() >= 4,
        Kind::Ping => payload.len() == 8,
        Kind::GoAway => payload.len() >= 8,
        Kind::AlternativeService => {
            payload.len() >= 2
                && payload.len() - 2 >= usize::from(u16::from_be_bytes([payload[0], payload[1]]))
        }
        _ => !is_priority_update || payload.len() >= 4,
    };

    if !is_size_valid {
        return Err(match head.kind() {
            Kind::GoAway | Kind::AlternativeService => INVALID_CONTROL_FRAME,
            _ => INVALID_CONTROL_FRAME_SIZE,
        });
    }

    let is_target_zero = || StreamId::parse(&payload[..4]).0.is_zero();

    match head.kind() {
        Kind::Continuation if block_id != Some(id) => Err(UNEXPECTED_FRAME),
        Kind::PushPromise if is_target_zero() => Err(INVALID_CONTROL_FRAME),
        Kind::Unknown if is_priority_update && (!id.is_zero() || is_target_zero()) => {
            Err(INVALID_STREAM_ID)
        }
        _ => Ok(()),
    }
}

pub(super) fn describe_hpack_error(cause: DecoderError, part: Part) -> FramerError {
    let (number, name) = match (cause, part) {
        (DecoderError::IntegerOverflow, Part::Index) => (11, "HPACK_INDEX_VARINT_ERROR"),
        (DecoderError::IntegerOverflow, Part::Name) => (12, "HPACK_NAME_LENGTH_VARINT_ERROR"),
        (DecoderError::IntegerOverflow, Part::Value) => (13, "HPACK_VALUE_LENGTH_VARINT_ERROR"),
        (DecoderError::StringTooLong, Part::Name) => (14, "HPACK_NAME_TOO_LONG"),
        (DecoderError::StringTooLong, _) => (15, "HPACK_VALUE_TOO_LONG"),
        (DecoderError::InvalidHuffmanCode, Part::Name) => (16, "HPACK_NAME_HUFFMAN_ERROR"),
        (DecoderError::InvalidHuffmanCode, _) => (17, "HPACK_VALUE_HUFFMAN_ERROR"),
        (DecoderError::InvalidTableIndex, Part::Index) => (19, "HPACK_INVALID_INDEX"),
        (DecoderError::InvalidTableIndex, _) => (20, "HPACK_INVALID_NAME_INDEX"),
        (DecoderError::UnexpectedMaxDynamicSize, _) => {
            (21, "HPACK_DYNAMIC_TABLE_SIZE_UPDATE_NOT_ALLOWED")
        }
        (DecoderError::InvalidMaxDynamicSize, _) => (
            23,
            "HPACK_DYNAMIC_TABLE_SIZE_UPDATE_IS_ABOVE_ACKNOWLEDGED_SETTING",
        ),
        (DecoderError::NeedMore(_), _) => (24, "HPACK_TRUNCATED_BLOCK"),
        _ => (4, "DECOMPRESS_FAILURE"),
    };

    error(number, name, Reason::COMPRESSION_ERROR)
}
