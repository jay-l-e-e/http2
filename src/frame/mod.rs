use crate::hpack;

use bytes::Bytes;

use std::fmt;

/// A helper macro that unpacks a sequence of 4 bytes found in the buffer with
/// the given identifier, starting at the given offset, into the given integer
/// type. Obviously, the integer type should be able to support at least 4
/// bytes.
///
/// # Examples
///
/// ```ignore
/// # // We ignore this doctest because the macro is not exported.
/// let buf: [u8; 4] = [0, 0, 0, 1];
/// assert_eq!(1u32, unpack_octets_4!(buf, 0, u32));
/// ```
macro_rules! unpack_octets_4 {
  // TODO: Get rid of this macro
  ($buf:expr, $offset:expr, $tip:ty) => {
    (($buf[$offset + 0] as $tip) << 24)
      | (($buf[$offset + 1] as $tip) << 16)
      | (($buf[$offset + 2] as $tip) << 8)
      | (($buf[$offset + 3] as $tip) << 0)
  };
}

#[cfg(test)]
mod tests {
  #[test]
  fn test_unpack_octets_4() {
    let buf: [u8; 4] = [0, 0, 0, 1];
    assert_eq!(1u32, unpack_octets_4!(buf, 0, u32));
  }
}

#[macro_use]
mod macros;
mod alternative_service;
mod constants;
mod data;
mod go_away;
mod head;
mod headers;
mod ping;
mod priority;
mod reason;
mod reset;
mod settings;
mod stream_id;
mod util;
mod window_update;

pub use self::alternative_service::AlternativeService;
pub use self::data::Data;
pub use self::go_away::GoAway;
pub use self::head::{Head, Kind};
#[allow(unused_imports)]
pub use self::headers::{
  parse_u64, Continuation, Headers, Pseudo, PseudoId, PseudoOrder,
  PseudoOrderBuilder, PushPromise, PushPromiseHeaderError,
};
pub use self::ping::Ping;
#[allow(unused_imports)]
pub use self::priority::{
  Priorities, PrioritiesBuilder, Priority, StreamDependency,
};
pub use self::reason::Reason;
pub use self::reset::Reset;
#[cfg(feature = "unstable")]
pub use self::settings::{ExperimentalSettings, ExperimentalSettingsBuilder};
#[allow(unused_imports)]
pub use self::settings::{
  Setting, SettingId, Settings, SettingsOrder, SettingsOrderBuilder,
};
pub use self::stream_id::{StreamId, StreamIdOverflow};
pub use self::window_update::WindowUpdate;

#[cfg(feature = "unstable")]
pub use crate::hpack::BytesStr;

// Re-export some constants

pub use self::constants::{
  DEFAULT_INITIAL_WINDOW_SIZE, DEFAULT_MAX_FRAME_SIZE,
  DEFAULT_SETTINGS_HEADER_TABLE_SIZE, HEADER_LEN, MAX_MAX_FRAME_SIZE,
};

pub(crate) use self::constants::{ACK, DEFAULT_SETTINGS_MAX_HEADER_LIST_SIZE};

pub type FrameSize = u32;

#[derive(Eq, PartialEq)]
pub enum Frame<T = Bytes> {
  Data(Data<T>),
  Headers(Headers),
  Priority(Priority),
  PushPromise(PushPromise),
  Settings(Settings),
  Ping(Ping),
  GoAway(GoAway),
  WindowUpdate(WindowUpdate),
  Reset(Reset),
  AlternativeService(AlternativeService),
}

impl<T> Frame<T> {
  pub fn map<F, U>(self, f: F) -> Frame<U>
  where
    F: FnOnce(T) -> U,
  {
    use self::Frame::*;

    match self {
      Data(frame) => frame.map(f).into(),
      Headers(frame) => frame.into(),
      Priority(frame) => frame.into(),
      PushPromise(frame) => frame.into(),
      Settings(frame) => frame.into(),
      Ping(frame) => frame.into(),
      GoAway(frame) => frame.into(),
      WindowUpdate(frame) => frame.into(),
      Reset(frame) => frame.into(),
      AlternativeService(frame) => frame.into(),
    }
  }
}

impl<T> fmt::Debug for Frame<T> {
  fn fmt(&self, fmt: &mut fmt::Formatter) -> fmt::Result {
    use self::Frame::*;

    match *self {
      Data(ref frame) => fmt::Debug::fmt(frame, fmt),
      Headers(ref frame) => fmt::Debug::fmt(frame, fmt),
      Priority(ref frame) => fmt::Debug::fmt(frame, fmt),
      PushPromise(ref frame) => fmt::Debug::fmt(frame, fmt),
      Settings(ref frame) => fmt::Debug::fmt(frame, fmt),
      Ping(ref frame) => fmt::Debug::fmt(frame, fmt),
      GoAway(ref frame) => fmt::Debug::fmt(frame, fmt),
      WindowUpdate(ref frame) => fmt::Debug::fmt(frame, fmt),
      Reset(ref frame) => fmt::Debug::fmt(frame, fmt),
      AlternativeService(ref frame) => fmt::Debug::fmt(frame, fmt),
    }
  }
}

fn parse_ipv6_host(name: &str) -> Option<std::net::Ipv6Addr> {
  name.strip_prefix('[')?.strip_suffix(']')?.parse().ok()
}

fn check_ip_literal(name: &str) -> bool {
  let Some(literal) = name
    .strip_prefix('[')
    .and_then(|name| name.strip_suffix(']'))
  else {
    return false;
  };
  if parse_ipv6_host(name).is_some() {
    return true;
  }
  let Some((version, address)) = literal
    .strip_prefix(['v', 'V'])
    .and_then(|value| value.split_once('.'))
  else {
    return false;
  };
  !version.is_empty()
    && version.bytes().all(|value| value.is_ascii_hexdigit())
    && !address.is_empty()
    && address.bytes().all(|value| {
      value.is_ascii_alphanumeric() || b"-._~!$&'()*+,;=:".contains(&value)
    })
}

fn check_host(authority: &http::uri::Authority) -> bool {
  let name = authority.host();
  let raw = authority.as_str();
  if name.is_empty() || raw.contains('@') {
    return false;
  }
  if name.contains(['[', ']']) && !check_ip_literal(name) {
    return false;
  }
  if name == raw {
    return true;
  }
  let Some(port) = raw
    .strip_prefix(name)
    .and_then(|value| value.strip_prefix(':'))
  else {
    return false;
  };
  !port.is_empty()
    && port.bytes().all(|byte| byte.is_ascii_digit())
    && authority.port_u16().is_some()
}

pub(crate) fn check_authority(
  fields: &http::HeaderMap,
  authority: Option<&http::uri::Authority>,
  scheme: Option<&http::uri::Scheme>,
) -> bool {
  if matches!(authority, Some(value) if !check_host(value)) {
    return false;
  }
  let mut hosts = fields.get_all(http::header::HOST).iter();
  let Some(host) = hosts.next() else {
    return authority.is_some();
  };
  if hosts.next().is_some() {
    return false;
  }
  if let Some(value) = authority {
    if host
      .as_bytes()
      .eq_ignore_ascii_case(value.as_str().as_bytes())
    {
      return true;
    }
  }
  let host = match http::uri::Authority::try_from(host.as_bytes()) {
    Ok(value) if check_host(&value) => value,
    _ => return false,
  };
  let authority = match authority {
    Some(value) => value,
    None => return true,
  };
  let default = match scheme {
    Some(value) if value == &http::uri::Scheme::HTTPS => Some(443),
    Some(value) if value == &http::uri::Scheme::HTTP => Some(80),
    _ => None,
  };
  if host.port_u16().or(default) != authority.port_u16().or(default) {
    return false;
  }
  host.host().eq_ignore_ascii_case(authority.host())
    || matches!(
      (parse_ipv6_host(host.host()), parse_ipv6_host(authority.host())),
      (Some(left), Some(right)) if left == right
    )
}

/// Errors that can occur during parsing an HTTP/2 frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
  /// A length value other than 8 was set on a PING message.
  BadFrameSize,

  /// The padding length was larger than the frame-header-specified
  /// length of the payload.
  TooMuchPadding,

  /// An invalid setting value was provided
  InvalidSettingValue,
  InvalidInitialWindowSize,

  /// An invalid window update value
  InvalidWindowUpdateValue,

  /// The payload length specified by the frame header was not the
  /// value necessary for the specific frame type.
  InvalidPayloadLength,

  /// Received a payload with an ACK settings frame
  InvalidPayloadAckSettings,

  /// An invalid stream identifier was provided.
  ///
  /// This is returned if a SETTINGS or PING frame is received with a stream
  /// identifier other than zero.
  InvalidStreamId,

  /// A request or response is malformed.
  MalformedMessage,

  /// The decoded header list was too large to continue processing.
  HeaderListWayTooLarge,

  /// An invalid stream dependency ID was provided
  ///
  /// This is returned if a HEADERS or PRIORITY frame is received with an
  /// invalid stream identifier.
  InvalidDependencyId,

  /// Failed to perform HPACK decoding
  Hpack(hpack::DecoderError),
}
