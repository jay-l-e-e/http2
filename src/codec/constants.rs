use crate::frame;

pub(crate) const MAX_FRAMES_PER_POLL: usize = 64;

/// Initialize the connection with this amount of write buffer.
///
/// The minimum MAX_FRAME_SIZE is 16kb, so always be able to send a HEADERS
/// frame that big.
pub(super) const DEFAULT_BUFFER_CAPACITY: usize = 16 * 1_024;

pub(super) const MINIMUM_BUFFER_CAPACITY: usize = 1024 + frame::HEADER_LEN;

pub(super) const MAXIMUM_RETAINED_BUFFER_CAPACITY: usize =
  4 * DEFAULT_BUFFER_CAPACITY + frame::HEADER_LEN;

pub(super) const MAX_HEADER_FRAGMENT_SIZE: usize =
  DEFAULT_BUFFER_CAPACITY - 1 - frame::HEADER_LEN;
