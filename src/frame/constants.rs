use super::FrameSize;

pub const HEADER_LEN: usize = 9;
/// The default value of SETTINGS_HEADER_TABLE_SIZE
pub const DEFAULT_SETTINGS_HEADER_TABLE_SIZE: usize = 4_096;

/// The default value of SETTINGS_INITIAL_WINDOW_SIZE
pub const DEFAULT_INITIAL_WINDOW_SIZE: u32 = 65_535;

/// The default value of MAX_FRAME_SIZE
pub const DEFAULT_MAX_FRAME_SIZE: FrameSize = 16_384;

/// INITIAL_WINDOW_SIZE upper bound
pub const MAX_INITIAL_WINDOW_SIZE: usize = (1 << 31) - 1;

/// MAX_FRAME_SIZE upper bound
pub const MAX_MAX_FRAME_SIZE: FrameSize = (1 << 24) - 1;

// 16 MB "sane default" taken from golang http2
pub(crate) const DEFAULT_SETTINGS_MAX_HEADER_LIST_SIZE: usize = 16 << 20;
pub(crate) const END_STREAM: u8 = 0x1;
pub(crate) const END_HEADERS: u8 = 0x4;
pub(crate) const PADDED: u8 = 0x8;
pub(crate) const PRIORITY: u8 = 0x20;
pub(crate) const HEADER_FLAGS: u8 =
  END_STREAM | END_HEADERS | PADDED | PRIORITY;
pub(crate) const ACK: u8 = 0x1;
pub(crate) const SIZE_INCREMENT_MASK: u32 = 1 << 31;
pub(crate) const EXCLUSIVE_DEPENDENCY_MASK: u32 = 1 << 31;
pub(crate) const DEFAULT_PRIORITY_STACK_SIZE: usize = 8;
pub(crate) const MAX_BITMAP_STREAMS: u32 = 32;

pub(crate) const DATA_FLAGS: u8 = END_STREAM | PADDED;
pub(crate) const ORIGIN_LENGTH_SIZE: usize = 2;
pub(crate) const MAX_HEADER_LIST_ABUSE_MULTIPLIER: usize = 4;
