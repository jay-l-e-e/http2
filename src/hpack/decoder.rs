use super::constants::{
  HUFF_FLAG, INDEXED, LITERAL_NEVER_INDEXED, LITERAL_WITHOUT_INDEXING,
  LITERAL_WITH_INDEXING, MAX_BYTES, SIZE_UPDATE, SIZE_UPDATE_MASK,
  STATIC_TABLE, STATIC_TABLE_LENGTH, VARINT_FLAG, VARINT_MASK,
};
use super::{huffman, Header};
use crate::{frame, tracing};

use bytes::{Buf, Bytes, BytesMut};
use http::header;
use http::method;
use http::status;

use std::collections::VecDeque;
use std::io::Cursor;
use std::ops::ControlFlow;
use std::str::Utf8Error;

/// Decodes headers using HPACK
#[derive(Debug)]
pub struct Decoder {
  // Protocol indicated that the max table size will update
  required_reduction: Option<usize>,
  allowed_capacity: usize,
  table: Table,
  buffer: BytesMut,
}

/// Represents all errors that can be encountered while performing the decoding
/// of an HPACK header set.
#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum DecoderError {
  InvalidRepresentation,
  InvalidIntegerPrefix,
  InvalidTableIndex,
  InvalidHuffmanCode,
  InvalidHeaderName,
  InvalidUtf8,
  InvalidStatusCode,
  InvalidPseudoheader,
  InvalidMaxDynamicSize,
  IntegerOverflow,
  NeedMore(NeedMore),
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum NeedMore {
  UnexpectedEndOfStream,
  IntegerUnderflow,
  StringUnderflow,
}

enum Representation {
  /// Indexed header field representation
  ///
  /// An indexed header field representation identifies an entry in either the
  /// static table or the dynamic table (see Section 2.3).
  ///
  /// # Header encoding
  ///
  /// ```text
  ///   0   1   2   3   4   5   6   7
  /// +---+---+---+---+---+---+---+---+
  /// | 1 |        Index (7+)         |
  /// +---+---------------------------+
  /// ```
  Indexed,

  /// Literal Header Field with Incremental Indexing
  ///
  /// A literal header field with incremental indexing representation results
  /// in appending a header field to the decoded header list and inserting it
  /// as a new entry into the dynamic table.
  ///
  /// # Header encoding
  ///
  /// ```text
  ///   0   1   2   3   4   5   6   7
  /// +---+---+---+---+---+---+---+---+
  /// | 0 | 1 |      Index (6+)       |
  /// +---+---+-----------------------+
  /// | H |     Value Length (7+)     |
  /// +---+---------------------------+
  /// | Value String (Length octets)  |
  /// +-------------------------------+
  /// ```
  LiteralWithIndexing,

  /// Literal Header Field without Indexing
  ///
  /// A literal header field without indexing representation results in
  /// appending a header field to the decoded header list without altering the
  /// dynamic table.
  ///
  /// # Header encoding
  ///
  /// ```text
  ///   0   1   2   3   4   5   6   7
  /// +---+---+---+---+---+---+---+---+
  /// | 0 | 0 | 0 | 0 |  Index (4+)   |
  /// +---+---+-----------------------+
  /// | H |     Value Length (7+)     |
  /// +---+---------------------------+
  /// | Value String (Length octets)  |
  /// +-------------------------------+
  /// ```
  LiteralWithoutIndexing,

  /// Literal Header Field Never Indexed
  ///
  /// A literal header field never-indexed representation results in appending
  /// a header field to the decoded header list without altering the dynamic
  /// table. Intermediaries MUST use the same representation for encoding this
  /// header field.
  ///
  /// ```text
  ///   0   1   2   3   4   5   6   7
  /// +---+---+---+---+---+---+---+---+
  /// | 0 | 0 | 0 | 1 |  Index (4+)   |
  /// +---+---+-----------------------+
  /// | H |     Value Length (7+)     |
  /// +---+---------------------------+
  /// | Value String (Length octets)  |
  /// +-------------------------------+
  /// ```
  LiteralNeverIndexed,

  /// Dynamic Table Size Update
  ///
  /// A dynamic table size update signals a change to the size of the dynamic
  /// table.
  ///
  /// # Header encoding
  ///
  /// ```text
  ///   0   1   2   3   4   5   6   7
  /// +---+---+---+---+---+---+---+---+
  /// | 0 | 0 | 1 |   Max size (5+)   |
  /// +---+---------------------------+
  /// ```
  SizeUpdate,
}

#[derive(Debug)]
struct Table {
  entries: VecDeque<Entry>,
  size: usize,
  max_size: usize,
}

#[derive(Clone, Debug)]
enum Entry {
  Valid(Header),
  Malformed {
    name: Bytes,
    size: usize,
    error: DecoderError,
  },
}

struct StringMarker {
  offset: usize,
  len: usize,
  string: Option<Bytes>,
}

// ===== impl Representation =====

impl Representation {
  pub fn load(byte: u8) -> Result<Representation, DecoderError> {
    // TODO: What did I even write here?

    if byte & INDEXED == INDEXED {
      Ok(Representation::Indexed)
    } else if byte & LITERAL_WITH_INDEXING == LITERAL_WITH_INDEXING {
      Ok(Representation::LiteralWithIndexing)
    } else if byte & LITERAL_WITHOUT_INDEXING == 0 {
      Ok(Representation::LiteralWithoutIndexing)
    } else if byte & LITERAL_WITHOUT_INDEXING == LITERAL_NEVER_INDEXED {
      Ok(Representation::LiteralNeverIndexed)
    } else if byte & SIZE_UPDATE_MASK == SIZE_UPDATE {
      Ok(Representation::SizeUpdate)
    } else {
      Err(DecoderError::InvalidRepresentation)
    }
  }
}

fn decode_int<B: Buf>(
  buffer: &mut B,
  prefix_size: u8,
) -> Result<usize, DecoderError> {
  // The octet limit and checked addition ensure the maximum allowed *value* can
  // never overflow an unsigned 32-bit integer, even with six octets.

  if !(1..=8).contains(&prefix_size) {
    return Err(DecoderError::InvalidIntegerPrefix);
  }

  if !buffer.has_remaining() {
    return Err(DecoderError::NeedMore(NeedMore::IntegerUnderflow));
  }

  let mask = if prefix_size == 8 {
    0xFF
  } else {
    (1u8 << prefix_size).wrapping_sub(1)
  };

  let mut value = u64::from(buffer.get_u8() & mask);

  if value < u64::from(mask) {
    // Value fits in the prefix bits
    return Ok(value as usize);
  }

  // The int did not fit in the prefix bits, so continue reading.
  //
  // The total number of bytes used to represent the int. The first byte was
  // the prefix, so start at 1.
  let mut bytes = 1;

  // The rest of the int is stored as a varint -- 7 bits for the value and 1
  // bit to indicate if it is the last byte.
  let mut shift = 0;

  while buffer.has_remaining() {
    let b = buffer.get_u8();

    bytes += 1;
    value += u64::from(b & VARINT_MASK) << shift;
    if value > u64::from(u32::MAX) {
      return Err(DecoderError::IntegerOverflow);
    }
    shift += 7;

    if b & VARINT_FLAG == 0 {
      return Ok(value as usize);
    }

    if bytes == MAX_BYTES {
      // The spec requires that this situation is an error
      return Err(DecoderError::IntegerOverflow);
    }
  }

  Err(DecoderError::NeedMore(NeedMore::IntegerUnderflow))
}

fn peek_u8<B: Buf>(buffer: &B) -> Option<u8> {
  if buffer.has_remaining() {
    Some(buffer.chunk()[0])
  } else {
    None
  }
}

fn take(buffer: &mut Cursor<&mut BytesMut>, n: usize) -> Bytes {
  let pos = buffer.position() as usize;
  let mut head = buffer.get_mut().split_to(pos + n);
  buffer.set_position(0);
  head.advance(pos);
  head.freeze()
}

impl StringMarker {
  fn consume(self, buffer: &mut Cursor<&mut BytesMut>) -> Bytes {
    buffer.advance(self.offset);
    match self.string {
      Some(string) => {
        buffer.advance(self.len);
        string
      }
      None => take(buffer, self.len),
    }
  }
}

fn consume(buffer: &mut Cursor<&mut BytesMut>) {
  // remove bytes from the internal BytesMut when they have been successfully
  // decoded. This is a more permanent cursor position, which will be
  // used to resume if decoding was only partial.
  take(buffer, 0);
}

/// Get an entry from the static table
#[inline]
pub fn get_static(index: usize) -> Header {
  STATIC_TABLE[index - 1].clone()
}

// ===== impl Table =====

impl Table {
  fn new(max_size: usize) -> Table {
    Table {
      entries: VecDeque::new(),
      size: 0,
      max_size,
    }
  }

  #[cfg(any(feature = "tracing", test))]
  fn size(&self) -> usize {
    self.size
  }

  /// Returns the entry located at the given index.
  ///
  /// The table is 1-indexed and constructed in such a way that the first
  /// entries belong to the static table, followed by entries in the dynamic
  /// table. They are merged into a single index address space, though.
  ///
  /// This is according to the [HPACK spec, section 2.3.3.]
  /// (http://http2.github.io/http2-spec/compression.html#index.address.space)
  pub fn get(&self, index: usize) -> Result<Entry, DecoderError> {
    if index == 0 {
      return Err(DecoderError::InvalidTableIndex);
    }

    if index <= STATIC_TABLE_LENGTH {
      return Ok(Entry::Valid(get_static(index)));
    }

    // Convert the index for lookup in the entries structure.
    match self.entries.get(index - STATIC_TABLE_LENGTH - 1) {
      Some(e) => Ok(e.clone()),
      None => Err(DecoderError::InvalidTableIndex),
    }
  }

  fn reserve(&mut self, size: usize) {
    while size > self.max_size - self.size {
      match self.entries.pop_back() {
        Some(last) => {
          self.size -= last.len();
        }
        None => return,
      }
    }
  }

  fn consolidate(&mut self) {
    while self.size > self.max_size {
      {
        let last = match self.entries.back() {
          Some(x) => x,
          None => {
            // Can never happen as the size of the table must reach
            // 0 by the time we've exhausted all elements.
            panic!("Size of table != 0, but no headers left!");
          }
        };

        self.size -= last.len();
      }

      self.entries.pop_back();
    }
  }

  fn insert(&mut self, entry: Entry) {
    let len = entry.len();

    self.reserve(len);

    if len <= self.max_size - self.size {
      self.size += len;

      // Track the entry
      self.entries.push_front(entry);
    }
  }

  fn set_max_size(&mut self, size: usize) {
    self.max_size = size;
    // Make the table size fit within the new constraints.
    self.consolidate();
  }
}

// ===== impl DecoderError =====

impl From<Utf8Error> for DecoderError {
  fn from(_: Utf8Error) -> DecoderError {
    // TODO: Better error?
    DecoderError::InvalidUtf8
  }
}

impl From<header::InvalidHeaderValue> for DecoderError {
  fn from(_: header::InvalidHeaderValue) -> DecoderError {
    // TODO: Better error?
    DecoderError::InvalidUtf8
  }
}

impl From<header::InvalidHeaderName> for DecoderError {
  fn from(_: header::InvalidHeaderName) -> DecoderError {
    // TODO: Better error
    DecoderError::InvalidHeaderName
  }
}

impl From<method::InvalidMethod> for DecoderError {
  fn from(_: method::InvalidMethod) -> DecoderError {
    // TODO: Better error
    DecoderError::InvalidUtf8
  }
}

impl From<status::InvalidStatusCode> for DecoderError {
  fn from(_: status::InvalidStatusCode) -> DecoderError {
    // TODO: Better error
    DecoderError::InvalidUtf8
  }
}

impl From<DecoderError> for frame::Error {
  fn from(source: DecoderError) -> Self {
    frame::Error::Hpack(source)
  }
}

impl Entry {
  fn len(&self) -> usize {
    match self {
      Self::Valid(header) => header.len(),
      Self::Malformed { size, .. } => *size,
    }
  }

  fn literal(name: Bytes, value: Bytes) -> Self {
    let size = name.len().saturating_add(value.len()).saturating_add(32);
    match Header::new(name.clone(), value) {
      Ok(header) => Self::Valid(header),
      Err(error) => Self::Malformed { name, size, error },
    }
  }

  fn with_value(self, value: Bytes) -> Self {
    match self {
      Self::Malformed { name, .. } => Self::literal(name, value),
      Self::Valid(header) => {
        let name = header.name();
        let size = name
          .as_slice()
          .len()
          .saturating_add(value.len())
          .saturating_add(32);
        match name.into_entry(value) {
          Ok(header) => Self::Valid(header),
          Err(error) => Self::Malformed {
            name: Bytes::copy_from_slice(header.name().as_slice()),
            size,
            error,
          },
        }
      }
    }
  }
}

// ===== impl Decoder =====

impl Decoder {
  /// Creates a new `Decoder` with all settings set to default values.
  pub fn new(size: usize) -> Decoder {
    Decoder {
      required_reduction: None,
      allowed_capacity: size,
      table: Table::new(size),
      buffer: BytesMut::with_capacity(4096),
    }
  }

  /// Queues a potential size update
  pub fn queue_size_update(&mut self, size: usize) {
    self.allowed_capacity = size;
    if size < self.table.max_size {
      self.required_reduction = Some(
        self
          .required_reduction
          .map_or(size, |minimum| size.min(minimum)),
      );
    }
  }

  pub(crate) fn finish_block(&self) -> Result<(), DecoderError> {
    if self.required_reduction.is_some() {
      return Err(DecoderError::InvalidMaxDynamicSize);
    }
    Ok(())
  }

  fn process_size_update(
    &mut self,
    buffer: &mut Cursor<&mut BytesMut>,
  ) -> Result<(), DecoderError> {
    let new_size = decode_int(buffer, 5)?;

    if new_size > self.required_reduction.unwrap_or(self.allowed_capacity) {
      return Err(DecoderError::InvalidMaxDynamicSize);
    }

    tracing::debug!(
      from = self.table.size(),
      to = new_size,
      "Decoder changed max table size"
    );

    self.required_reduction = None;
    self.table.set_max_size(new_size);

    Ok(())
  }

  fn decode_indexed(
    &self,
    buffer: &mut Cursor<&mut BytesMut>,
  ) -> Result<Entry, DecoderError> {
    let index = decode_int(buffer, 7)?;
    self.table.get(index)
  }

  fn try_decode_string(
    &mut self,
    buffer: &mut Cursor<&mut BytesMut>,
  ) -> Result<StringMarker, DecoderError> {
    let initial_position = buffer.position();

    // The first bit in the first byte contains the huffman encoded flag.
    let is_huffman_encoded = match peek_u8(buffer) {
      Some(hdr) => (hdr & HUFF_FLAG) == HUFF_FLAG,
      None => {
        return Err(DecoderError::NeedMore(NeedMore::UnexpectedEndOfStream))
      }
    };

    // Decode the string length using 7 bit prefix
    let len = decode_int(buffer, 7)?;

    if len > buffer.remaining() {
      tracing::trace!(
        len,
        remaining = buffer.remaining(),
        "decode_string underflow",
      );
      return Err(DecoderError::NeedMore(NeedMore::StringUnderflow));
    }

    let offset = (buffer.position() - initial_position) as usize;
    if is_huffman_encoded {
      let result = {
        let raw = &buffer.chunk()[..len];
        huffman::decode(raw, &mut self.buffer).map(|buffer| StringMarker {
          offset,
          len,
          string: Some(BytesMut::freeze(buffer)),
        })
      };

      buffer.advance(len);
      result
    } else {
      buffer.advance(len);
      Ok(StringMarker {
        offset,
        len,
        string: None,
      })
    }
  }

  fn decode_string(
    &mut self,
    buffer: &mut Cursor<&mut BytesMut>,
  ) -> Result<Bytes, DecoderError> {
    let initial_position = buffer.position();
    let marker = self.try_decode_string(buffer)?;
    buffer.set_position(initial_position);
    Ok(marker.consume(buffer))
  }

  fn decode_literal(
    &mut self,
    buffer: &mut Cursor<&mut BytesMut>,
    should_index: bool,
  ) -> Result<Entry, DecoderError> {
    let prefix = if should_index { 6 } else { 4 };

    // Extract the table index for the name, or 0 if not indexed
    let table_index = decode_int(buffer, prefix)?;

    // First, read the header name
    if table_index == 0 {
      let initial_position = buffer.position();
      let name_marker = self.try_decode_string(buffer)?;
      let value_marker = self.try_decode_string(buffer)?;
      buffer.set_position(initial_position);
      // Read the name as a literal
      let name = name_marker.consume(buffer);
      let value = value_marker.consume(buffer);
      Ok(Entry::literal(name, value))
    } else {
      let e = self.table.get(table_index)?;
      let value = self.decode_string(buffer)?;

      Ok(e.with_value(value))
    }
  }

  pub(crate) fn decode_fragment<F>(
    &mut self,
    source: &mut Cursor<&mut BytesMut>,
    mut can_resize: bool,
    mut handle: F,
  ) -> Result<(), DecoderError>
  where
    F: FnMut(Result<Header, (usize, DecoderError)>) -> ControlFlow<()>,
  {
    use self::Representation::*;

    let _span = tracing::trace_span!("hpack::decode");

    tracing::trace!("decode");

    while let Some(ty) = peek_u8(source) {
      // At this point we are always at the beginning of the next block
      // within the HPACK data. The type of the block can always be
      // determined from the first byte.
      let representation = Representation::load(ty)?;
      if matches!(representation, SizeUpdate) {
        if !can_resize {
          return Err(DecoderError::InvalidMaxDynamicSize);
        }
        // Handle the dynamic table size update
        self.process_size_update(source)?;
        consume(source);
        continue;
      }

      self.finish_block()?;
      can_resize = false;
      let entry = match representation {
        Indexed => self.decode_indexed(source)?,
        LiteralWithIndexing => {
          let entry = self.decode_literal(source, true)?;
          // Insert the header into the table
          self.table.insert(entry.clone());
          entry
        }
        LiteralWithoutIndexing => self.decode_literal(source, false)?,
        LiteralNeverIndexed => {
          let mut entry = self.decode_literal(source, false)?;
          // TODO: Track that this should never be indexed for pseudo headers
          if let Entry::Valid(Header::Field { value, .. }) = &mut entry {
            value.set_sensitive(true);
          }
          entry
        }
        SizeUpdate => unreachable!(),
      };
      consume(source);
      let field = match entry {
        Entry::Valid(header) => Ok(header),
        Entry::Malformed { size, error, .. } => Err((size, error)),
      };
      if handle(field).is_break() {
        break;
      }
    }

    Ok(())
  }

  /// Decodes the headers found in the given buffer.
  #[cfg(any(test, fuzzing))]
  pub fn decode<F>(
    &mut self,
    source: &mut Cursor<&mut BytesMut>,
    mut handle: F,
  ) -> Result<(), DecoderError>
  where
    F: FnMut(Header) -> ControlFlow<()>,
  {
    let mut result = Ok(());
    self.decode_fragment(source, true, |entry| match entry {
      Ok(header) => handle(header),
      Err((_, error)) => {
        result = Err(error);
        ControlFlow::Continue(())
      }
    })?;
    self.finish_block()?;
    result
  }
}

impl Default for Decoder {
  fn default() -> Decoder {
    Decoder::new(4096)
  }
}

#[cfg(test)]
mod test {
  use super::*;

  fn huff_encode(source: &[u8]) -> BytesMut {
    let mut buffer = BytesMut::new();
    huffman::encode(source, &mut buffer);
    buffer
  }

  #[test]
  fn reductions_must_precede_the_next_field() {
    let mut decoder = Decoder::default();
    let mut block = BytesMut::from(&b"\x40\x01x\x01y"[..]);
    decoder
      .decode(&mut Cursor::new(&mut block), |_| ControlFlow::Continue(()))
      .unwrap();
    decoder.queue_size_update(0);
    decoder.queue_size_update(4096);
    for invalid in [&[][..], &[0xbe], &[0x21]] {
      let mut bytes = BytesMut::from(invalid);
      assert_eq!(
        decoder.decode(&mut Cursor::new(&mut bytes), |_| panic!()),
        Err(DecoderError::InvalidMaxDynamicSize)
      );
    }
    let mut updated = BytesMut::from(&[0x20, 0x3f, 0xe1, 0x1f, 0xbe][..]);
    assert_eq!(
      decoder.decode(&mut Cursor::new(&mut updated), |_| panic!()),
      Err(DecoderError::InvalidTableIndex)
    );
  }

  #[test]
  fn invalid_literals_keep_the_table_in_sync() {
    let mut decoder = Decoder::default();
    let mut bytes = BytesMut::from(
      &[0x40, 0, 0, 0x40, 1, b'x', 1, 0, 0x40, 1, b'y', 1, b'z'][..],
    );
    let mut sizes = Vec::new();
    decoder
      .decode_fragment(&mut Cursor::new(&mut bytes), true, |field| {
        sizes.push(field.map(|header| header.len()).map_err(|(size, _)| size));
        ControlFlow::Continue(())
      })
      .unwrap();
    assert_eq!(sizes, [Err(32), Err(34), Ok(34)]);
    let mut second = BytesMut::from(&[0xbe, 0x0f, 48, 1, b'v'][..]);
    let mut values = Vec::new();
    decoder
      .decode(&mut Cursor::new(&mut second), |field| {
        values.push(field.value_slice().to_vec());
        ControlFlow::Continue(())
      })
      .unwrap();
    assert_eq!(values, [b"z", b"v"]);
  }

  #[test]
  fn integers_cover_exactly_the_unsigned_32_bit_range() {
    let mut maximum = &[31, 224, 255, 255, 255, 15][..];
    assert_eq!(decode_int(&mut maximum, 5), Ok(u32::MAX as usize));
    for high in [15, 16, 128] {
      let bytes = [31, 225, 255, 255, 255, high];
      assert_eq!(
        decode_int(&mut &bytes[..], 5),
        Err(DecoderError::IntegerOverflow)
      );
    }
  }

  #[test]
  fn test_peek_u8() {
    let b = 0xff;
    let mut buffer = Cursor::new(vec![b]);
    assert_eq!(peek_u8(&buffer), Some(b));
    assert_eq!(buffer.get_u8(), b);
    assert_eq!(peek_u8(&buffer), None);
  }

  #[test]
  fn test_decode_string_empty() {
    let mut de = Decoder::new(0);
    let mut buffer = BytesMut::new();
    let err = de.decode_string(&mut Cursor::new(&mut buffer)).unwrap_err();
    assert_eq!(err, DecoderError::NeedMore(NeedMore::UnexpectedEndOfStream));
  }

  #[test]
  fn test_decode_empty() {
    let mut de = Decoder::new(0);
    let mut buffer = BytesMut::new();
    de.decode(&mut Cursor::new(&mut buffer), |_| ControlFlow::Continue(()))
      .unwrap();
  }

  #[test]
  fn test_decode_indexed_larger_than_table() {
    let mut de = Decoder::new(0);

    let mut buffer = BytesMut::new();
    buffer.extend([0b01000000, 0x80 | 2]);
    buffer.extend(huff_encode(b"foo"));
    buffer.extend([0x80 | 3]);
    buffer.extend(huff_encode(b"bar"));

    let mut res = vec![];
    de.decode(&mut Cursor::new(&mut buffer), |h| {
      res.push(h);
      ControlFlow::Continue(())
    })
    .unwrap();

    assert_eq!(res.len(), 1);
    assert_eq!(de.table.size(), 0);

    match res[0] {
      Header::Field {
        ref name,
        ref value,
      } => {
        assert_eq!(name, "foo");
        assert_eq!(value, "bar");
      }
      _ => panic!(),
    }
  }

  #[test]
  fn test_decode_continuation_header_with_non_huff_encoded_name() {
    let mut de = Decoder::new(0);
    let value = huff_encode(b"bar");
    let mut buffer = BytesMut::new();
    // header name is non_huff encoded
    buffer.extend([0b01000000, 3]);
    buffer.extend(b"foo");
    // header value is partial
    buffer.extend([0x80 | 3]);
    buffer.extend(&value[0..1]);

    let mut res = vec![];
    let e = de
      .decode(&mut Cursor::new(&mut buffer), |h| {
        res.push(h);
        ControlFlow::Continue(())
      })
      .unwrap_err();
    // decode error because the header value is partial
    assert_eq!(e, DecoderError::NeedMore(NeedMore::StringUnderflow));

    // extend buffer with the remaining header value
    buffer.extend(&value[1..]);
    de.decode(&mut Cursor::new(&mut buffer), |h| {
      res.push(h);
      ControlFlow::Continue(())
    })
    .unwrap();

    assert_eq!(res.len(), 1);
    assert_eq!(de.table.size(), 0);

    match res[0] {
      Header::Field {
        ref name,
        ref value,
      } => {
        assert_eq!(name, "foo");
        assert_eq!(value, "bar");
      }
      _ => panic!(),
    }
  }
}
