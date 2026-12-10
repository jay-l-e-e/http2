use super::table::{Index, Table};
use super::{huffman, Header};
use crate::tracing;

use bytes::{BufMut, BytesMut};
use http::header::{self, HeaderName, HeaderValue};

#[derive(Debug)]
pub struct Encoder {
    table: Table,
    size_update: Option<SizeUpdate>,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
enum SizeUpdate {
    One(usize),
    Two(usize, usize), // min, max
}

const COOKIE_CRUMB_SEPARATOR: u8 = b';';

const COOKIE_CRUMB_SPACE: u8 = b' ';

const COOKIE_TRIMMED_BYTES: &[u8] = b" \t";

impl Encoder {
    pub fn new(max_size: usize, capacity: usize) -> Encoder {
        Encoder {
            table: Table::new(max_size, capacity),
            size_update: None,
        }
    }

    /// Queues a max size update.
    ///
    /// The next call to `encode` will include a dynamic size update frame.
    pub fn update_max_size(&mut self, val: usize) {
        match self.size_update {
            Some(SizeUpdate::One(old)) => {
                if val > old {
                    if old > self.table.max_size() {
                        self.size_update = Some(SizeUpdate::One(val));
                    } else {
                        self.size_update = Some(SizeUpdate::Two(old, val));
                    }
                } else {
                    self.size_update = Some(SizeUpdate::One(val));
                }
            }
            Some(SizeUpdate::Two(min, _)) => {
                if val < min {
                    self.size_update = Some(SizeUpdate::One(val));
                } else {
                    self.size_update = Some(SizeUpdate::Two(min, val));
                }
            }
            None => {
                if val != self.table.max_size() {
                    // Don't bother writing a frame if the value already matches
                    // the table's max size.
                    self.size_update = Some(SizeUpdate::One(val));
                }
            }
        }
    }

    /// Encode a set of headers into the provide buffer
    pub fn encode<I>(&mut self, headers: I, dst: &mut BytesMut)
    where
        I: IntoIterator<Item = Header<Option<HeaderName>>>,
    {
        let _span = tracing::trace_span!("hpack::encode");

        self.encode_size_updates(dst);

        let mut last_name: Option<HeaderName> = None;

        for header in headers {
            let header = match header.reify() {
                Ok(header) => header,
                Err(value) => Header::Field {
                    name: last_name.clone().unwrap_or_else(|| {
                        panic!("encoding header without name, but no previous name to use");
                    }),
                    value,
                },
            };

            if let Header::Field { ref name, .. } = header {
                last_name = Some(name.clone());
            }

            match header {
                Header::Field { name, value } if name == header::COOKIE => {
                    for crumb in crumble_cookie(&value) {
                        self.encode_header(
                            Header::Field {
                                name: name.clone(),
                                value: crumb,
                            },
                            dst,
                        );
                    }
                }
                header => self.encode_header(header, dst),
            }
        }
    }

    fn encode_size_updates(&mut self, dst: &mut BytesMut) {
        match self.size_update.take() {
            Some(SizeUpdate::One(val)) => {
                self.table.resize(val);
                encode_size_update(val, dst);
            }
            Some(SizeUpdate::Two(min, max)) => {
                self.table.resize(min);
                self.table.resize(max);
                encode_size_update(min, dst);
                encode_size_update(max, dst);
            }
            None => {}
        }
    }

    fn encode_header(&mut self, header: Header, dst: &mut BytesMut) {
        let index = self.table.find(&header);

        if let Index::Indexed(index) = index {
            encode_int(index, 7, 0x80, dst);
            return;
        }

        if header.is_sensitive() {
            encode_literal(&header, index, 4, 0b0001_0000, dst);
            return;
        }

        if check_indexed(&header) {
            encode_literal(&header, index, 6, 0b0100_0000, dst);
            self.table.insert(header);
            return;
        }

        encode_literal(&header, index, 4, 0, dst);
    }
}

impl Default for Encoder {
    fn default() -> Encoder {
        Encoder::new(4096, 0)
    }
}

fn check_indexed(header: &Header) -> bool {
    matches!(header, Header::Field { .. } | Header::Authority(..))
}

fn trim_cookie(value: &[u8]) -> &[u8] {
    let start = value
        .iter()
        .position(|byte| !COOKIE_TRIMMED_BYTES.contains(byte))
        .unwrap_or(value.len());
    let end = value
        .iter()
        .rposition(|byte| !COOKIE_TRIMMED_BYTES.contains(byte))
        .map_or(start, |position| position + 1);

    &value[start..end]
}

pub(super) fn crumble_cookie(value: &HeaderValue) -> Vec<HeaderValue> {
    let cookie = trim_cookie(value.as_bytes());
    let crumbs = cookie
        .split(|byte| *byte == COOKIE_CRUMB_SEPARATOR)
        .enumerate()
        .map(|(position, crumb)| match crumb.first() {
            Some(&COOKIE_CRUMB_SPACE) if position > 0 => &crumb[1..],
            _ => crumb,
        })
        .map(|crumb| {
            HeaderValue::from_bytes(crumb).map(|mut crumb| {
                crumb.set_sensitive(value.is_sensitive());
                crumb
            })
        })
        .collect::<Result<Vec<HeaderValue>, _>>();

    crumbs.unwrap_or_else(|_| vec![value.clone()])
}

fn encode_size_update(val: usize, dst: &mut BytesMut) {
    encode_int(val, 5, 0b0010_0000, dst)
}

fn encode_literal(
    header: &Header,
    index: Index,
    prefix_bits: usize,
    first_byte: u8,
    dst: &mut BytesMut,
) {
    match index {
        Index::Name(index) => encode_int(index, prefix_bits, first_byte, dst),
        Index::Indexed(_) | Index::NotIndexed => {
            dst.put_u8(first_byte);
            encode_str(header.name().as_slice(), dst);
        }
    }

    encode_str(header.value_slice(), dst);
}

fn encode_str(val: &[u8], dst: &mut BytesMut) {
    let mut huffman_encoded = BytesMut::with_capacity(val.len());

    huffman::encode(val, &mut huffman_encoded);

    if huffman_encoded.len() < val.len() {
        encode_int(huffman_encoded.len(), 7, 0x80, dst);
        dst.put_slice(&huffman_encoded);
    } else {
        encode_int(val.len(), 7, 0, dst);
        dst.put_slice(val);
    }
}

/// Encode an integer into the given destination buffer
fn encode_int<B: BufMut>(
    mut value: usize,   // The integer to encode
    prefix_bits: usize, // The number of bits in the prefix
    first_byte: u8,     // The base upon which to start encoding the int
    dst: &mut B,
) {
    let low = (1 << prefix_bits) - 1;

    if value < low {
        dst.put_u8(first_byte | value as u8);
        return;
    }

    value -= low;

    dst.put_u8(first_byte | low as u8);

    while value >= 128 {
        dst.put_u8(0b1000_0000 | value as u8);

        value >>= 7;
    }

    dst.put_u8(value as u8);
}

#[cfg(test)]
mod test {
    use super::*;
    use crate::hpack::BytesStr;
    use http::*;

    #[test]
    fn test_encode_method_get() {
        let mut encoder = Encoder::default();
        let res = encode(&mut encoder, vec![method("GET")]);
        assert_eq!(*res, [0x80 | 2]);
        assert_eq!(encoder.table.len(), 0);
    }

    #[test]
    fn test_encode_method_post() {
        let mut encoder = Encoder::default();
        let res = encode(&mut encoder, vec![method("POST")]);
        assert_eq!(*res, [0x80 | 3]);
        assert_eq!(encoder.table.len(), 0);
    }

    #[test]
    fn test_encode_method_patch_is_never_indexed() {
        let mut encoder = Encoder::default();
        let res = encode(&mut encoder, vec![method("PATCH")]);

        assert_eq!(&[2, 5], &res[..2]);
        assert_eq!(b"PATCH", &res[2..]);
        assert_eq!(encoder.table.len(), 0);

        let repeated = encode(&mut encoder, vec![method("PATCH")]);

        assert_eq!(res, repeated);
    }

    #[test]
    fn test_authority_is_indexed() {
        let mut encoder = Encoder::default();
        let res = encode(&mut encoder, vec![authority("example.com")]);

        assert_eq!(&[0x40 | 1, 0x80 | 8], &res[..2]);
        assert_eq!("example.com", huff_decode(&res[2..]));
        assert_eq!(1, encoder.table.len());

        let res = encode(&mut encoder, vec![authority("example.com")]);
        assert_eq!([0x80 | 62], *res);
    }

    #[test]
    fn test_path_is_never_indexed() {
        let mut encoder = Encoder::default();
        let res = encode(&mut encoder, vec![path("/")]);
        assert_eq!([0x80 | 4], *res);

        let res = encode(&mut encoder, vec![path("/a")]);
        assert_eq!([4, 2, b'/', b'a'], *res);
        assert_eq!(0, encoder.table.len());
    }

    #[test]
    fn test_encode_indexed_name_literal_value() {
        let mut encoder = Encoder::default();
        let res = encode(&mut encoder, vec![header("content-language", "foo")]);

        assert_eq!(res[0], 0b01000000 | 27); // Indexed name
        assert_eq!(res[1], 0x80 | 2); // header value w/ huffman coding

        assert_eq!("foo", huff_decode(&res[2..4]));

        let res = encode(&mut encoder, vec![header("content-language", "bar")]);
        assert_eq!([0b01000000 | 27, 3, b'b', b'a', b'r'], *res);
        assert_eq!(2, encoder.table.len());
    }

    #[test]
    fn test_repeated_headers_are_indexed() {
        let mut encoder = Encoder::default();
        let res = encode(&mut encoder, vec![header("foo", "hello")]);

        assert_eq!(&[0b01000000, 0x80 | 2], &res[0..2]);
        assert_eq!("foo", huff_decode(&res[2..4]));
        assert_eq!(0x80 | 4, res[4]);
        assert_eq!("hello", huff_decode(&res[5..]));
        assert_eq!(9, res.len());

        assert_eq!(1, encoder.table.len());

        let res = encode(&mut encoder, vec![header("foo", "hello")]);
        assert_eq!([0x80 | 62], *res);

        assert_eq!(encoder.table.len(), 1);
    }

    #[test]
    fn test_evicting_headers() {
        let mut encoder = Encoder::default();

        // Fill the table
        for i in 0..64 {
            let key = format!("x-hello-world-{:02}", i);
            let res = encode(&mut encoder, vec![header(&key, &key)]);

            assert_eq!(&[0b01000000, 0x80 | 12], &res[0..2]);
            assert_eq!(key, huff_decode(&res[2..14]));
            assert_eq!(0x80 | 12, res[14]);
            assert_eq!(key, huff_decode(&res[15..]));
            assert_eq!(27, res.len());

            // Make sure the header can be found...
            let res = encode(&mut encoder, vec![header(&key, &key)]);

            // Only check that it is found
            assert_eq!(0x80, res[0] & 0x80);
        }

        assert_eq!(4096, encoder.table.size());
        assert_eq!(64, encoder.table.len());

        // Find existing headers
        for i in 0..64 {
            let key = format!("x-hello-world-{:02}", i);
            let res = encode(&mut encoder, vec![header(&key, &key)]);
            assert_eq!(0x80, res[0] & 0x80);
        }

        // Insert a new header
        let key = "x-hello-world-64";
        let res = encode(&mut encoder, vec![header(key, key)]);

        assert_eq!(&[0b01000000, 0x80 | 12], &res[0..2]);
        assert_eq!(key, huff_decode(&res[2..14]));
        assert_eq!(0x80 | 12, res[14]);
        assert_eq!(key, huff_decode(&res[15..]));
        assert_eq!(27, res.len());

        assert_eq!(64, encoder.table.len());

        // Now try encoding entries that should exist in the table
        for i in 1..65 {
            let key = format!("x-hello-world-{:02}", i);
            let res = encode(&mut encoder, vec![header(&key, &key)]);
            assert_eq!(0x80 | (61 + (65 - i)), res[0]);
        }
    }

    #[test]
    fn test_oversize_header_empties_table() {
        let mut encoder = Encoder::new(128, 0);
        let _ = encode(&mut encoder, vec![header("foo", "bar")]);
        assert_eq!(1, encoder.table.len());

        let value = "z".repeat(100);
        let res = encode(&mut encoder, vec![header("x-large", &value)]);

        assert_eq!(0b01000000, res[0]);
        assert_eq!(0, encoder.table.len());
        assert_eq!(0, encoder.table.size());

        let res = encode(&mut encoder, vec![header("foo", "bar")]);
        assert_eq!(0b01000000, res[0]);
        assert_eq!(1, encoder.table.len());
    }

    #[test]
    fn test_sensitive_headers_are_never_indexed() {
        use http::header::HeaderValue;

        let name = "my-password".parse().unwrap();
        let mut value = HeaderValue::from_bytes(b"12345").unwrap();
        value.set_sensitive(true);

        let header = Header::Field {
            name: Some(name),
            value,
        };

        // Now, try to encode the sensitive header

        let mut encoder = Encoder::default();
        let res = encode(&mut encoder, vec![header]);

        assert_eq!(&[0b10000, 0x80 | 8], &res[..2]);
        assert_eq!("my-password", huff_decode(&res[2..10]));
        assert_eq!(0x80 | 4, res[10]);
        assert_eq!("12345", huff_decode(&res[11..]));
        assert_eq!(0, encoder.table.len());

        // Now, try to encode a sensitive header w/ a name in the static table
        let name = "authorization".parse().unwrap();
        let mut value = HeaderValue::from_bytes(b"12345").unwrap();
        value.set_sensitive(true);

        let header = Header::Field {
            name: Some(name),
            value,
        };

        let mut encoder = Encoder::default();
        let res = encode(&mut encoder, vec![header]);

        assert_eq!(&[0b11111, 8], &res[..2]);
        assert_eq!(0x80 | 4, res[2]);
        assert_eq!("12345", huff_decode(&res[3..]));

        // Using the name component of a previously indexed header (without
        // sensitive flag set)

        let _ = encode(
            &mut encoder,
            vec![self::header("my-password", "not-so-secret")],
        );

        let name = "my-password".parse().unwrap();
        let mut value = HeaderValue::from_bytes(b"12345").unwrap();
        value.set_sensitive(true);

        let header = Header::Field {
            name: Some(name),
            value,
        };
        let res = encode(&mut encoder, vec![header]);

        assert_eq!(&[0b11111, 47], &res[..2]);
        assert_eq!(0x80 | 4, res[2]);
        assert_eq!("12345", huff_decode(&res[3..]));
        assert_eq!(1, encoder.table.len());
    }

    #[test]
    fn test_content_length_value_is_indexed() {
        let mut encoder = Encoder::default();
        let res = encode(&mut encoder, vec![header("content-length", "1234")]);

        assert_eq!(&[0x40 | 28, 0x80 | 3], &res[0..2]);
        assert_eq!("1234", huff_decode(&res[2..]));
        assert_eq!(5, res.len());

        let res = encode(&mut encoder, vec![header("content-length", "1234")]);
        assert_eq!([0x80 | 62], *res);
    }

    #[test]
    fn test_cookie_crumbs_are_indexed_separately() {
        let mut encoder = Encoder::default();
        let res = encode(&mut encoder, vec![header("cookie", "a=1; b=2")]);

        assert_eq!(&[0x40 | 32, 0x80 | 2], &res[0..2]);
        assert_eq!("a=1", huff_decode(&res[2..4]));
        assert_eq!(&[0x40 | 32, 3, b'b', b'=', b'2'], &res[4..]);
        assert_eq!(2, encoder.table.len());

        let res = encode(&mut encoder, vec![header("cookie", "a=1; b=2")]);
        assert_eq!([0x80 | 63, 0x80 | 62], *res);
    }

    #[test]
    fn test_cookie_crumbs_follow_chrome_splitting() {
        let crumbs = crumble_cookie(&HeaderValue::from_static(" \ta=1;b=2;  c=3; \t"));
        let crumbs = crumbs
            .iter()
            .map(|crumb| crumb.as_bytes())
            .collect::<Vec<&[u8]>>();

        assert_eq!(vec![&b"a=1"[..], b"b=2", b" c=3", b""], crumbs);

        let crumbs = crumble_cookie(&HeaderValue::from_static(" "));

        assert_eq!(vec![HeaderValue::from_static("")], crumbs);
    }

    #[test]
    fn test_sensitive_cookie_crumbs_stay_sensitive() {
        let mut value = HeaderValue::from_static("a=1; b=2");
        value.set_sensitive(true);

        let crumbs = crumble_cookie(&value);

        assert_eq!(2, crumbs.len());
        assert!(crumbs.iter().all(HeaderValue::is_sensitive));
    }

    #[test]
    fn test_encoding_headers_with_same_name() {
        let mut encoder = Encoder::default();
        let name = "hello";

        // Encode first one
        let _ = encode(&mut encoder, vec![header(name, "one")]);

        // Encode second one
        let res = encode(&mut encoder, vec![header(name, "two")]);
        assert_eq!([0x40 | 62, 3, b't', b'w', b'o'], *res);

        // Encode the first one again
        let res = encode(&mut encoder, vec![header(name, "one")]);
        assert_eq!(&[0x80 | 63], &res[..]);

        // Now the second one
        let res = encode(&mut encoder, vec![header(name, "two")]);
        assert_eq!(&[0x80 | 62], &res[..]);
    }

    #[test]
    fn test_evicting_headers_when_multiple_of_same_name_are_in_table() {
        // The encoder only has space for 2 headers
        let mut encoder = Encoder::new(76, 0);

        let _ = encode(&mut encoder, vec![header("foo", "bar")]);
        assert_eq!(1, encoder.table.len());

        let _ = encode(&mut encoder, vec![header("bar", "foo")]);
        assert_eq!(2, encoder.table.len());

        // This will evict the first header, while still referencing the header
        // name
        let res = encode(&mut encoder, vec![header("foo", "baz")]);
        assert_eq!([0x40 | 63, 0, 3, b'b', b'a', b'z'], *res);
        assert_eq!(2, encoder.table.len());

        // Try adding the same header again
        let res = encode(&mut encoder, vec![header("foo", "baz")]);
        assert_eq!(&[0x80 | 62], &res[..]);
        assert_eq!(2, encoder.table.len());
    }

    #[test]
    fn test_max_size_zero() {
        // Static table only
        let mut encoder = Encoder::new(0, 0);
        let res = encode(&mut encoder, vec![method("GET")]);
        assert_eq!(*res, [0x80 | 2]);
        assert_eq!(encoder.table.len(), 0);

        let res = encode(&mut encoder, vec![header("foo", "bar")]);
        assert_eq!(&[0x40, 0x80 | 2], &res[..2]);
        assert_eq!("foo", huff_decode(&res[2..4]));
        assert_eq!(&[3, b'b', b'a', b'r'], &res[4..]);
        assert_eq!(0, encoder.table.len());

        // Encode a custom value
        let res = encode(&mut encoder, vec![header("transfer-encoding", "chunked")]);
        assert_eq!(&[0x40 | 57, 0x80 | 6], &res[..2]);
        assert_eq!("chunked", huff_decode(&res[2..]));
        assert_eq!(0, encoder.table.len());
    }

    #[test]
    fn test_update_max_size_combos() {
        let mut encoder = Encoder::default();
        assert!(encoder.size_update.is_none());
        assert_eq!(4096, encoder.table.max_size());

        encoder.update_max_size(4096); // Default size
        assert!(encoder.size_update.is_none());

        encoder.update_max_size(0);
        assert_eq!(Some(SizeUpdate::One(0)), encoder.size_update);

        encoder.update_max_size(100);
        assert_eq!(Some(SizeUpdate::Two(0, 100)), encoder.size_update);

        let mut encoder = Encoder::default();
        encoder.update_max_size(8000);
        assert_eq!(Some(SizeUpdate::One(8000)), encoder.size_update);

        encoder.update_max_size(100);
        assert_eq!(Some(SizeUpdate::One(100)), encoder.size_update);

        encoder.update_max_size(8000);
        assert_eq!(Some(SizeUpdate::Two(100, 8000)), encoder.size_update);

        encoder.update_max_size(4000);
        assert_eq!(Some(SizeUpdate::Two(100, 4000)), encoder.size_update);

        encoder.update_max_size(50);
        assert_eq!(Some(SizeUpdate::One(50)), encoder.size_update);
    }

    #[test]
    fn test_resizing_table() {
        let mut encoder = Encoder::default();

        // Add a header
        let _ = encode(&mut encoder, vec![header("foo", "bar")]);

        encoder.update_max_size(1);
        assert_eq!(1, encoder.table.len());

        let res = encode(&mut encoder, vec![method("GET")]);
        assert_eq!(&[32 | 1, 0x80 | 2], &res[..]);
        assert_eq!(0, encoder.table.len());

        let res = encode(&mut encoder, vec![header("foo", "bar")]);
        assert_eq!(0x40, res[0]);
        assert_eq!(0, encoder.table.len());

        encoder.update_max_size(100);
        let res = encode(&mut encoder, vec![header("foo", "bar")]);
        assert_eq!(&[32 | 31, 69, 0x40], &res[..3]);
        assert_eq!(1, encoder.table.len());

        encoder.update_max_size(0);
        let res = encode(&mut encoder, vec![header("foo", "bar")]);
        assert_eq!(&[32, 0x40], &res[..2]);
        assert_eq!(0, encoder.table.len());
    }

    #[test]
    fn test_decreasing_table_size_without_eviction() {
        let mut encoder = Encoder::default();

        // Add a header
        let _ = encode(&mut encoder, vec![header("foo", "bar")]);

        encoder.update_max_size(100);
        assert_eq!(1, encoder.table.len());

        let res = encode(&mut encoder, vec![header("foo", "bar")]);
        assert_eq!(&[32 | 31, 69, 0x80 | 62], &res[..]);
    }

    #[test]
    fn test_nameless_header() {
        let mut encoder = Encoder::default();

        let res = encode(
            &mut encoder,
            vec![
                Header::Field {
                    name: Some("hello".parse().unwrap()),
                    value: HeaderValue::from_bytes(b"world").unwrap(),
                },
                Header::Field {
                    name: None,
                    value: HeaderValue::from_bytes(b"zomg").unwrap(),
                },
            ],
        );

        assert_eq!(&[0x40, 0x80 | 4], &res[0..2]);
        assert_eq!("hello", huff_decode(&res[2..6]));
        assert_eq!(0x80 | 4, res[6]);
        assert_eq!("world", huff_decode(&res[7..11]));

        assert_eq!(&[0x40 | 62, 0x80 | 3], &res[11..13]);
        assert_eq!("zomg", huff_decode(&res[13..]));
        assert_eq!(2, encoder.table.len());
    }

    #[test]
    fn test_large_size_update() {
        let mut encoder = Encoder::default();

        encoder.update_max_size(1912930560);
        assert_eq!(Some(SizeUpdate::One(1912930560)), encoder.size_update);

        let mut dst = BytesMut::with_capacity(6);
        encoder.encode_size_updates(&mut dst);
        assert_eq!([63, 225, 129, 148, 144, 7], &dst[..]);
    }

    #[test]
    #[ignore]
    fn test_evicted_overflow() {
        // Not sure what the best way to do this is.
    }

    fn encode(e: &mut Encoder, hdrs: Vec<Header<Option<HeaderName>>>) -> BytesMut {
        let mut dst = BytesMut::with_capacity(1024);
        e.encode(hdrs, &mut dst);
        dst
    }

    fn method(s: &str) -> Header<Option<HeaderName>> {
        Header::Method(Method::from_bytes(s.as_bytes()).unwrap())
    }

    fn authority(s: &str) -> Header<Option<HeaderName>> {
        Header::Authority(BytesStr::from(s))
    }

    fn path(s: &str) -> Header<Option<HeaderName>> {
        Header::Path(BytesStr::from(s))
    }

    fn header(name: &str, val: &str) -> Header<Option<HeaderName>> {
        let name = HeaderName::from_bytes(name.as_bytes()).unwrap();
        let value = HeaderValue::from_bytes(val.as_bytes()).unwrap();

        Header::Field {
            name: Some(name),
            value,
        }
    }

    fn huff_decode(src: &[u8]) -> BytesMut {
        let mut buf = BytesMut::new();
        huffman::decode(src, &mut buf).unwrap()
    }
}
