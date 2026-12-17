use super::{BytesStr, Header};
use http::{header, HeaderValue, Method, StatusCode};

pub(super) const COOKIE_CRUMB_SEPARATOR: u8 = b';';
pub(super) const COOKIE_CRUMB_SPACE: u8 = b' ';
pub(super) const COOKIE_TRIMMED_BYTES: &[u8] = b" \t";
pub(super) const STATIC_TABLE_LENGTH: usize = 61;
pub(super) const AUTHORITY_STATIC_INDEX: usize = 1;
pub(super) const ACCEPT_CHARSET_STATIC_INDEX: usize = 15;
pub(super) const FIRST_EMPTY_FIELD_STATIC_INDEX: usize = 17;
pub(super) const HUFF_FLAG: u8 = 0b1000_0000;
pub(super) const INDEXED: u8 = 0b1000_0000;
pub(super) const LITERAL_WITH_INDEXING: u8 = 0b0100_0000;
pub(super) const LITERAL_WITHOUT_INDEXING: u8 = 0b1111_0000;
pub(super) const LITERAL_NEVER_INDEXED: u8 = 0b0001_0000;
pub(super) const SIZE_UPDATE_MASK: u8 = 0b1110_0000;
pub(super) const SIZE_UPDATE: u8 = 0b0010_0000;
pub(super) const MAX_BYTES: usize = 6;
pub(super) const VARINT_MASK: u8 = 0b0111_1111;
pub(super) const VARINT_FLAG: u8 = 0b1000_0000;

pub(super) static STATIC_TABLE: [Header; STATIC_TABLE_LENGTH] = [
  // Index 1
  Header::Authority(BytesStr::from_static("")),
  // Index 2
  Header::Method(Method::GET),
  // Index 3
  Header::Method(Method::POST),
  // Index 4
  Header::Path(BytesStr::from_static("/")),
  // Index 5
  Header::Path(BytesStr::from_static("/index.html")),
  // Index 6
  Header::Scheme(BytesStr::from_static("http")),
  // Index 7
  Header::Scheme(BytesStr::from_static("https")),
  // Index 8
  Header::Status(StatusCode::OK),
  // Index 9
  Header::Status(StatusCode::NO_CONTENT),
  // Index 10
  Header::Status(StatusCode::PARTIAL_CONTENT),
  // Index 11
  Header::Status(StatusCode::NOT_MODIFIED),
  // Index 12
  Header::Status(StatusCode::BAD_REQUEST),
  // Index 13
  Header::Status(StatusCode::NOT_FOUND),
  // Index 14
  Header::Status(StatusCode::INTERNAL_SERVER_ERROR),
  // Index 15
  Header::Field {
    name: header::ACCEPT_CHARSET,
    value: HeaderValue::from_static(""),
  },
  // Index 16
  Header::Field {
    name: header::ACCEPT_ENCODING,
    value: HeaderValue::from_static("gzip, deflate"),
  },
  // Index 17
  Header::Field {
    name: header::ACCEPT_LANGUAGE,
    value: HeaderValue::from_static(""),
  },
  // Index 18
  Header::Field {
    name: header::ACCEPT_RANGES,
    value: HeaderValue::from_static(""),
  },
  // Index 19
  Header::Field {
    name: header::ACCEPT,
    value: HeaderValue::from_static(""),
  },
  // Index 20
  Header::Field {
    name: header::ACCESS_CONTROL_ALLOW_ORIGIN,
    value: HeaderValue::from_static(""),
  },
  // Index 21
  Header::Field {
    name: header::AGE,
    value: HeaderValue::from_static(""),
  },
  // Index 22
  Header::Field {
    name: header::ALLOW,
    value: HeaderValue::from_static(""),
  },
  // Index 23
  Header::Field {
    name: header::AUTHORIZATION,
    value: HeaderValue::from_static(""),
  },
  // Index 24
  Header::Field {
    name: header::CACHE_CONTROL,
    value: HeaderValue::from_static(""),
  },
  // Index 25
  Header::Field {
    name: header::CONTENT_DISPOSITION,
    value: HeaderValue::from_static(""),
  },
  // Index 26
  Header::Field {
    name: header::CONTENT_ENCODING,
    value: HeaderValue::from_static(""),
  },
  // Index 27
  Header::Field {
    name: header::CONTENT_LANGUAGE,
    value: HeaderValue::from_static(""),
  },
  // Index 28
  Header::Field {
    name: header::CONTENT_LENGTH,
    value: HeaderValue::from_static(""),
  },
  // Index 29
  Header::Field {
    name: header::CONTENT_LOCATION,
    value: HeaderValue::from_static(""),
  },
  // Index 30
  Header::Field {
    name: header::CONTENT_RANGE,
    value: HeaderValue::from_static(""),
  },
  // Index 31
  Header::Field {
    name: header::CONTENT_TYPE,
    value: HeaderValue::from_static(""),
  },
  // Index 32
  Header::Field {
    name: header::COOKIE,
    value: HeaderValue::from_static(""),
  },
  // Index 33
  Header::Field {
    name: header::DATE,
    value: HeaderValue::from_static(""),
  },
  // Index 34
  Header::Field {
    name: header::ETAG,
    value: HeaderValue::from_static(""),
  },
  // Index 35
  Header::Field {
    name: header::EXPECT,
    value: HeaderValue::from_static(""),
  },
  // Index 36
  Header::Field {
    name: header::EXPIRES,
    value: HeaderValue::from_static(""),
  },
  // Index 37
  Header::Field {
    name: header::FROM,
    value: HeaderValue::from_static(""),
  },
  // Index 38
  Header::Field {
    name: header::HOST,
    value: HeaderValue::from_static(""),
  },
  // Index 39
  Header::Field {
    name: header::IF_MATCH,
    value: HeaderValue::from_static(""),
  },
  // Index 40
  Header::Field {
    name: header::IF_MODIFIED_SINCE,
    value: HeaderValue::from_static(""),
  },
  // Index 41
  Header::Field {
    name: header::IF_NONE_MATCH,
    value: HeaderValue::from_static(""),
  },
  // Index 42
  Header::Field {
    name: header::IF_RANGE,
    value: HeaderValue::from_static(""),
  },
  // Index 43
  Header::Field {
    name: header::IF_UNMODIFIED_SINCE,
    value: HeaderValue::from_static(""),
  },
  // Index 44
  Header::Field {
    name: header::LAST_MODIFIED,
    value: HeaderValue::from_static(""),
  },
  // Index 45
  Header::Field {
    name: header::LINK,
    value: HeaderValue::from_static(""),
  },
  // Index 46
  Header::Field {
    name: header::LOCATION,
    value: HeaderValue::from_static(""),
  },
  // Index 47
  Header::Field {
    name: header::MAX_FORWARDS,
    value: HeaderValue::from_static(""),
  },
  // Index 48
  Header::Field {
    name: header::PROXY_AUTHENTICATE,
    value: HeaderValue::from_static(""),
  },
  // Index 49
  Header::Field {
    name: header::PROXY_AUTHORIZATION,
    value: HeaderValue::from_static(""),
  },
  // Index 50
  Header::Field {
    name: header::RANGE,
    value: HeaderValue::from_static(""),
  },
  // Index 51
  Header::Field {
    name: header::REFERER,
    value: HeaderValue::from_static(""),
  },
  // Index 52
  Header::Field {
    name: header::REFRESH,
    value: HeaderValue::from_static(""),
  },
  // Index 53
  Header::Field {
    name: header::RETRY_AFTER,
    value: HeaderValue::from_static(""),
  },
  // Index 54
  Header::Field {
    name: header::SERVER,
    value: HeaderValue::from_static(""),
  },
  // Index 55
  Header::Field {
    name: header::SET_COOKIE,
    value: HeaderValue::from_static(""),
  },
  // Index 56
  Header::Field {
    name: header::STRICT_TRANSPORT_SECURITY,
    value: HeaderValue::from_static(""),
  },
  // Index 57
  Header::Field {
    name: header::TRANSFER_ENCODING,
    value: HeaderValue::from_static(""),
  },
  // Index 58
  Header::Field {
    name: header::USER_AGENT,
    value: HeaderValue::from_static(""),
  },
  // Index 59
  Header::Field {
    name: header::VARY,
    value: HeaderValue::from_static(""),
  },
  // Index 60
  Header::Field {
    name: header::VIA,
    value: HeaderValue::from_static(""),
  },
  // Index 61
  Header::Field {
    name: header::WWW_AUTHENTICATE,
    value: HeaderValue::from_static(""),
  },
];
