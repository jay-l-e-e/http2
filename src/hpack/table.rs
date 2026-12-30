use super::Header;

use http::header;
use http::method::Method;

use std::collections::VecDeque;

#[derive(Debug)]
pub struct Table {
    entries: VecDeque<Header>,
    size: usize,
    max_size: usize,
}

#[derive(Debug, Copy, Clone, Eq, PartialEq)]
pub enum Index {
    Indexed(usize),
    Name(usize),
    NotIndexed,
}

const STATIC_TABLE_LENGTH: usize = 61;

const AUTHORITY_STATIC_INDEX: usize = 1;

const ACCEPT_CHARSET_STATIC_INDEX: usize = 15;

const FIRST_EMPTY_FIELD_STATIC_INDEX: usize = 17;

impl Table {
    pub fn new(max_size: usize, capacity: usize) -> Table {
        Table {
            entries: VecDeque::with_capacity(capacity),
            size: 0,
            max_size,
        }
    }

    pub fn max_size(&self) -> usize {
        self.max_size
    }

    fn find_dynamic(&self, check_entry: impl Fn(&Header) -> bool) -> Option<usize> {
        self.entries
            .iter()
            .position(check_entry)
            .map(|position| position + STATIC_TABLE_LENGTH + 1)
    }

    pub fn find(&self, header: &Header) -> Index {
        let static_index = index_static(header);

        if let Some((index, is_value_matched)) = static_index {
            if is_value_matched || check_static_value_empty(index, header) {
                return Index::Indexed(index);
            }
        }

        if let Some(index) =
            self.find_dynamic(|entry| entry.name() == header.name() && entry.value_eq(header))
        {
            return Index::Indexed(index);
        }

        if let Some((index, _)) = static_index {
            return Index::Name(index);
        }

        self.find_dynamic(|entry| entry.name() == header.name())
            .map_or(Index::NotIndexed, Index::Name)
    }

    pub fn insert(&mut self, header: Header) {
        let length = header.len();

        while self.size + length > self.max_size {
            match self.entries.pop_back() {
                Some(evicted) => self.size -= evicted.len(),
                None => return,
            }
        }

        self.size += length;
        self.entries.push_front(header);
    }

    pub fn resize(&mut self, max_size: usize) {
        self.max_size = max_size;

        while self.size > self.max_size {
            match self.entries.pop_back() {
                Some(evicted) => self.size -= evicted.len(),
                None => return,
            }
        }
    }
}

#[cfg(test)]
impl Table {
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn size(&self) -> usize {
        self.size
    }
}

fn check_static_value_empty(index: usize, header: &Header) -> bool {
    header.value_slice().is_empty()
        && (index == AUTHORITY_STATIC_INDEX
            || index == ACCEPT_CHARSET_STATIC_INDEX
            || index >= FIRST_EMPTY_FIELD_STATIC_INDEX)
}

fn index_static(header: &Header) -> Option<(usize, bool)> {
    match *header {
        Header::Field {
            ref name,
            ref value,
        } => match *name {
            header::ACCEPT_CHARSET => Some((15, false)),
            header::ACCEPT_ENCODING => {
                if value == "gzip, deflate" {
                    Some((16, true))
                } else {
                    Some((16, false))
                }
            }
            header::ACCEPT_LANGUAGE => Some((17, false)),
            header::ACCEPT_RANGES => Some((18, false)),
            header::ACCEPT => Some((19, false)),
            header::ACCESS_CONTROL_ALLOW_ORIGIN => Some((20, false)),
            header::AGE => Some((21, false)),
            header::ALLOW => Some((22, false)),
            header::AUTHORIZATION => Some((23, false)),
            header::CACHE_CONTROL => Some((24, false)),
            header::CONTENT_DISPOSITION => Some((25, false)),
            header::CONTENT_ENCODING => Some((26, false)),
            header::CONTENT_LANGUAGE => Some((27, false)),
            header::CONTENT_LENGTH => Some((28, false)),
            header::CONTENT_LOCATION => Some((29, false)),
            header::CONTENT_RANGE => Some((30, false)),
            header::CONTENT_TYPE => Some((31, false)),
            header::COOKIE => Some((32, false)),
            header::DATE => Some((33, false)),
            header::ETAG => Some((34, false)),
            header::EXPECT => Some((35, false)),
            header::EXPIRES => Some((36, false)),
            header::FROM => Some((37, false)),
            header::HOST => Some((38, false)),
            header::IF_MATCH => Some((39, false)),
            header::IF_MODIFIED_SINCE => Some((40, false)),
            header::IF_NONE_MATCH => Some((41, false)),
            header::IF_RANGE => Some((42, false)),
            header::IF_UNMODIFIED_SINCE => Some((43, false)),
            header::LAST_MODIFIED => Some((44, false)),
            header::LINK => Some((45, false)),
            header::LOCATION => Some((46, false)),
            header::MAX_FORWARDS => Some((47, false)),
            header::PROXY_AUTHENTICATE => Some((48, false)),
            header::PROXY_AUTHORIZATION => Some((49, false)),
            header::RANGE => Some((50, false)),
            header::REFERER => Some((51, false)),
            header::REFRESH => Some((52, false)),
            header::RETRY_AFTER => Some((53, false)),
            header::SERVER => Some((54, false)),
            header::SET_COOKIE => Some((55, false)),
            header::STRICT_TRANSPORT_SECURITY => Some((56, false)),
            header::TRANSFER_ENCODING => Some((57, false)),
            header::USER_AGENT => Some((58, false)),
            header::VARY => Some((59, false)),
            header::VIA => Some((60, false)),
            header::WWW_AUTHENTICATE => Some((61, false)),
            _ => None,
        },
        Header::Authority(_) => Some((1, false)),
        Header::Method(ref v) => match *v {
            Method::GET => Some((2, true)),
            Method::POST => Some((3, true)),
            _ => Some((2, false)),
        },
        Header::Scheme(ref v) => match &**v {
            "http" => Some((6, true)),
            "https" => Some((7, true)),
            _ => Some((6, false)),
        },
        Header::Path(ref v) => match &**v {
            "/" => Some((4, true)),
            "/index.html" => Some((5, true)),
            _ => Some((4, false)),
        },
        Header::Protocol(..) => None,
        Header::Status(ref v) => match u16::from(*v) {
            200 => Some((8, true)),
            204 => Some((9, true)),
            206 => Some((10, true)),
            304 => Some((11, true)),
            400 => Some((12, true)),
            404 => Some((13, true)),
            500 => Some((14, true)),
            _ => Some((8, false)),
        },
        Header::Malformed { .. } => None,
    }
}
