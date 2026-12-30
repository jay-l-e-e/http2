//! What a client does with each frame that a server gets wrong.

use futures::{FutureExt, StreamExt};
use h2_support::prelude::*;
use std::sync::Arc;

const SETTINGS: u8 = 4;
const WINDOW_LIMIT: u32 = (1 << 31) - 1;

fn frame(kind: u8, flags: u8, id: u32, payload: &[u8]) -> Vec<u8> {
    let mut bytes = frame_head(payload.len(), kind, flags, id);
    bytes.extend_from_slice(payload);
    bytes
}

fn frame_head(length: usize, kind: u8, flags: u8, id: u32) -> Vec<u8> {
    let mut bytes = (length as u32).to_be_bytes()[1..].to_vec();
    bytes.extend_from_slice(&[kind, flags]);
    bytes.extend_from_slice(&id.to_be_bytes());
    bytes
}

fn setting(id: u8, value: u32) -> Vec<u8> {
    let mut payload = vec![0, id];
    payload.extend_from_slice(&value.to_be_bytes());
    frame(SETTINGS, 0, 0, &payload)
}

fn window_update(id: u32, increment: u32) -> Vec<u8> {
    frame(8, 0, id, &increment.to_be_bytes())
}

/// A header block of literals that need no table.
fn block(fields: &[(&str, &str)]) -> Vec<u8> {
    let mut bytes = Vec::new();
    for (name, value) in fields {
        bytes.extend_from_slice(&[0, name.len() as u8]);
        bytes.extend_from_slice(name.as_bytes());
        bytes.push(value.len() as u8);
        bytes.extend_from_slice(value.as_bytes());
    }
    bytes
}

fn headers(id: u32, is_end: bool, fields: &[(&str, &str)]) -> Vec<u8> {
    frame(1, 0x4 | u8::from(is_end), id, &block(fields))
}

fn get(id: u32) -> frames::Mock<frame::Headers> {
    frames::headers(id)
        .request("GET", "https://example.com/")
        .eos()
}

#[tokio::test]
async fn a_frame_that_breaks_the_connection_is_named_in_goaway() {
    h2_support::trace_init!();

    let protocol = Reason::PROTOCOL_ERROR;
    let size = Reason::FRAME_SIZE_ERROR;
    let compression = Reason::COMPRESSION_ERROR;
    let flow_control = Reason::FLOW_CONTROL_ERROR;
    let framer = |number: u8, name: &str| format!("Framer error: {} ({}).", number, name);
    let hpack = |payload: &[u8]| frame(1, 0x5, 1, payload);
    let open_block = frame(1, 0, 1, b"\x88");
    let overlong = b"\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff";

    let stream_id = (protocol, framer(1, "INVALID_STREAM_ID"));
    let control = (protocol, framer(2, "INVALID_CONTROL_FRAME"));
    let too_large = (size, framer(3, "CONTROL_PAYLOAD_TOO_LARGE"));
    let padding = (protocol, framer(5, "INVALID_PADDING"));
    let data_flags = (protocol, framer(6, "INVALID_DATA_FRAME_FLAGS"));
    let unexpected = (protocol, framer(7, "UNEXPECTED_FRAME"));
    let control_size = (size, framer(9, "INVALID_CONTROL_FRAME_SIZE"));
    let not_allowed = (
        compression,
        framer(21, "HPACK_DYNAMIC_TABLE_SIZE_UPDATE_NOT_ALLOWED"),
    );

    let cases: Vec<(Vec<u8>, usize, (Reason, String))> = vec![
        // The stream
        (frame(0, 0, 0, b"a"), 0, stream_id.clone()),
        (frame(1, 0x4, 0, b"\x88"), 0, stream_id.clone()),
        (frame(2, 0, 0, b"\0\0\0\x01\0"), 0, stream_id.clone()),
        (frame(3, 0, 0, b"\0\0\0\0"), 0, stream_id.clone()),
        (frame(4, 0, 1, b""), 0, stream_id.clone()),
        (frame(5, 0x4, 0, b"\0\0\0\x02\x82"), 0, stream_id.clone()),
        (frame(6, 0, 1, b"12345678"), 0, stream_id.clone()),
        (frame(7, 0, 1, b"\0\0\0\0\0\0\0\0"), 0, stream_id.clone()),
        (frame(9, 0x4, 0, b"\x88"), 0, stream_id.clone()),
        (frame(16, 0, 1, b"\0\0\0\x01"), 0, stream_id.clone()),
        (frame(16, 0, 0, b"\0\0\0\0"), 0, stream_id),
        // The payload
        (frame(5, 0x4, 1, b"\0\0\0\0\x82"), 0, control.clone()),
        (frame(7, 0, 0, b"1234567"), 0, control.clone()),
        (frame(10, 0, 0, b"\0"), 0, control.clone()),
        (frame(10, 0, 0, b"\0\x02h"), 0, control.clone()),
        (frame(12, 0, 2, b""), 0, control.clone()),
        (frame(99, 0, 2, b""), 0, control.clone()),
        (frame(99, 0, 5, b""), 0, control.clone()),
        (b"HTTP/1.1 400 Bad Request\r\n\r\n".to_vec(), 0, control),
        (frame_head(16_385, 1, 0x4, 1), 0, too_large.clone()),
        (frame_head(16_385, 6, 0, 0), 0, too_large.clone()),
        (frame_head(16_385, 99, 0, 0), 0, too_large),
        (
            frame_head(16_385, 0, 0, 1),
            0,
            (size, framer(10, "OVERSIZED_PAYLOAD")),
        ),
        // The length arrives before the rest of the head
        (
            frame_head(16_385, 0, 0, 1)[..5].to_vec(),
            0,
            (size, String::new()),
        ),
        (frame(0, 0x8, 1, b"\x02a"), 0, padding.clone()),
        (frame(1, 0xc, 1, b""), 0, padding.clone()),
        (frame(1, 0xc, 1, b"\x02\x88"), 0, padding.clone()),
        (frame(5, 0xc, 1, b"\x05\0\0\0\x02"), 0, padding),
        (frame(0, 0x8, 1, b""), 0, data_flags.clone()),
        (frame(0, 0x2, 1, b"a"), 0, data_flags),
        (frame(1, 0x24, 1, b"\0\0\0\0"), 0, control_size.clone()),
        (frame(2, 0, 1, b"\0\0\0\0"), 0, control_size.clone()),
        (frame(3, 0, 1, b"123"), 0, control_size.clone()),
        (frame(4, 0, 0, b"12345"), 1, control_size.clone()),
        (frame(4, 0x1, 0, b"123456"), 0, control_size.clone()),
        (frame(5, 0x4, 1, b"\0\0\0"), 0, control_size.clone()),
        (frame(6, 0, 0, b"1234567"), 0, control_size.clone()),
        (frame(8, 0, 1, b"123"), 0, control_size.clone()),
        (frame(16, 0, 0, b"\0\0\0"), 0, control_size),
        // The order
        (frame(9, 0x4, 1, b"\x88"), 0, unexpected.clone()),
        (
            [open_block.clone(), frame(6, 0, 0, b"12345678")].concat(),
            0,
            unexpected.clone(),
        ),
        (
            [open_block.clone(), frame(99, 0, 0, b"")].concat(),
            0,
            unexpected.clone(),
        ),
        (
            [open_block.clone(), frame(9, 0x4, 3, b"")].concat(),
            0,
            unexpected,
        ),
        // The header block
        (
            hpack(overlong),
            0,
            (compression, framer(11, "HPACK_INDEX_VARINT_ERROR")),
        ),
        (
            hpack(&[b"\x40\x7f", &overlong[..]].concat()),
            0,
            (compression, framer(12, "HPACK_NAME_LENGTH_VARINT_ERROR")),
        ),
        (
            hpack(&[b"\x40\x01a\x7f", &overlong[..]].concat()),
            0,
            (compression, framer(13, "HPACK_VALUE_LENGTH_VARINT_ERROR")),
        ),
        (
            hpack(b"\x40\x7f\x80\x80\x80\x10"),
            0,
            (compression, framer(14, "HPACK_NAME_TOO_LONG")),
        ),
        (
            hpack(b"\x40\x01a\x7f\x80\x80\x80\x10"),
            0,
            (compression, framer(15, "HPACK_VALUE_TOO_LONG")),
        ),
        (
            hpack(b"\x40\x84\xff\xff\xff\xff\x01a"),
            0,
            (compression, framer(16, "HPACK_NAME_HUFFMAN_ERROR")),
        ),
        (
            hpack(b"\x40\x01a\x84\xff\xff\xff\xff"),
            0,
            (compression, framer(17, "HPACK_VALUE_HUFFMAN_ERROR")),
        ),
        (
            hpack(b"\x80"),
            0,
            (compression, framer(19, "HPACK_INVALID_INDEX")),
        ),
        (
            hpack(b"\x7f\x80\x01\x01a"),
            0,
            (compression, framer(20, "HPACK_INVALID_NAME_INDEX")),
        ),
        (hpack(b"\x88\x20"), 0, not_allowed.clone()),
        (hpack(b"\x20\x20\x20\x88"), 0, not_allowed.clone()),
        (
            [open_block, frame(9, 0x4, 1, b"\x20")].concat(),
            0,
            not_allowed,
        ),
        (
            hpack(b"\x3f\xff\xff\x03\x88"),
            0,
            (
                compression,
                framer(
                    23,
                    "HPACK_DYNAMIC_TABLE_SIZE_UPDATE_IS_ABOVE_ACKNOWLEDGED_SETTING",
                ),
            ),
        ),
        (
            hpack(b"\x40"),
            0,
            (compression, framer(24, "HPACK_TRUNCATED_BLOCK")),
        ),
        // The session
        (
            frame(5, 0x4, 1, b"\0\0\0\x02\x82"),
            0,
            (protocol, "PUSH_PROMISE received".into()),
        ),
        (
            frame(5, 0x4, 7, b"\0\0\0\x02"),
            0,
            (protocol, "PUSH_PROMISE received".into()),
        ),
        (
            frame(6, 0x1, 0, b"12345678"),
            0,
            (protocol, "Unexpected PING ACK.".into()),
        ),
        (
            window_update(0, 0),
            0,
            (
                protocol,
                "Received WINDOW_UPDATE with an invalid delta_window_size 0".into(),
            ),
        ),
        (
            window_update(0, WINDOW_LIMIT),
            0,
            (
                protocol,
                "Received WINDOW_UPDATE [delta: 2147483647] for session overflows \
                 session_send_window_size_ [current: 65535]"
                    .into(),
            ),
        ),
        (
            [window_update(1, WINDOW_LIMIT - 65_535), setting(4, 65_536)].concat(),
            1,
            (
                flow_control,
                "New spdy::SETTINGS_INITIAL_WINDOW_SIZE value overflows flow control window of \
                 stream 1."
                    .into(),
            ),
        ),
        (
            setting(8, 2),
            1,
            (
                protocol,
                "Invalid value for spdy::SETTINGS_ENABLE_CONNECT_PROTOCOL.".into(),
            ),
        ),
        (
            [setting(8, 1), setting(8, 0)].concat(),
            2,
            (
                protocol,
                "Invalid value for spdy::SETTINGS_ENABLE_CONNECT_PROTOCOL.".into(),
            ),
        ),
        (
            setting(9, 2),
            1,
            (
                protocol,
                "Invalid value for spdy::SETTINGS_DEPRECATE_HTTP2_PRIORITIES.".into(),
            ),
        ),
        (
            setting(9, 1),
            1,
            (
                protocol,
                "spdy::SETTINGS_DEPRECATE_HTTP2_PRIORITIES value changed after first SETTINGS \
                 frame."
                    .into(),
            ),
        ),
    ];

    for (index, (bytes, acknowledgements, (reason, description))) in cases.into_iter().enumerate() {
        println!("case {}: {:?}, {}", index, reason, description);
        let (io, mut srv) = mock::new();

        let srv = async move {
            let settings = srv.assert_client_handshake().await;
            assert_frame_eq(settings, frames::settings().disable_push());
            srv.recv_frame(get(1)).await;
            srv.send_bytes(&bytes).await;
            for _ in 0..acknowledgements {
                srv.recv_frame(frames::settings_ack()).await;
            }
            srv.recv_frame(frames::go_away(0).reason(reason).data(description))
                .await;
        };

        let client = async move {
            let (mut client, conn) = client::Builder::new()
                .enable_push(false)
                .handshake::<_, Bytes>(io)
                .await
                .expect("handshake");
            let response = client.get("https://example.com/");
            let (response, connection) = join(response, conn).await;
            assert_eq!(response.unwrap_err().reason(), Some(reason));
            assert_eq!(connection.unwrap_err().reason(), Some(reason));
        };

        join(srv, client).await;
    }
}

#[tokio::test]
async fn a_frame_that_breaks_its_stream_resets_it_alone() {
    h2_support::trace_init!();

    let answer = headers(1, false, &[(":status", "200")]);
    let whole_answer = headers(1, true, &[(":status", "200")]);
    let trailers = headers(1, false, &[("a", "b")]);
    let last_trailers = headers(1, true, &[("a", "b")]);
    let data = frame(0, 0, 1, b"data");
    let last_data = frame(0, 0x1, 1, b"data");
    let end = frame(0, 0x1, 1, b"");
    let protocol = Reason::PROTOCOL_ERROR;

    // Whether the request is still being sent, the frames and the reason.
    let cases = vec![
        // The head
        (false, headers(1, true, &[("a", "b")]), protocol),
        (false, headers(1, true, &[(":status", "abc")]), protocol),
        (false, headers(1, true, &[(":status", "103")]), protocol),
        (
            false,
            headers(1, true, &[(":status", "200"), ("transfer-encoding", "a")]),
            protocol,
        ),
        // The order
        (false, data.clone(), protocol),
        (false, end.clone(), protocol),
        (
            false,
            [answer.clone(), trailers.clone(), trailers.clone()].concat(),
            protocol,
        ),
        (
            false,
            [answer.clone(), trailers.clone(), last_trailers.clone()].concat(),
            protocol,
        ),
        (
            false,
            [answer.clone(), trailers.clone(), data.clone()].concat(),
            protocol,
        ),
        (
            false,
            [answer.clone(), trailers, last_data].concat(),
            protocol,
        ),
        (
            true,
            [whole_answer.clone(), data].concat(),
            Reason::STREAM_CLOSED,
        ),
        (
            true,
            [whole_answer.clone(), end].concat(),
            Reason::STREAM_CLOSED,
        ),
        (
            true,
            [whole_answer, last_trailers].concat(),
            Reason::STREAM_CLOSED,
        ),
        // The window
        (false, window_update(1, 0), Reason::FLOW_CONTROL_ERROR),
        (
            false,
            window_update(1, WINDOW_LIMIT),
            Reason::FLOW_CONTROL_ERROR,
        ),
        (
            true,
            window_update(1, WINDOW_LIMIT),
            Reason::FLOW_CONTROL_ERROR,
        ),
    ];

    for (index, (is_sending, bytes, reason)) in cases.into_iter().enumerate() {
        println!("case {}: {:?}", index, reason);
        let (io, mut srv) = mock::new();

        let srv = async move {
            let settings = srv.assert_client_handshake().await;
            assert_default_settings!(settings);
            let request = frames::headers(1).request("GET", "https://example.com/");
            srv.recv_frame(if is_sending { request } else { request.eos() })
                .await;
            srv.send_bytes(&bytes).await;
            srv.recv_frame(frames::reset(1).reason(reason)).await;
            srv.recv_frame(get(3)).await;
            srv.send_frame(frames::headers(3).response(200).eos()).await;
        };

        let client = async move {
            let (mut client, mut conn) = client::handshake(io).await.expect("handshake");
            let request = Request::get("https://example.com/").body(()).unwrap();
            let (response, _stream) = client.send_request(request, !is_sending).unwrap();
            let error = conn
                .drive(async {
                    match response.await {
                        Ok(response) => util::concat(response.into_body()).await.unwrap_err(),
                        Err(error) => error,
                    }
                })
                .await;
            assert_eq!(error.reason(), Some(reason));

            let response = conn.drive(client.get("https://example.com/")).await;
            assert_eq!(response.unwrap().status(), StatusCode::OK);
        };

        join(srv, client).await;
    }
}

#[tokio::test]
async fn a_frame_that_breaks_no_rule_of_chrome_is_ignored() {
    h2_support::trace_init!();

    // The frames and how many SETTINGS are among them.
    let cases = vec![
        // DATA without content
        (frame(0, 0, 1, b""), 0),
        (frame(0, 0x8, 1, b"\x01\0"), 0),
        // Streams that depend on themselves
        (frame(2, 0, 1, b"\0\0\0\x01\0"), 0),
        (frame(1, 0x24, 1, b"\0\0\0\x01\0\x08\x03103"), 0),
        // SETTINGS
        (setting(2, 2), 1),
        (setting(5, 1), 1),
        (setting(5, 1 << 24), 1),
        (setting(4, 1 << 31), 1),
        (setting(99, 7), 1),
        (frame(4, 0x1, 0, b""), 0),
        // Unknown frames
        (frame(12, 0, 0, b"\0\x03a.b"), 0),
        (frame(99, 0xff, 0, b"abc"), 0),
        (frame(99, 0xff, 1, b"abc"), 0),
        (frame(99, 0xff, 3, b"abc"), 0),
        (frame(16, 0, 0, b"\0\0\0\x01u=1"), 0),
        // Header fields of an HTTP/1.1 connection
        (
            headers(1, false, &[(":status", "103"), ("transfer-encoding", "a")]),
            0,
        ),
        (
            headers(1, false, &[(":status", "100"), ("connection", "a")]),
            0,
        ),
    ];

    for (index, (bytes, acknowledgements)) in cases.into_iter().enumerate() {
        println!("case {}", index);
        let (io, mut srv) = mock::new();

        let srv = async move {
            let settings = srv.assert_client_handshake().await;
            assert_default_settings!(settings);
            srv.recv_frame(get(1)).await;
            srv.send_bytes(&bytes).await;
            for _ in 0..acknowledgements {
                srv.recv_frame(frames::settings_ack()).await;
            }
            srv.ping_pong([1; 8]).await;
            srv.send_frame(frames::headers(1).response(200).eos()).await;
        };

        let client = async move {
            let (mut client, mut conn) = client::handshake(io).await.expect("handshake");
            let response = conn.drive(client.get("https://example.com/")).await;
            assert_eq!(response.expect("response").status(), StatusCode::OK);
        };

        join(srv, client).await;
    }
}

#[tokio::test]
async fn frames_of_a_stream_that_is_not_active_are_ignored() {
    h2_support::trace_init!();

    let malformed: &[(&str, &str)] = &[(":status", "200"), ("A", "b")];

    // A stream that is finished, one of the server and two that are unused.
    for id in [1, 2, 3, 5] {
        for bytes in [
            headers(id, false, &[(":status", "200")]),
            headers(id, true, &[("a", "b")]),
            frame(0, 0, id, b"data"),
            frame(0, 0x1, id, b""),
            frame(3, 0, id, b"\0\0\0\x08"),
            window_update(id, 1),
            window_update(id, 0),
            window_update(id, WINDOW_LIMIT),
            headers(id, true, malformed),
        ] {
            println!("stream {}, {:?}", id, bytes);
            let is_malformed = bytes == headers(id, true, malformed);
            let (io, mut srv) = mock::new();

            let srv = async move {
                let settings = srv.assert_client_handshake().await;
                assert_default_settings!(settings);
                srv.recv_frame(get(1)).await;
                srv.send_frame(frames::headers(1).response(200)).await;
                srv.send_frame(frames::data(1, "answer").eos()).await;
                srv.send_bytes(&bytes).await;
                if is_malformed {
                    srv.recv_frame(frames::reset(id).protocol_error()).await;
                }
                srv.ping_pong([1; 8]).await;
                srv.recv_frame(get(3)).await;
                srv.send_frame(frames::headers(3).response(204).eos()).await;
            };

            let client = async move {
                let (mut client, mut conn) = client::handshake(io).await.expect("handshake");
                let first = client.get("https://example.com/");
                let first = conn.drive(first).await.expect("first");
                conn.drive(idle_ms(2)).await;
                let second = conn.drive(client.get("https://example.com/")).await;
                assert_eq!(second.expect("second").status(), StatusCode::NO_CONTENT);
                assert_eq!(util::concat(first.into_body()).await.unwrap(), "answer");
            };

            join(srv, client).await;
        }
    }
}

#[tokio::test]
async fn ignored_data_gives_the_window_of_the_connection_back() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();

    let srv = async move {
        let settings = srv.assert_client_handshake().await;
        assert_default_settings!(settings);
        srv.recv_frame(get(1)).await;
        for _ in 0..3 {
            srv.send_frame(frames::data(5, vec![0; 16_384])).await;
            srv.send_frame(frames::data(5, vec![0; 16_384])).await;
            srv.recv_frame(frames::window_update(0, 32_768)).await;
        }
        srv.send_frame(frames::headers(1).response(200).eos()).await;
    };

    let client = async move {
        let (mut client, mut conn) = client::handshake(io).await.expect("handshake");
        let response = conn.drive(client.get("https://example.com/")).await;
        assert_eq!(response.expect("response").status(), StatusCode::OK);
    };

    join(srv, client).await;
}

#[tokio::test]
async fn padding_without_content_gives_both_windows_back() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();
    let mut padding = vec![0; 256];
    padding[0] = 255;

    let srv = async move {
        let settings = srv.assert_client_handshake().await;
        assert_default_settings!(settings);
        srv.recv_frame(get(1)).await;
        for is_answered in [false, true] {
            for _ in 0..128 {
                srv.send_bytes(&frame(0, 0x8, 1, &padding)).await;
            }
            srv.recv_frame(frames::window_update(0, 32_768)).await;
            srv.recv_frame(frames::window_update(1, 32_768)).await;
            if !is_answered {
                srv.send_frame(frames::headers(1).response(200)).await;
            }
        }
        srv.send_frame(frames::data(1, "answer").eos()).await;
    };

    let client = async move {
        let (mut client, mut conn) = client::handshake(io).await.expect("handshake");
        let response = conn.drive(client.get("https://example.com/")).await;
        let mut body = response.expect("response").into_body();
        assert_eq!(conn.drive(body.data()).await.unwrap().unwrap(), "answer");
        assert!(body.data().await.is_none());
    };

    join(srv, client).await;
}

#[tokio::test]
async fn the_window_of_a_finished_answer_is_updated_while_the_request_is_sent() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();

    let srv = async move {
        let settings = srv.assert_client_handshake().await;
        assert_default_settings!(settings);
        srv.recv_frame(frames::headers(1).request("POST", "https://example.com/"))
            .await;
        srv.send_frame(frames::headers(1).response(200)).await;
        srv.send_frame(frames::data(1, vec![0; 16_384])).await;
        srv.send_frame(frames::data(1, vec![0; 16_384]).eos()).await;
        srv.recv_frame(frames::window_update(0, 32_768)).await;
        srv.recv_frame(frames::window_update(1, 32_768)).await;
        srv.recv_frame(frames::data(1, "").eos()).await;
    };

    let client = async move {
        let (mut client, mut conn) = client::handshake(io).await.expect("handshake");
        let request = Request::post("https://example.com/").body(()).unwrap();
        let (response, mut stream) = client.send_request(request, false).unwrap();
        let mut body = conn.drive(response).await.expect("response").into_body();
        conn.drive(idle_ms(2)).await;
        while let Some(chunk) = body.data().await {
            let length = chunk.expect("chunk").len();
            body.flow_control().release_capacity(length).unwrap();
        }
        conn.drive(idle_ms(2)).await;
        stream.send_data(Bytes::new(), true).unwrap();
        drop((client, stream, body));
        conn.await.expect("connection");
    };

    join(srv, client).await;
}

#[tokio::test]
async fn a_header_list_is_limited_as_in_chrome() {
    h2_support::trace_init!();

    let status = (":status", "200");
    let (at_limit, beyond_limit) = ("b".repeat(25), "b".repeat(26));
    let too_long = "b".repeat(101);

    let cases = vec![
        (block(&[status, ("a", &at_limit)]), None),
        (block(&[status, (":a", &at_limit[1..])]), None),
        (
            block(&[status, ("a", &beyond_limit)]),
            Some(Reason::PROTOCOL_ERROR),
        ),
        (
            block(&[status, (":a", &at_limit)]),
            Some(Reason::PROTOCOL_ERROR),
        ),
        (block(&vec![("a", "b"); 100]), Some(Reason::PROTOCOL_ERROR)),
        (
            block(&[status, ("a", &too_long)]),
            Some(Reason::COMPRESSION_ERROR),
        ),
    ];

    for (index, (block, reason)) in cases.into_iter().enumerate() {
        println!("case {}: {:?}", index, reason);
        let (io, mut srv) = mock::new();

        let srv = async move {
            let settings = srv.assert_client_handshake().await;
            assert_frame_eq(settings, frames::settings().max_header_list_size(100));
            srv.recv_frame(get(1)).await;
            srv.send_bytes(&frame(1, 0x5, 1, &block)).await;
            match reason {
                None => {}
                Some(Reason::PROTOCOL_ERROR) => {
                    srv.recv_frame(frames::reset(1).protocol_error()).await;
                }
                Some(reason) => {
                    srv.recv_frame(
                        frames::go_away(0)
                            .reason(reason)
                            .data("Framer error: 15 (HPACK_VALUE_TOO_LONG)."),
                    )
                    .await;
                }
            }
        };

        let client = async move {
            let (mut client, mut conn) = client::Builder::new()
                .max_header_list_size(100)
                .handshake::<_, Bytes>(io)
                .await
                .expect("handshake");
            let request = Request::get("https://example.com/").body(()).unwrap();
            let (response, _) = client.send_request(request, true).unwrap();
            let result = conn.drive(response).await;
            assert_eq!(result.err().and_then(|error| error.reason()), reason);
        };

        join(srv, client).await;
    }
}

#[tokio::test]
async fn a_header_block_may_come_in_any_number_of_frames() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();
    let value = "b".repeat(100);

    let srv = async move {
        let settings = srv.assert_client_handshake().await;
        assert_frame_eq(settings, frames::settings().max_header_list_size(20_000));
        srv.recv_frame(get(1)).await;
        srv.send_bytes(&frame(1, 0x1, 1, &block(&[(":status", "200")])))
            .await;
        for _ in 0..20 {
            for byte in block(&[("a", &value)]) {
                srv.send_bytes(&frame(9, 0, 1, &[byte])).await;
            }
        }
        srv.send_bytes(&frame(9, 0x4, 1, b"")).await;
    };

    let client = async move {
        let (mut client, mut conn) = client::Builder::new()
            .max_header_list_size(20_000)
            .handshake::<_, Bytes>(io)
            .await
            .expect("handshake");
        let request = Request::get("https://example.com/").body(()).unwrap();
        let (response, _) = client.send_request(request, true).unwrap();
        let response = conn.drive(response).await.expect("response");
        assert_eq!(response.headers().get_all("a").iter().count(), 20);
    };

    join(srv, client).await;
}

#[tokio::test]
async fn trailers_may_carry_what_a_head_may_not() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();

    let srv = async move {
        let settings = srv.assert_client_handshake().await;
        assert_default_settings!(settings);
        srv.recv_frame(get(1)).await;
        srv.send_frame(frames::headers(1).response(200)).await;
        srv.send_bytes(&headers(
            1,
            true,
            &[
                (":status", "abc"),
                (":path", "/"),
                (":path", "/"),
                ("connection", "close"),
                ("transfer-encoding", "chunked"),
            ],
        ))
        .await;
    };

    let client = async move {
        let (mut client, mut conn) = client::handshake(io).await.expect("handshake");
        let response = client.get("https://example.com/");
        let mut body = conn.drive(response).await.unwrap().into_body();
        assert!(conn.drive(body.data()).await.is_none());
        let trailers = body.trailers().await.unwrap().unwrap();
        assert_eq!(trailers["connection"], "close");
        assert_eq!(trailers["transfer-encoding"], "chunked");
    };

    join(srv, client).await;
}

#[tokio::test]
async fn one_header_block_after_the_end_is_ignored_while_the_request_is_sent() {
    h2_support::trace_init!();

    for is_repeated in [false, true] {
        let (io, mut srv) = mock::new();

        let srv = async move {
            let settings = srv.assert_client_handshake().await;
            assert_default_settings!(settings);
            srv.recv_frame(frames::headers(1).request("POST", "https://example.com/"))
                .await;
            srv.send_frame(frames::headers(1).response(200)).await;
            srv.send_frame(frames::data(1, "answer").eos()).await;
            srv.send_bytes(&headers(1, false, &[("a", "b")])).await;
            srv.send_frame(frames::data(1, "")).await;
            srv.ping_pong([1; 8]).await;
            if is_repeated {
                srv.send_bytes(&headers(1, false, &[("a", "b")])).await;
                srv.recv_frame(frames::reset(1).protocol_error()).await;
            } else {
                srv.recv_frame(frames::data(1, "").eos()).await;
            }
            idle_ms(10).await;
        };

        let client = async move {
            let (mut client, mut conn) = client::handshake(io).await.expect("handshake");
            let request = Request::post("https://example.com/").body(()).unwrap();
            let (response, mut stream) = client.send_request(request, false).unwrap();
            let response = conn.drive(response).await.expect("response");
            conn.drive(idle_ms(2)).await;
            if !is_repeated {
                stream.send_data(Bytes::new(), true).unwrap();
            }
            let body = conn.drive(util::concat(response.into_body())).await;
            if is_repeated {
                assert_eq!(body.unwrap_err().reason(), Some(Reason::PROTOCOL_ERROR));
            } else {
                assert_eq!(body.unwrap(), "answer");
            }
            drop((client, stream));
            conn.await.expect("connection");
        };

        join(srv, client).await;
    }
}

#[tokio::test]
async fn own_settings_hold_before_their_acknowledgement() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();

    let srv = async move {
        srv.send_frame(frames::settings()).await;
        srv.read_preface().await.unwrap();
        let _settings = assert_settings!(srv.next().await.unwrap().unwrap());
        srv.recv_frame(frames::window_update(0, 200_000 - 65_535))
            .await;
        srv.recv_frame(frames::settings_ack()).await;
        srv.recv_frame(get(1)).await;
        // A size of the dynamic table and a window beyond the defaults
        srv.send_bytes(&frame(1, 0x4, 1, b"\x3f\xe1\xff\x03\x88"))
            .await;
        for _ in 0..5 {
            srv.send_frame(frames::data(1, vec![0; 16_384])).await;
        }
        srv.send_frame(frames::data(1, "").eos()).await;
    };

    let client = async move {
        let (mut client, mut conn) = client::Builder::new()
            .header_table_size(65_536)
            .initial_window_size(200_000)
            .initial_connection_window_size(200_000)
            .handshake::<_, Bytes>(io)
            .await
            .expect("handshake");
        let request = Request::get("https://example.com/").body(()).unwrap();
        let (response, _) = client.send_request(request, true).unwrap();
        let response = conn.drive(response).await.expect("response");
        let body = conn.drive(util::concat(response.into_body())).await;
        assert_eq!(body.expect("body").len(), 5 * 16_384);
    };

    join(srv, client).await;
}

#[tokio::test]
async fn any_acknowledgement_answers_a_ping() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();

    let srv = async move {
        let settings = srv.assert_client_handshake().await;
        assert_default_settings!(settings);
        srv.recv_frame(get(1)).await;
        srv.send_frame(frames::headers(1).response(200).eos()).await;
        assert_ping!(srv.next().await.unwrap().unwrap());
        srv.send_frame(frames::ping([7; 8]).pong()).await;
        srv.ping_pong([1; 8]).await;
        srv.send_frame(frames::ping([7; 8]).pong()).await;
        srv.recv_frame(
            frames::go_away(0)
                .protocol_error()
                .data("Unexpected PING ACK."),
        )
        .await;
    };

    let client = async move {
        let (mut client, mut conn) = client::handshake(io).await.expect("handshake");
        let response = conn.drive(client.get("https://example.com/")).await;
        response.expect("response");
        let mut ping_pong = conn.ping_pong().unwrap();
        let (pong, connection) = join(ping_pong.ping(Ping::opaque()), conn).await;
        pong.expect("pong");
        assert_eq!(
            connection.unwrap_err().reason(),
            Some(Reason::PROTOCOL_ERROR)
        );
    };

    join(srv, client).await;
}

#[tokio::test]
async fn a_goaway_gives_up_the_requests_that_wait() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();

    let srv = async move {
        let settings = srv
            .assert_client_handshake_with_settings(frames::settings().max_concurrent_streams(1))
            .await;
        assert_default_settings!(settings);
        srv.recv_frame(get(1)).await;
        srv.ping_pong([1; 8]).await;
        srv.send_frame(frames::go_away(WINDOW_LIMIT).no_error())
            .await;
        srv.ping_pong([2; 8]).await;
        srv.send_frame(frames::headers(1).response(200).eos()).await;
    };

    let client = async move {
        let (mut client, mut conn) = client::Builder::new()
            .initial_max_send_streams(1)
            .handshake::<_, Bytes>(io)
            .await
            .expect("handshake");
        let first = client.get("https://example.com/");
        let mut client = conn.drive(client.ready()).await.unwrap();
        let second = client.get("https://example.com/");
        let (first, second) = conn.drive(join(first, second)).await;
        assert_eq!(first.expect("first").status(), StatusCode::OK);
        let error = second.expect_err("second");
        assert!(error.is_go_away() && error.is_remote());
        assert_eq!(error.reason(), Some(Reason::NO_ERROR));
    };

    join(srv, client).await;
}

#[tokio::test]
async fn frames_of_a_request_that_a_goaway_gave_up_are_ignored() {
    h2_support::trace_init!();

    for bytes in [
        headers(3, true, &[(":status", "200")]),
        frame(0, 0x1, 3, b"data"),
        frame(3, 0, 3, b"\0\0\0\x08"),
        window_update(3, WINDOW_LIMIT),
    ] {
        println!("{:?}", bytes);
        let (io, mut srv) = mock::new();

        let srv = async move {
            let settings = srv.assert_client_handshake().await;
            assert_default_settings!(settings);
            srv.recv_frame(get(1)).await;
            srv.recv_frame(get(3)).await;
            srv.send_frame(frames::go_away(1).no_error()).await;
            srv.send_bytes(&bytes).await;
            srv.ping_pong([1; 8]).await;
            srv.send_frame(frames::headers(1).response(200).eos()).await;
        };

        let client = async move {
            let (mut client, mut conn) = client::handshake(io).await.expect("handshake");
            let build_request = || Request::get("https://example.com/").body(()).unwrap();
            let (first, _) = client.send_request(build_request(), true).unwrap();
            let (second, _stream) = client.send_request(build_request(), true).unwrap();
            let (first, second) = conn.drive(join(first, second)).await;
            assert_eq!(first.expect("first").status(), StatusCode::OK);
            assert!(second.expect_err("second").is_go_away());
        };

        join(srv, client).await;
    }
}

struct TrackedBody {
    content: Bytes,
    _owner: Arc<()>,
}

impl Buf for TrackedBody {
    fn remaining(&self) -> usize {
        self.content.remaining()
    }

    fn chunk(&self) -> &[u8] {
        self.content.chunk()
    }

    fn advance(&mut self, count: usize) {
        self.content.advance(count)
    }
}

#[tokio::test]
async fn a_request_given_up_while_it_waits_frees_its_body() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();
    let owner = Arc::new(());
    let body = TrackedBody {
        content: Bytes::from_static(b"body"),
        _owner: owner.clone(),
    };

    let srv = async move {
        let settings = srv
            .assert_client_handshake_with_settings(frames::settings().max_concurrent_streams(1))
            .await;
        assert_default_settings!(settings);
        srv.recv_frame(get(1)).await;
        srv.ping_pong([1; 8]).await;
        srv.send_frame(frames::headers(1).response(200).eos()).await;
        srv.recv_frame(get(5)).await;
        srv.send_frame(frames::headers(5).response(200).eos()).await;
    };

    let client = async move {
        let (mut client, mut conn) = client::Builder::new()
            .initial_max_send_streams(1)
            .handshake::<_, TrackedBody>(io)
            .await
            .expect("handshake");
        let build_request = || Request::get("https://example.com/").body(()).unwrap();
        let (first, _) = client.send_request(build_request(), true).unwrap();
        let mut client = conn.drive(client.ready()).await.unwrap();

        let mut second_client = client.clone();
        let (second, mut stream) = second_client.send_request(build_request(), false).unwrap();
        stream.send_data(body, true).unwrap();
        assert!((&mut conn).now_or_never().is_none());
        assert_eq!(Arc::strong_count(&owner), 2);
        drop((second_client, second, stream));
        assert!((&mut conn).now_or_never().is_none());
        assert_eq!(Arc::strong_count(&owner), 1);

        conn.drive(first).await.expect("first");
        let (third, _) = client.send_request(build_request(), true).unwrap();
        conn.drive(third).await.expect("third");
    };

    join(srv, client).await;
}
