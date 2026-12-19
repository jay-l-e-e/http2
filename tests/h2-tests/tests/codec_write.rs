use futures::StreamExt;
use h2_support::prelude::*;
use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::io::ReadBuf;

#[tokio::test]
async fn write_continuation_frames() {
    // An invalid dependency ID results in a stream level error. The hpack
    // payload should still be decoded.
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();

    let large = build_large_headers();

    // Build the large request frame
    let frame = large.iter().fold(
        frames::headers(1).request("GET", "https://http2.akamai.com/"),
        |frame, &(name, ref value)| frame.field(name, &value[..]),
    );

    let srv = async move {
        let settings = srv.assert_client_handshake().await;
        assert_default_settings!(settings);
        srv.recv_frame(frame.eos()).await;
        srv.send_frame(frames::headers(1).response(204).eos()).await;
    };

    let client = async move {
        let (mut client, mut conn) = client::handshake(io).await.expect("handshake");

        let mut request = Request::builder();
        request = request.uri("https://http2.akamai.com/");

        for &(name, ref value) in &large {
            request = request.header(name, &value[..]);
        }

        let request = request.body(()).unwrap();

        let req = async {
            let res = client
                .send_request(request, true)
                .expect("send_request1")
                .0
                .await;
            let response = res.unwrap();
            assert_eq!(response.status(), StatusCode::NO_CONTENT);
        };

        conn.drive(req).await;
        conn.await.unwrap();
    };

    join(srv, client).await;
}

#[tokio::test]
async fn client_settings_header_table_size() {
    // A server sets the SETTINGS_HEADER_TABLE_SIZE to 0, test that the
    // client doesn't send indexed headers.
    h2_support::trace_init!();

    let io = mock_io::Builder::new()
        // Read SETTINGS_HEADER_TABLE_SIZE = 0
        .handshake_read_settings(&[
            0, 0, 6, // len
            4, // type
            0, // flags
            0, 0, 0, 0, // stream id
            0, 0x1, // id = SETTINGS_HEADER_TABLE_SIZE
            0, 0, 0, 0, // value = 0
        ])
        // Write GET / (1st)
        .write(&[
            0, 0, 0x10, 1, 5, 0, 0, 0, 1, 0x82, 0x87, 0x41, 0x8B, 0x9D, 0x29, 0xAC, 0x4B, 0x8F,
            0xA8, 0xE9, 0x19, 0x97, 0x21, 0xE9, 0x84,
        ])
        .write(frames::SETTINGS_ACK)
        // Read response
        .read(&[0, 0, 1, 1, 5, 0, 0, 0, 1, 137])
        // Write GET / (2nd, doesn't use indexed headers)
        // - Sends 0x20 about size change
        // - Sends :authority as literal instead of indexed
        .write(&[
            0, 0, 0x11, 1, 5, 0, 0, 0, 3, 0x20, 0x82, 0x87, 0x41, 0x8B, 0x9D, 0x29, 0xAC, 0x4B,
            0x8F, 0xA8, 0xE9, 0x19, 0x97, 0x21, 0xE9, 0x84,
        ])
        .read(&[0, 0, 1, 1, 5, 0, 0, 0, 3, 137])
        .build();

    let (mut client, mut conn) = client::handshake(io).await.expect("handshake");

    let req1 = client.get("https://http2.akamai.com");
    conn.drive(req1).await.expect("req1");

    let req2 = client.get("https://http2.akamai.com");
    conn.drive(req2).await.expect("req1");
}

#[tokio::test]
async fn client_request_stream_dependency_overrides_connection_default() {
    h2_support::trace_init!();

    let io = mock_io::Builder::new()
        .handshake()
        .write(&[
            0, 0, 0x15, 1, 0x25, 0, 0, 0, 1, 0x80, 0, 0, 0, 0xFF, 0x82, 0x87, 0x41, 0x8B, 0x9D,
            0x29, 0xAC, 0x4B, 0x8F, 0xA8, 0xE9, 0x19, 0x97, 0x21, 0xE9, 0x84,
        ])
        .write(frames::SETTINGS_ACK)
        .read(&[0, 0, 1, 1, 5, 0, 0, 0, 1, 137])
        .write(&[
            0, 0, 9, 1, 0x25, 0, 0, 0, 3, 0x80, 0, 0, 0, 219, 0x82, 0x87, 0xBE, 0x84,
        ])
        .read(&[0, 0, 1, 1, 5, 0, 0, 0, 3, 137])
        .build();

    let (mut client, mut conn) = client::Builder::new()
        .headers_stream_dependency(frame::StreamDependency::new(StreamId::zero(), 255, true))
        .handshake::<_, Bytes>(io)
        .await
        .expect("handshake");

    let req1 = client.get("https://http2.akamai.com");
    conn.drive(req1).await.expect("req1");

    let mut request = Request::builder()
        .uri("https://http2.akamai.com")
        .body(())
        .expect("valid uri");
    request
        .extensions_mut()
        .insert(frame::StreamDependency::new(StreamId::zero(), 219, true));

    let (req2, _) = client.send_request(request, true).expect("send_request");
    conn.drive(req2).await.expect("req2");
}

#[tokio::test]
async fn server_settings_header_table_size() {
    // A client sets the SETTINGS_HEADER_TABLE_SIZE to 0, test that the
    // server doesn't send indexed headers.
    h2_support::trace_init!();

    let io = mock_io::Builder::new()
        .read(MAGIC_PREFACE)
        // Read SETTINGS_HEADER_TABLE_SIZE = 0
        .read(&[
            0, 0, 6, // len
            4, // type
            0, // flags
            0, 0, 0, 0, // stream id
            0, 0x1, // id = SETTINGS_HEADER_TABLE_SIZE
            0, 0, 0, 0, // value = 0
        ])
        .write(frames::SETTINGS)
        .write(frames::SETTINGS_ACK)
        .read(frames::SETTINGS_ACK)
        // Write GET /
        .read(&[
            0, 0, 0x10, 1, 5, 0, 0, 0, 1, 0x82, 0x87, 0x41, 0x8B, 0x9D, 0x29, 0xAC, 0x4B, 0x8F,
            0xA8, 0xE9, 0x19, 0x97, 0x21, 0xE9, 0x84,
        ])
        // Read response
        //.write(&[0, 0, 6, 1, 5, 0, 0, 0, 1, 136, 64, 129, 31, 129, 143])
        .write(&[0, 0, 7, 1, 5, 0, 0, 0, 1, 32, 136, 64, 1, 97, 1, 98])
        .build();

    let mut srv = server::handshake(io).await.expect("handshake");

    let (_req, mut stream) = srv.accept().await.unwrap().unwrap();

    let rsp = http::Response::builder()
        .status(200)
        .header("a", "b")
        .body(())
        .unwrap();
    stream.send_response(rsp, true).unwrap();

    assert!(srv.accept().await.is_none());
}

/// An IO wrapper whose `poll_write` returns `Ready(Ok(0))` once the flag is set.
struct ZeroWriteIo<T> {
    inner: T,
    zero_writes: Arc<AtomicBool>,
}

impl<T: AsyncRead + Unpin> AsyncRead for ZeroWriteIo<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for ZeroWriteIo<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        if self.zero_writes.load(Ordering::SeqCst) {
            return Poll::Ready(Ok(0));
        }
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

#[tokio::test]
async fn write_zero_returns_write_zero_err() {
    use tokio::sync::oneshot;

    h2_support::trace_init!();
    let (io, mut srv) = mock::new();

    let zero_writes = Arc::new(AtomicBool::new(false));
    let io = ZeroWriteIo {
        inner: io,
        zero_writes: zero_writes.clone(),
    };

    let (done_tx, done_rx) = oneshot::channel();

    let srv = async move {
        let settings = srv.assert_client_handshake().await;
        assert_default_settings!(settings);

        // 2. Receive the request and respond.
        srv.recv_frame(
            frames::headers(1)
                .request("GET", "https://example.com/")
                .eos(),
        )
        .await;
        srv.send_frame(frames::headers(1).response(200).eos()).await;

        // 6. The client's write side is dead; it can send nothing further.
        // Wait for it to observe the connection error before dropping the
        // mock, which would close the read side too.
        let _ = done_rx.await;
    };

    let client = async move {
        let (mut client, mut conn) = client::handshake(io).await.expect("handshake");

        // 1. Send a request while the transport still accepts writes.
        let request = Request::builder()
            .uri("https://example.com/")
            .body(())
            .unwrap();
        let (response, _) = client.send_request(request, true).unwrap();

        // 3. Complete the round trip
        let response = conn.drive(response).await.expect("response");
        assert_eq!(response.status(), StatusCode::OK);

        // 4. The transport's write side dies: every write from now on
        // returns Ok(0).
        zero_writes.store(true, Ordering::SeqCst);

        // 5. Queue a second request; driving the connection must fail with
        // WriteZero rather than re-polling the zero-length write forever.
        let request = Request::builder()
            .uri("https://example.com/")
            .body(())
            .unwrap();
        let (_response, _) = client.send_request(request, true).unwrap();
        let err = conn
            .await
            .expect_err("connection must error on zero-length write");
        assert_eq!(err.get_io().unwrap().kind(), io::ErrorKind::WriteZero);

        done_tx.send(()).unwrap();
    };

    join(srv, client).await;
}

const CLIENT_PREFACE: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";

const FRAME_HEADER_LENGTH: usize = 9;

const SETTINGS_FRAME_TYPE: u8 = 0x4;

const WINDOW_UPDATE_FRAME_TYPE: u8 = 0x8;

const HEADERS_FRAME_TYPE: u8 = 0x1;

const DATA_FRAME_TYPE: u8 = 0x0;

const CONTINUATION_FRAME_TYPE: u8 = 0x9;

const CHROME_CONTROL_FRAME_PAYLOAD_LENGTH: usize = 16 * 1024 - 1 - FRAME_HEADER_LENGTH;

const GO_AWAY_FRAME_TYPE: u8 = 0x7;

const CHROME_CONNECTION_WINDOW: u32 = 15_728_640;

const CHROME_DATA_PAYLOAD_LENGTH: usize = 16 * 1024 - FRAME_HEADER_LENGTH;

struct RecordingIo<T> {
    inner: T,
    writes: Arc<Mutex<Vec<Vec<u8>>>>,
}

impl<T: AsyncRead + Unpin> AsyncRead for RecordingIo<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for RecordingIo<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.inner).poll_write(cx, buf);

        if let Poll::Ready(Ok(written)) = polled {
            self.writes.lock().unwrap().push(buf[..written].to_vec());
        }

        polled
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

fn read_frames(write: &[u8]) -> Option<Vec<(u8, usize)>> {
    let mut frames = Vec::new();
    let mut rest = write;

    while !rest.is_empty() {
        if rest.len() < FRAME_HEADER_LENGTH {
            return None;
        }

        let length = ((rest[0] as usize) << 16) | ((rest[1] as usize) << 8) | (rest[2] as usize);

        if rest.len() < FRAME_HEADER_LENGTH + length {
            return None;
        }

        frames.push((rest[3], length));
        rest = &rest[FRAME_HEADER_LENGTH + length..];
    }

    Some(frames)
}

async fn receive_until_end_of_stream(srv: &mut mock::Handle) {
    loop {
        match srv.next().await {
            Some(Ok(frame::Frame::Data(data))) if data.is_end_stream() => {
                return;
            }
            Some(Ok(frame::Frame::Headers(headers))) if headers.is_end_stream() => {
                return;
            }
            Some(Ok(_)) => {}
            other => panic!("the request ended early with {:?}", other),
        }
    }
}

#[tokio::test]
async fn the_preface_settings_and_window_update_share_one_write_and_every_later_frame_has_its_own()
{
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();
    let writes = Arc::new(Mutex::new(Vec::new()));
    let io = RecordingIo {
        inner: io,
        writes: writes.clone(),
    };
    let body = Bytes::from(vec![0; 40_000]);

    let srv = async move {
        srv.send_frame(frames::settings()).await;
        srv.read_preface().await.unwrap();
        receive_until_end_of_stream(&mut srv).await;
        srv.send_frame(frames::settings_ack()).await;
        srv.send_frame(frames::headers(1).response(200).eos()).await;
        srv
    };

    let client = async move {
        let (mut client, mut conn) = client::Builder::new()
            .initial_connection_window_size(CHROME_CONNECTION_WINDOW)
            .handshake::<_, Bytes>(io)
            .await
            .unwrap();
        let request = Request::builder()
            .method(Method::POST)
            .uri("https://example.com/")
            .body(())
            .unwrap();
        let (response, mut stream) = client.send_request(request, false).unwrap();

        stream
            .send_data(body.slice(..CHROME_DATA_PAYLOAD_LENGTH), false)
            .unwrap();
        stream
            .send_data(
                body.slice(CHROME_DATA_PAYLOAD_LENGTH..2 * CHROME_DATA_PAYLOAD_LENGTH),
                false,
            )
            .unwrap();
        stream
            .send_data(body.slice(2 * CHROME_DATA_PAYLOAD_LENGTH..), true)
            .unwrap();
        conn.drive(response).await.unwrap();
    };

    let (_srv, _) = join(srv, client).await;
    let writes = writes.lock().unwrap();
    let first = &writes[0];
    let later: Vec<Vec<(u8, usize)>> = writes[1..]
        .iter()
        .map(|write| read_frames(write).unwrap_or_default())
        .collect();
    let request_frames: Vec<(u8, usize)> = later
        .iter()
        .flatten()
        .copied()
        .filter(|(kind, _)| *kind == HEADERS_FRAME_TYPE || *kind == DATA_FRAME_TYPE)
        .collect();

    assert!(
        first.starts_with(CLIENT_PREFACE)
            && read_frames(&first[CLIENT_PREFACE.len()..]).map(|frames| frames
                .iter()
                .map(|(kind, _)| *kind)
                .collect::<Vec<_>>())
                == Some(vec![SETTINGS_FRAME_TYPE, WINDOW_UPDATE_FRAME_TYPE]),
        "Chrome's SendInitialData writes the preface, its SETTINGS and the connection WINDOW_UPDATE as one buffer, so they go out in one TLS record"
    );
    assert!(
        later.iter().all(|frames| frames.len() == 1),
        "Chrome's DoWrite hands one frame to the socket per write, so every later frame goes out in a TLS record of its own"
    );
    assert_eq!(
        request_frames[1..].to_vec(),
        vec![
            (DATA_FRAME_TYPE, CHROME_DATA_PAYLOAD_LENGTH),
            (DATA_FRAME_TYPE, CHROME_DATA_PAYLOAD_LENGTH),
            (DATA_FRAME_TYPE, 40_000 - 2 * CHROME_DATA_PAYLOAD_LENGTH)
        ],
        "every chunk the caller sends becomes one DATA frame in a write of its own, so a caller that cuts a body as Chrome's SpdyHttpStream does, at 16 KB minus the frame header, gets one TLS record per DATA frame"
    );
}

#[tokio::test]
async fn a_header_block_longer_than_one_frame_leaves_in_one_write_with_its_continuation_frames() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();
    let writes = Arc::new(Mutex::new(Vec::new()));
    let io = RecordingIo {
        inner: io,
        writes: writes.clone(),
    };
    let large = build_large_headers();

    let srv = async move {
        srv.send_frame(frames::settings()).await;
        srv.read_preface().await.unwrap();
        receive_until_end_of_stream(&mut srv).await;
        srv.send_frame(frames::settings_ack()).await;
        srv.send_frame(frames::headers(1).response(200).eos()).await;
        srv
    };

    let client = async move {
        let (mut client, mut conn) = client::handshake(io).await.unwrap();
        let mut request = Request::builder().uri("https://example.com/");

        for &(name, ref value) in &large {
            request = request.header(name, &value[..]);
        }

        let (response, _) = client
            .send_request(request.body(()).unwrap(), true)
            .unwrap();

        conn.drive(response).await.unwrap();
    };

    let (_srv, _) = join(srv, client).await;
    let writes = writes.lock().unwrap();
    let header_writes: Vec<Vec<(u8, usize)>> = writes[1..]
        .iter()
        .map(|write| read_frames(write).unwrap_or_default())
        .filter(|frames| {
            frames
                .iter()
                .any(|(kind, _)| *kind == HEADERS_FRAME_TYPE || *kind == CONTINUATION_FRAME_TYPE)
        })
        .collect();
    let frames = header_writes.first().cloned().unwrap_or_default();
    let (last, full) = frames.split_last().unwrap_or((&(0, 0), &[]));

    assert!(
        header_writes.len() == 1
            && full.len() >= 2
            && full[0] == (HEADERS_FRAME_TYPE, CHROME_CONTROL_FRAME_PAYLOAD_LENGTH)
            && full[1..]
                .iter()
                .all(|frame| *frame == (CONTINUATION_FRAME_TYPE, CHROME_CONTROL_FRAME_PAYLOAD_LENGTH))
            && last.0 == CONTINUATION_FRAME_TYPE
            && (1..=CHROME_CONTROL_FRAME_PAYLOAD_LENGTH).contains(&last.1),
        "SpdyFramer::SerializeHeaders writes a HEADERS frame and the CONTINUATION frames of its header block into one buffer, each at most kHttp2MaxControlFrameSendSize, 16,383 bytes, with its frame header, and SpdySession::DoWrite hands that buffer to the socket in one write, {:?}",
        header_writes
    );
}

#[tokio::test]
async fn a_client_closes_its_unused_connection_with_no_go_away() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();
    let writes = Arc::new(Mutex::new(Vec::new()));
    let io = RecordingIo {
        inner: io,
        writes: writes.clone(),
    };

    let srv = async move {
        let settings = srv.assert_client_handshake().await;
        assert_default_settings!(settings);
        srv.recv_frame(
            frames::headers(1)
                .request("GET", "https://example.com/")
                .eos(),
        )
        .await;
        srv.send_frame(frames::headers(1).response(200).eos()).await;
        srv.recv_eof().await;
    };

    let client = async move {
        let (mut client, mut conn) = client::handshake(io).await.unwrap();
        let request = Request::builder()
            .uri("https://example.com/")
            .body(())
            .unwrap();
        let (response, _) = client.send_request(request, true).unwrap();

        conn.drive(response).await.unwrap();
        drop(client);
        conn.await.unwrap();
    };

    join(srv, client).await;

    assert!(
        writes
            .lock()
            .unwrap()
            .iter()
            .skip(1)
            .filter_map(|write| read_frames(write))
            .flatten()
            .all(|(kind, _)| kind != GO_AWAY_FRAME_TYPE),
        "Chrome's DoDrainSession sends no GOAWAY on a graceful or idle close, it only closes the socket"
    );
}

#[tokio::test]
async fn a_client_answers_the_go_away_of_its_server_by_closing_with_no_go_away_of_its_own() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();
    let writes = Arc::new(Mutex::new(Vec::new()));
    let io = RecordingIo {
        inner: io,
        writes: writes.clone(),
    };

    let srv = async move {
        let settings = srv.assert_client_handshake().await;
        assert_default_settings!(settings);
        srv.recv_frame(
            frames::headers(1)
                .request("GET", "https://example.com/")
                .eos(),
        )
        .await;
        srv.send_frame(frames::go_away(1)).await;
        srv.send_frame(frames::headers(1).response(200).eos()).await;
        srv.recv_eof().await;
    };

    let client = async move {
        let (mut client, conn) = client::handshake(io).await.unwrap();
        let request = Request::builder()
            .uri("https://example.com/")
            .body(())
            .unwrap();
        let (response, _) = client.send_request(request, true).unwrap();
        let (response, closed) = join(response, conn).await;

        response.unwrap();
        closed.unwrap();
        drop(client);
    };

    join(srv, client).await;

    assert!(
        writes
            .lock()
            .unwrap()
            .iter()
            .skip(1)
            .filter_map(|write| read_frames(write))
            .flatten()
            .all(|(kind, _)| kind != GO_AWAY_FRAME_TYPE),
        "Chrome finishes going away once the last stream closes and drains the session with OK, which sends no GOAWAY"
    );
}
