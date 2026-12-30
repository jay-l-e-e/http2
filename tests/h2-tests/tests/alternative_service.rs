use h2_support::prelude::*;
use std::sync::{Arc, Mutex};

type ReceivedFrames = Arc<Mutex<Vec<(u32, Vec<u8>, Vec<u8>, bool)>>>;

fn build_alternative_service(
    stream_id: u32,
    origin: &'static [u8],
    value: &'static [u8],
) -> frame::AlternativeService {
    frame::AlternativeService::new(
        stream_id.into(),
        Bytes::from_static(origin),
        Bytes::from_static(value),
    )
}

fn build_request() -> Request<()> {
    Request::builder()
        .method(Method::GET)
        .uri("https://example.com/")
        .body(())
        .unwrap()
}

fn build_recording_client(received: &ReceivedFrames) -> client::Builder {
    let recorded = received.clone();
    let mut builder = client::Builder::new();

    builder.alternative_service_handler(move |stream_id, origin, value, is_stream_active| {
        recorded.lock().unwrap().push((
            u32::from(stream_id),
            origin.to_vec(),
            value.to_vec(),
            is_stream_active,
        ));

        Ok(())
    });

    builder
}

#[tokio::test]
async fn every_alternative_service_frame_reaches_the_handler_with_the_state_of_its_stream() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();
    let received = ReceivedFrames::default();

    let srv = async move {
        let settings = srv.assert_client_handshake().await;
        assert_default_settings!(settings);

        srv.recv_frame(
            frames::headers(1)
                .request("GET", "https://example.com/")
                .eos(),
        )
        .await;
        srv.send_frame(build_alternative_service(
            0,
            b"https://example.com",
            b"h3=\":443\"",
        ))
        .await;
        srv.send_frame(build_alternative_service(1, b"", b"clear"))
            .await;
        srv.send_frame(build_alternative_service(3, b"", b"clear"))
            .await;
        srv.send_frame(frames::headers(1).response(200).eos()).await;
    };

    let builder = build_recording_client(&received);
    let h2 = async move {
        let (mut client, mut h2) = builder.handshake::<_, Bytes>(io).await.unwrap();
        let (response, _) = client.send_request(build_request(), true).unwrap();

        h2.drive(response).await.unwrap();
    };

    join(srv, h2).await;

    assert_eq!(
        *received.lock().unwrap(),
        vec![
            (
                0,
                b"https://example.com".to_vec(),
                b"h3=\":443\"".to_vec(),
                false
            ),
            (1, Vec::new(), b"clear".to_vec(), true),
            (3, Vec::new(), b"clear".to_vec(), false),
        ]
    );
}

#[tokio::test]
async fn an_alternative_service_frame_shorter_than_its_origin_length_is_a_protocol_error() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();
    let received = ReceivedFrames::default();

    let srv = async move {
        let settings = srv.assert_client_handshake().await;
        assert_default_settings!(settings);

        srv.send_bytes(&[0, 0, 3, 0xa, 0, 0, 0, 0, 0, 0, 2, b'h'])
            .await;
        srv.recv_frame(
            frames::go_away(0)
                .protocol_error()
                .data("Framer error: 2 (INVALID_CONTROL_FRAME)."),
        )
        .await;
    };

    let builder = build_recording_client(&received);
    let h2 = async move {
        let (_client, h2) = builder.handshake::<_, Bytes>(io).await.unwrap();
        let error = h2.await.unwrap_err();

        assert_eq!(error.reason(), Some(Reason::PROTOCOL_ERROR));
    };

    join(srv, h2).await;

    assert!(received.lock().unwrap().is_empty());
}

#[tokio::test]
async fn the_reason_the_handler_refuses_a_frame_with_closes_the_connection() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();

    let srv = async move {
        let settings = srv.assert_client_handshake().await;
        assert_default_settings!(settings);

        srv.send_frame(build_alternative_service(0, b"https://example.com", b"h3"))
            .await;
        srv.recv_frame(
            frames::go_away(0)
                .protocol_error()
                .data("Framer error: 2 (INVALID_CONTROL_FRAME)."),
        )
        .await;
    };

    let mut builder = client::Builder::new();

    builder.alternative_service_handler(|_, _, _, _| Err(Reason::PROTOCOL_ERROR));

    let h2 = async move {
        let (_client, h2) = builder.handshake::<_, Bytes>(io).await.unwrap();
        let error = h2.await.unwrap_err();

        assert_eq!(error.reason(), Some(Reason::PROTOCOL_ERROR));
    };

    join(srv, h2).await;
}

#[tokio::test]
async fn a_client_without_a_handler_ignores_alternative_service_frames() {
    h2_support::trace_init!();
    let (io, mut srv) = mock::new();

    let srv = async move {
        let settings = srv.assert_client_handshake().await;
        assert_default_settings!(settings);

        srv.recv_frame(
            frames::headers(1)
                .request("GET", "https://example.com/")
                .eos(),
        )
        .await;
        srv.send_frame(build_alternative_service(1, b"", b"h3"))
            .await;
        srv.send_frame(frames::headers(1).response(200).eos()).await;
    };

    let h2 = async move {
        let (mut client, mut h2) = client::handshake(io).await.unwrap();
        let (response, _) = client.send_request(build_request(), true).unwrap();

        assert_eq!(h2.drive(response).await.unwrap().status(), StatusCode::OK);
    };

    join(srv, h2).await;
}
