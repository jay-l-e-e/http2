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

  builder.alternative_service_handler(
    move |stream_id, origin, value, is_stream_active| {
      recorded.lock().unwrap().push((
        u32::from(stream_id),
        origin.to_vec(),
        value.to_vec(),
        is_stream_active,
      ));

      Ok(())
    },
  );

  builder
}

#[tokio::test]
async fn an_upload_stays_active_until_its_final_write() {
  use futures::FutureExt;

  for is_window_blocked in [false, true] {
    let (transport, mut peer) = mock::new();
    let received = ReceivedFrames::default();
    let window = if is_window_blocked { 0 } else { 1024 };
    peer
      .send_frame(frames::settings().initial_window_size(window))
      .await;
    let (mut sender, mut connection) = build_recording_client(&received)
      .handshake::<_, Bytes>(transport)
      .await
      .unwrap();
    let request = Request::post("https://example.com/").body(()).unwrap();
    let (response, mut upload) = sender.send_request(request, false).unwrap();
    assert!((&mut connection).now_or_never().is_none());
    peer
      .send_frame(frames::headers(1).response(200).eos())
      .await;
    assert!((&mut connection).now_or_never().is_none());
    assert_eq!(response.now_or_never().unwrap().unwrap().status(), 200);

    if !is_window_blocked {
      assert!(peer.buffer_bytes(1).now_or_never().is_none());
    }
    upload.send_data(Bytes::from_static(b"body"), true).unwrap();
    assert!((&mut connection).now_or_never().is_none());
    peer
      .send_frame(build_alternative_service(1, b"", b"clear"))
      .await;
    assert!((&mut connection).now_or_never().is_none());
    if is_window_blocked {
      peer.send_frame(frames::window_update(1, 4)).await;
    } else {
      peer.unbounded_bytes().await;
    }
    assert!((&mut connection).now_or_never().is_none());
    peer
      .send_frame(build_alternative_service(1, b"", b"clear"))
      .await;
    assert!((&mut connection).now_or_never().is_none());
    assert_eq!(
      *received.lock().unwrap(),
      vec![
        (1, Vec::new(), b"clear".to_vec(), true),
        (1, Vec::new(), b"clear".to_vec(), false),
      ]
    );
  }
}

#[tokio::test]
async fn a_control_frame_flush_finishes_an_upload_before_the_next_frame() {
  use futures::FutureExt;
  for should_resume in [false, true] {
    let (transport, mut peer) = mock::new();
    let received = ReceivedFrames::default();
    peer.send_frame(frames::settings()).await;
    let (mut sender, mut connection) = build_recording_client(&received)
      .handshake::<_, Bytes>(transport)
      .await
      .unwrap();
    let request = Request::post("https://example.com/").body(()).unwrap();
    let (response, mut upload) = sender.send_request(request, false).unwrap();
    assert!((&mut connection).now_or_never().is_none());
    assert!(peer.buffer_bytes(1).now_or_never().is_none());
    upload
      .send_data(Bytes::from(vec![7; 16_375]), true)
      .unwrap();
    assert!((&mut connection).now_or_never().is_none());
    peer
      .send_frame(frames::headers(1).response(200).eos())
      .await;
    assert!((&mut connection).now_or_never().is_none());
    assert_eq!(response.now_or_never().unwrap().unwrap().status(), 200);
    assert_eq!(sender.num_active_streams(), 1);

    if should_resume {
      peer.unbounded_bytes().await;
    }
    peer.send_frame(frames::ping([8; 8])).await;
    peer
      .send_frame(build_alternative_service(1, b"", b"clear"))
      .await;
    assert!((&mut connection).now_or_never().is_none());
    if !should_resume {
      assert!(received.lock().unwrap().is_empty());
      assert_eq!(sender.num_active_streams(), 1);
      peer.unbounded_bytes().await;
      assert!((&mut connection).now_or_never().is_none());
    }
    assert_eq!(
      *received.lock().unwrap(),
      vec![(1, Vec::new(), b"clear".to_vec(), false)]
    );
    assert_eq!(sender.num_active_streams(), 0);
  }
}

#[test]
fn oversized_alternative_services_are_rejected_before_encoding() {
  let (_, mut server) = mock::new();
  let codec = server.codec_mut();
  let maximum = codec.max_send_frame_size();
  let oversized = frame::AlternativeService::new(
    StreamId::zero(),
    Bytes::new(),
    Bytes::from(vec![0; maximum - 1]),
  );
  assert!(codec.buffer(oversized.into()).is_err());

  codec.set_max_send_frame_size(131_072);
  let long_origin = frame::AlternativeService::new(
    StreamId::zero(),
    Bytes::from(vec![0; 65_536]),
    Bytes::new(),
  );
  assert!(codec.buffer(long_origin.into()).is_err());
}

#[tokio::test]
async fn alternative_services_report_stream_state() {
  h2_support::trace_init!();
  let (io, mut server) = mock::new();
  let received = ReceivedFrames::default();

  let server = async move {
    let settings = server.assert_client_handshake().await;
    assert_default_settings!(settings);

    server
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    server
      .send_frame(build_alternative_service(
        0,
        b"https://example.com",
        b"h3=\":443\"",
      ))
      .await;
    server
      .send_frame(build_alternative_service(1, b"", b"clear"))
      .await;
    server
      .send_frame(build_alternative_service(3, b"", b"clear"))
      .await;
    server
      .send_frame(frames::headers(1).response(200).eos())
      .await;
  };

  let builder = build_recording_client(&received);
  let h2 = async move {
    let (mut client, mut h2) = builder.handshake::<_, Bytes>(io).await.unwrap();
    let (response, _) = client.send_request(build_request(), true).unwrap();

    h2.drive(response).await.unwrap();
  };

  join(server, h2).await;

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
async fn a_truncated_alternative_service_origin_is_a_frame_size_error() {
  h2_support::trace_init!();
  let (io, mut server) = mock::new();
  let received = ReceivedFrames::default();

  let server = async move {
    let settings = server.assert_client_handshake().await;
    assert_default_settings!(settings);

    server
      .send_bytes(&[0, 0, 3, 0xa, 0, 0, 0, 0, 0, 0, 2, b'h'])
      .await;
    server.recv_frame(frames::go_away(0).frame_size()).await;
  };

  let builder = build_recording_client(&received);
  let h2 = async move {
    let (_client, h2) = builder.handshake::<_, Bytes>(io).await.unwrap();
    let error = h2.await.unwrap_err();

    assert_eq!(error.reason(), Some(Reason::FRAME_SIZE_ERROR));
  };

  join(server, h2).await;

  assert!(received.lock().unwrap().is_empty());
}

#[tokio::test]
async fn the_reason_the_handler_refuses_a_frame_with_closes_the_connection() {
  h2_support::trace_init!();
  let (io, mut server) = mock::new();

  let server = async move {
    let settings = server.assert_client_handshake().await;
    assert_default_settings!(settings);

    server
      .send_frame(build_alternative_service(0, b"https://example.com", b"h3"))
      .await;
    server.recv_frame(frames::go_away(0).protocol_error()).await;
  };

  let mut builder = client::Builder::new();

  builder.alternative_service_handler(|_, _, _, _| Err(Reason::PROTOCOL_ERROR));

  let h2 = async move {
    let (_client, h2) = builder.handshake::<_, Bytes>(io).await.unwrap();
    let error = h2.await.unwrap_err();

    assert_eq!(error.reason(), Some(Reason::PROTOCOL_ERROR));
  };

  join(server, h2).await;
}

#[tokio::test]
async fn a_client_without_a_handler_ignores_alternative_service_frames() {
  h2_support::trace_init!();
  let (io, mut server) = mock::new();

  let server = async move {
    let settings = server.assert_client_handshake().await;
    assert_default_settings!(settings);

    server
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    server
      .send_frame(build_alternative_service(1, b"", b"h3"))
      .await;
    server
      .send_frame(frames::headers(1).response(200).eos())
      .await;
  };

  let h2 = async move {
    let (mut client, mut h2) = client::handshake(io).await.unwrap();
    let (response, _) = client.send_request(build_request(), true).unwrap();

    assert_eq!(h2.drive(response).await.unwrap().status(), StatusCode::OK);
  };

  join(server, h2).await;
}
