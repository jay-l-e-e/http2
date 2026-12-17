use futures::StreamExt;
use h2_support::prelude::*;

#[tokio::test]
async fn recv_trailers_only() {
  h2_support::trace_init!();

  let mock = mock_io::Builder::new()
    .handshake()
    .write(frames::SETTINGS_ACK)
    // Write GET /
    .write(&[
      0, 0, 0x10, 1, 5, 0, 0, 0, 1, 0x82, 0x87, 0x41, 0x8B, 0x9D, 0x29, 0xAC,
      0x4B, 0x8F, 0xA8, 0xE9, 0x19, 0x97, 0x21, 0xE9, 0x84,
    ])
    // Read response
    .read(&[
      0, 0, 1, 1, 4, 0, 0, 0, 1, 0x88, 0, 0, 9, 1, 5, 0, 0, 0, 1, 0x40, 0x84,
      0x42, 0x46, 0x9B, 0x51, 0x82, 0x3F, 0x5F,
    ])
    .build();

  let (mut client, mut h2) = client::handshake(mock).await.unwrap();

  // Send the request
  let request = Request::builder()
    .uri("https://http2.akamai.com/")
    .body(())
    .unwrap();

  tracing::info!("sending request");
  let (response, _) = client.send_request(request, true).unwrap();

  let response = h2.run(response).await.unwrap();
  assert_eq!(response.status(), StatusCode::OK);

  let (_, mut body) = response.into_parts();

  // Make sure there is no body
  let chunk = h2.run(Box::pin(body.next())).await;
  assert!(chunk.is_none());

  let trailers = h2
    .run(poll_fn(|cx| body.poll_trailers(cx)))
    .await
    .unwrap()
    .unwrap();
  assert_eq!(1, trailers.len());
  assert_eq!(trailers["status"], "ok");

  h2.await.unwrap();
}

#[tokio::test]
async fn send_trailers_immediately() {
  h2_support::trace_init!();

  let mock = mock_io::Builder::new()
    .handshake()
    .write(frames::SETTINGS_ACK)
    // Write GET /
    .write(&[
      0, 0, 0x10, 1, 4, 0, 0, 0, 1, 0x82, 0x87, 0x41, 0x8B, 0x9D, 0x29, 0xAC,
      0x4B, 0x8F, 0xA8, 0xE9, 0x19, 0x97, 0x21, 0xE9, 0x84, 0, 0, 0x0A, 1, 5,
      0, 0, 0, 1, 0x40, 0x83, 0xF6, 0x7A, 0x66, 0x84, 0x9C, 0xB4, 0x50, 0x7F,
    ])
    // Read response
    .read(&[
      0, 0, 1, 1, 4, 0, 0, 0, 1, 0x88, 0, 0, 0x0B, 0, 1, 0, 0, 0, 1, 0x68,
      0x65, 0x6C, 0x6C, 0x6F, 0x20, 0x77, 0x6F, 0x72, 0x6C, 0x64,
    ])
    .build();

  let (mut client, mut h2) = client::handshake(mock).await.unwrap();

  // Send the request
  let request = Request::builder()
    .uri("https://http2.akamai.com/")
    .body(())
    .unwrap();

  tracing::info!("sending request");
  let (response, mut stream) = client.send_request(request, false).unwrap();

  let mut trailers = HeaderMap::new();
  trailers.insert("zomg", "hello".parse().unwrap());

  stream.send_trailers(trailers).unwrap();

  let response = h2.run(response).await.unwrap();
  assert_eq!(response.status(), StatusCode::OK);

  let (_, mut body) = response.into_parts();

  // There is a data chunk
  let _ = h2.run(body.next()).await.unwrap().unwrap();

  let chunk = h2.run(body.next()).await;
  assert!(chunk.is_none());

  let trailers = h2.run(poll_fn(|cx| body.poll_trailers(cx))).await.unwrap();
  assert!(trailers.is_none());

  h2.await.unwrap();
}

#[tokio::test]
async fn recv_trailers_without_eos() {
  // This should be a protocol error?

  let (transport, mut peer) = mock::new();
  let server = async move {
    peer.assert_client_handshake().await;
    peer
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    peer.send_frame(frames::headers(1).response(200)).await;
    peer
      .send_frame(frames::headers(1).field("test", "value"))
      .await;
    peer.recv_frame(frames::reset(1).protocol_error()).await;
  };
  let client = async move {
    let (mut client, connection) = client::handshake(transport).await.unwrap();
    let request = Request::get("https://example.com/").body(()).unwrap();
    let (response, _) = client.send_request(request, true).unwrap();
    let receive = async move {
      let mut body = response.await.unwrap().into_body();
      assert_eq!(
        body.trailers().await.unwrap_err().reason(),
        Some(Reason::PROTOCOL_ERROR)
      );
    };
    let (result, ()) = join(connection, receive).await;
    result.unwrap();
  };
  join(server, client).await;
}

#[tokio::test]
async fn malformed_fields_do_not_close_the_sender() {
  let (io, _server) = mock::new();
  let (mut client, _connection) = client::handshake(io).await.unwrap();
  let invalid = Request::get("https://example.com/")
    .header("te", "trailers")
    .header("te", "gzip")
    .body(())
    .unwrap();
  assert!(client.send_request(invalid, false).is_err());
  let request = Request::get("https://example.com/").body(()).unwrap();
  let (_response, mut stream) = client.send_request(request, false).unwrap();
  for (name, value) in [
    ("connection", "close"),
    ("content-length", "0"),
    ("te", "trailers"),
  ] {
    let mut fields = HeaderMap::new();
    fields.insert(name, value.parse().unwrap());
    assert!(stream.send_trailers(fields).is_err());
  }
  stream.send_trailers(HeaderMap::new()).unwrap();
}

#[tokio::test]
async fn early_trailers_poll_preserves_unread_data() {
  let (transport, mut peer) = mock::new();
  let server = async move {
    peer.assert_client_handshake().await;
    peer
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    peer.send_frame(frames::headers(1).response(200)).await;
    peer.send_frame(frames::data(1, "body").eos()).await;
  };
  let client = async move {
    let (mut client, mut connection) =
      client::handshake(transport).await.unwrap();
    let request = Request::get("https://example.com/").body(()).unwrap();
    let (response, _) = client.send_request(request, true).unwrap();
    let mut body = connection.drive(response).await.unwrap().into_body();
    assert!(connection.drive(Box::pin(body.trailers())).await.is_err());
    assert_eq!(body.data().await.unwrap().unwrap(), "body");
    assert!(body.trailers().await.unwrap().is_none());
  };
  tokio::time::timeout(Duration::from_secs(3), join(server, client))
    .await
    .unwrap();
}
