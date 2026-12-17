#![deny(warnings)]

use futures::StreamExt;
use h2_support::constants::ADVERSARIAL_WIRE;
use h2_support::prelude::*;
use tokio::io::AsyncWriteExt;
use tokio::sync::oneshot;

use h2_support::constants::{SETTINGS, SETTINGS_ACK};

#[tokio::test]
async fn a_server_rejects_an_ack_or_another_frame_before_settings() {
  for frame in [SETTINGS_ACK, &[0, 0, 0, 0xff, 0, 0, 0, 0, 0][..]] {
    let mock = mock_io::Builder::new()
      .read(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
      .write(SETTINGS)
      .read(frame)
      .build();
    let error = server::handshake(mock).await.unwrap_err();
    assert_eq!(error.reason(), Some(Reason::PROTOCOL_ERROR));
  }
}

#[tokio::test]
async fn a_server_waits_for_the_entire_initial_frame() {
  for length in 0..SETTINGS.len() {
    let mut mock = mock_io::Builder::new();
    mock
      .read(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
      .write(SETTINGS);
    if length > 0 {
      mock.read(&SETTINGS[..length]);
    }
    match server::handshake(mock.build()).await {
      Err(error) => assert!(error.is_io()),
      Ok(_) => panic!("handshake succeeded with {} SETTINGS bytes", length),
    }
  }
}

#[tokio::test]
async fn read_preface_in_multiple_frames() {
  h2_support::trace_init!();

  let mock = mock_io::Builder::new()
    .read(b"PRI * HTTP/2.0")
    .read(b"\r\n\r\nSM\r\n\r\n")
    .write(SETTINGS)
    .read(SETTINGS)
    .write(SETTINGS_ACK)
    .read(SETTINGS_ACK)
    .build();

  let mut h2 = server::handshake(mock).await.unwrap();

  assert!(h2.next().await.is_none());
}

#[tokio::test]
async fn server_builder_set_max_concurrent_streams() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let mut settings = frame::Settings::default();
  settings.set_max_concurrent_streams(Some(1));

  let client = async move {
    let recv_settings = client.assert_server_handshake().await;
    assert_frame_eq(recv_settings, settings);
    client
      .send_frame(frames::headers(1).request("GET", "https://example.com/"))
      .await;
    client
      .send_frame(frames::headers(3).request("GET", "https://example.com/"))
      .await;
    client
      .send_frame(frames::data(1, &b"hello"[..]).eos())
      .await;
    client.recv_frame(frames::reset(3).refused()).await;
    client
      .recv_frame(frames::headers(1).response(200).eos())
      .await;
  };

  let mut builder = server::Builder::new();
  builder.max_concurrent_streams(1);

  let h2 = async move {
    let mut srv = builder.handshake::<_, Bytes>(io).await.expect("handshake");
    let (req, mut stream) = srv.next().await.unwrap().unwrap();

    assert_eq!(req.method(), &http::Method::GET);

    let rsp = http::Response::builder().status(200).body(()).unwrap();
    stream.send_response(rsp, true).unwrap();

    assert!(srv.next().await.is_none());
  };

  join(client, h2).await;
}

#[tokio::test]
async fn server_builder_header_table_size() {
  h2_support::trace_init!();

  for size in [0, 10000] {
    let (io, mut client) = mock::new();

    let mut expected = frame::Settings::default();
    expected.set_header_table_size(Some(size));

    let client = async move {
      let recv_settings = client.assert_server_handshake().await;
      assert_frame_eq(recv_settings, expected);
      client
        .send_frame(
          frames::headers(1)
            .request("GET", "https://example.com/")
            .eos(),
        )
        .await;
      client
        .recv_frame(frames::headers(1).response(200).eos())
        .await;
    };

    let mut builder = server::Builder::new();
    builder.header_table_size(size);

    let h2 = async move {
      let mut srv = builder.handshake::<_, Bytes>(io).await.expect("handshake");
      let (req, mut stream) = srv.next().await.unwrap().unwrap();
      assert_eq!(req.method(), &http::Method::GET);
      stream
        .send_response(
          http::Response::builder().status(200).body(()).unwrap(),
          true,
        )
        .unwrap();
      assert!(srv.next().await.is_none());
    };

    join(client, h2).await;
  }
}

#[tokio::test]
async fn serve_request() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    client
      .recv_frame(frames::headers(1).response(200).eos())
      .await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    let (req, mut stream) = srv.next().await.unwrap().unwrap();

    assert_eq!(req.method(), &http::Method::GET);

    let rsp = http::Response::builder().status(200).body(()).unwrap();
    stream.send_response(rsp, true).unwrap();

    assert!(srv.next().await.is_none());
  };

  join(client, srv).await;
}

#[tokio::test]
async fn serve_connect() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    client
      .send_frame(frames::headers(1).request("CONNECT", "localhost").eos())
      .await;
    client
      .recv_frame(frames::headers(1).response(200).eos())
      .await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    let (req, mut stream) = srv.next().await.unwrap().unwrap();

    assert_eq!(req.method(), &http::Method::CONNECT);

    let rsp = http::Response::builder().status(200).body(()).unwrap();
    stream.send_response(rsp, true).unwrap();

    assert!(srv.next().await.is_none());
  };

  join(client, srv).await;
}

#[tokio::test]
async fn successful_connect_allows_tunnel_data() {
  h2_support::trace_init!();
  for status in [204, 205] {
    let (io, mut client) = mock::new();
    let client = async move {
      client.assert_server_handshake().await;
      client
        .send_frame(frames::headers(1).request("CONNECT", "localhost").eos())
        .await;
      client.recv_frame(frames::headers(1).response(status)).await;
      client.recv_frame(frames::data(1, "tunnel").eos()).await;
    };
    let server = async move {
      let mut connection = server::handshake(io).await.unwrap();
      let (_, mut stream) = connection.next().await.unwrap().unwrap();
      let response = http::Response::builder().status(status).body(()).unwrap();
      let mut body = stream.send_response(response, false).unwrap();
      body.send_data("tunnel".into(), true).unwrap();
      assert!(connection.next().await.is_none());
    };
    join(client, server).await;
  }
}

#[tokio::test]
async fn dropping_unread_body_reopens_the_stream_window() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();
  let client = async move {
    client.assert_server_handshake().await;
    client
      .send_frame(frames::headers(1).request("POST", "https://example.com/"))
      .await;
    client.send_frame(frames::data(1, "12345678")).await;
    client
      .send_frame(
        frames::headers(3)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    client.recv_frame(frames::window_update(1, 8)).await;
    client.send_frame(frames::data(1, "more").eos()).await;
    client
      .send_frame(
        frames::headers(5)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    client
      .recv_frame(frames::headers(1).response(200).eos())
      .await;
  };
  let server = async move {
    let mut builder = server::Builder::new();
    builder.initial_window_size(8);
    let mut connection = builder.handshake::<_, Bytes>(io).await.unwrap();
    let (request, mut response) = connection.next().await.unwrap().unwrap();
    let _second = connection.next().await.unwrap().unwrap();
    drop(request);
    let _third = connection.next().await.unwrap().unwrap();
    response
      .send_response(http::Response::new(()), true)
      .unwrap();
    assert!(connection.next().await.is_none());
  };
  join(client, server).await;
}

#[tokio::test]
async fn remote_reset_releases_a_flow_controlled_response_slot() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();
  let client = async move {
    client
      .assert_server_handshake_with_settings(
        frames::settings().initial_window_size(0),
      )
      .await;
    client
      .send_frame(frames::headers(1).request("POST", "https://example.com/"))
      .await;
    client.recv_frame(frames::headers(1).response(200)).await;
    client
      .send_frame(frames::reset(1).reason(Reason::CANCEL))
      .await;
    client
      .send_frame(
        frames::headers(3)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    client
      .recv_frame(frames::headers(3).response(200).eos())
      .await;
  };
  let server = async move {
    let mut builder = server::Builder::new();
    builder.max_concurrent_streams(1);
    let mut connection = builder.handshake::<_, Bytes>(io).await.unwrap();
    {
      let (_request, mut stream) = connection.next().await.unwrap().unwrap();
      let mut body = stream
        .send_response(http::Response::new(()), false)
        .unwrap();
      body.send_data("pending".into(), true).unwrap();
    }
    let (request, mut stream) = connection.next().await.unwrap().unwrap();
    assert_eq!(request.method(), &http::Method::GET);
    stream.send_response(http::Response::new(()), true).unwrap();
    assert!(connection.next().await.is_none());
  };
  join(client, server).await;
}

#[tokio::test]
async fn push_request() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    client
      .assert_server_handshake_with_settings(
        frames::settings().max_concurrent_streams(100),
      )
      .await;
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    client
      .recv_frame(
        frames::push_promise(1, 2)
          .request("GET", "https://http2.akamai.com/style.css"),
      )
      .await;
    client
      .recv_frame(frames::headers(2).response(200).eos())
      .await;
    client
      .recv_frame(
        frames::push_promise(1, 4)
          .request("GET", "https://http2.akamai.com/style2.css"),
      )
      .await;
    client
      .recv_frame(frames::headers(4).response(200).eos())
      .await;
    client
      .recv_frame(frames::headers(1).response(200).eos())
      .await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    let (req, mut stream) = srv.next().await.unwrap().unwrap();

    assert_eq!(req.method(), &http::Method::GET);

    // Promise stream 2
    let mut pushed_s2 = {
      let req = http::Request::builder()
        .method("GET")
        .uri("https://http2.akamai.com/style.css")
        .body(())
        .unwrap();
      stream.push_request(req).unwrap()
    };

    // Promise stream 4 and push response headers
    {
      let req = http::Request::builder()
        .method("GET")
        .uri("https://http2.akamai.com/style2.css")
        .body(())
        .unwrap();
      let rsp = http::Response::builder().status(200).body(()).unwrap();
      stream
        .push_request(req)
        .unwrap()
        .send_response(rsp, true)
        .unwrap();
    }

    // Push response to stream 2
    {
      let rsp = http::Response::builder().status(200).body(()).unwrap();
      pushed_s2.send_response(rsp, true).unwrap();
    }

    // Send response for stream 1
    let rsp = http::Response::builder().status(200).body(()).unwrap();
    stream.send_response(rsp, true).unwrap();

    assert!(srv.next().await.is_none());
  };

  join(client, srv).await;
}

#[tokio::test]
async fn disabling_push_cancels_unsent_promises_only() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();
  let (queued, wait_for_queue) = oneshot::channel();
  let (disabled, wait_for_settings) = oneshot::channel();

  let client = async move {
    client.assert_server_handshake().await;
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    wait_for_queue.await.unwrap();
    client.send_frame(frames::settings().disable_push()).await;
    disabled.send(()).unwrap();
    client.recv_frame(frames::settings_ack()).await;
    client
      .recv_frame(frames::headers(1).response(200).eos())
      .await;
  };

  let server = async move {
    let mut connection = server::handshake(io).await.unwrap();
    let (_, mut parent) = connection.next().await.unwrap().unwrap();
    let request = http::Request::get("https://example.com/asset")
      .body(())
      .unwrap();
    let mut pushed = parent.push_request(request).unwrap();
    pushed.send_response(http::Response::new(()), true).unwrap();
    parent.send_response(http::Response::new(()), true).unwrap();
    queued.send(()).unwrap();
    wait_for_settings.await.unwrap();
    assert!(connection.next().await.is_none());
  };
  join(client, server).await;
}

#[tokio::test]
async fn goaway_discards_unsent_push_and_finishes_the_parent() {
  for last in [0, 2_147_483_647] {
    let (transport, mut peer) = mock::new();
    let (queued, wait_for_queue) = oneshot::channel();
    let (sent, wait_for_goaway) = oneshot::channel();

    let client = async move {
      peer.assert_server_handshake().await;
      peer
        .send_frame(
          frames::headers(1)
            .request("GET", "https://example.com/")
            .eos(),
        )
        .await;
      wait_for_queue.await.unwrap();
      peer.send_frame(frames::go_away(last)).await;
      sent.send(()).unwrap();
      peer
        .recv_frame(frames::headers(1).response(200).eos())
        .await;
      peer.recv_frame(frames::go_away(1)).await;
      peer.recv_eof().await;
    };

    let server = async move {
      let mut connection = server::handshake(transport).await.unwrap();
      {
        let (_, mut parent) = connection.next().await.unwrap().unwrap();
        let request =
          Request::get("https://example.com/asset").body(()).unwrap();
        let mut pushed = parent.push_request(request).unwrap();
        pushed.send_response(Response::new(()), true).unwrap();
        parent.send_response(Response::new(()), true).unwrap();
      }
      assert_eq!(connection.num_wired_streams(), 2);
      queued.send(()).unwrap();
      wait_for_goaway.await.unwrap();
      assert!(connection.next().await.is_none());
      assert_eq!(connection.num_wired_streams(), 0);
    };
    tokio::time::timeout(
      std::time::Duration::from_secs(3),
      join(client, server),
    )
    .await
    .unwrap();
  }
}

#[tokio::test]
async fn push_request_disabled() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    client
      .assert_server_handshake_with_settings(frames::settings().disable_push())
      .await;
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    client
      .recv_frame(frames::headers(1).response(200).eos())
      .await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    let (req, mut stream) = srv.next().await.unwrap().unwrap();

    assert_eq!(req.method(), &http::Method::GET);

    // attempt to push - expect failure
    let req = http::Request::builder()
      .method("GET")
      .uri("https://http2.akamai.com/style.css")
      .body(())
      .unwrap();
    stream
      .push_request(req)
      .expect_err("push_request should error");

    // send normal response
    let rsp = http::Response::builder().status(200).body(()).unwrap();
    stream.send_response(rsp, true).unwrap();

    assert!(srv.next().await.is_none());
  };

  join(client, srv).await;
}

#[tokio::test]
async fn push_request_against_concurrency() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    client
      .assert_server_handshake_with_settings(
        frames::settings().max_concurrent_streams(1),
      )
      .await;
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    client
      .recv_frame(
        frames::push_promise(1, 2)
          .request("GET", "https://http2.akamai.com/style.css"),
      )
      .await;
    client.recv_frame(frames::headers(2).response(200)).await;
    client
      .recv_frame(
        frames::push_promise(1, 4)
          .request("GET", "https://http2.akamai.com/style2.css"),
      )
      .await;
    client.recv_frame(frames::data(2, &b""[..]).eos()).await;
    client
      .recv_frame(frames::headers(4).response(200).eos())
      .await;
    client
      .recv_frame(frames::headers(1).response(200).eos())
      .await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    let (req, mut stream) = srv.next().await.unwrap().unwrap();

    assert_eq!(req.method(), &http::Method::GET);

    // Promise stream 2 and start response (concurrency limit reached)
    let mut s2_tx = {
      let req = http::Request::builder()
        .method("GET")
        .uri("https://http2.akamai.com/style.css")
        .body(())
        .unwrap();
      let mut pushed_stream = stream.push_request(req).unwrap();
      let rsp = http::Response::builder().status(200).body(()).unwrap();
      pushed_stream.send_response(rsp, false).unwrap()
    };

    // Promise stream 4 and push response
    {
      let pushed_req = http::Request::builder()
        .method("GET")
        .uri("https://http2.akamai.com/style2.css")
        .body(())
        .unwrap();
      let rsp = http::Response::builder().status(200).body(()).unwrap();
      stream
        .push_request(pushed_req)
        .unwrap()
        .send_response(rsp, true)
        .unwrap();
    }

    // Send and finish response for stream 1
    {
      let rsp = http::Response::builder().status(200).body(()).unwrap();
      stream.send_response(rsp, true).unwrap();
    }

    // Finish response for stream 2 (at which point stream 4 will be sent)
    s2_tx.send_data(vec![0; 0].into(), true).unwrap();

    assert!(srv.next().await.is_none());
  };

  join(client, srv).await;
}

#[tokio::test]
async fn push_request_with_data() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    client
      .assert_server_handshake_with_settings(
        frames::settings().max_concurrent_streams(100),
      )
      .await;
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    client.recv_frame(frames::headers(1).response(200)).await;
    client
      .recv_frame(
        frames::push_promise(1, 2)
          .request("GET", "https://http2.akamai.com/style.css"),
      )
      .await;
    client.recv_frame(frames::headers(2).response(200)).await;
    client.recv_frame(frames::data(1, &b""[..]).eos()).await;
    client.recv_frame(frames::data(2, &b"\x00"[..]).eos()).await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    let (req, mut stream) = srv.next().await.unwrap().unwrap();

    assert_eq!(req.method(), &http::Method::GET);

    // Start response to stream 1
    let mut s1_tx = {
      let rsp = http::Response::builder().status(200).body(()).unwrap();
      stream.send_response(rsp, false).unwrap()
    };

    // Promise stream 2, push response headers and send data
    {
      let pushed_req = http::Request::builder()
        .method("GET")
        .uri("https://http2.akamai.com/style.css")
        .body(())
        .unwrap();
      let rsp = http::Response::builder().status(200).body(()).unwrap();
      let mut push_tx = stream
        .push_request(pushed_req)
        .unwrap()
        .send_response(rsp, false)
        .unwrap();
      // Make sure nothing can queue our pushed stream before we have the PushPromise sent
      push_tx.send_data(vec![0; 1].into(), true).unwrap();
      push_tx.reserve_capacity(1);
    }

    // End response for stream 1
    s1_tx.send_data(vec![0; 0].into(), true).unwrap();

    assert!(srv.next().await.is_none());
  };

  join(client, srv).await;
}

#[tokio::test]
async fn push_request_between_data() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    client
      .assert_server_handshake_with_settings(
        frames::settings().max_concurrent_streams(100),
      )
      .await;
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    client.recv_frame(frames::headers(1).response(200)).await;
    client.recv_frame(frames::data(1, &b""[..])).await;
    client
      .recv_frame(
        frames::push_promise(1, 2)
          .request("GET", "https://http2.akamai.com/style.css"),
      )
      .await;
    client
      .recv_frame(frames::headers(2).response(200).eos())
      .await;
    client.recv_frame(frames::data(1, &b""[..]).eos()).await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    let (req, mut stream) = srv.next().await.unwrap().unwrap();

    assert_eq!(req.method(), &http::Method::GET);

    // Push response to stream 1 and send some data
    let mut s1_tx = {
      let rsp = http::Response::builder().status(200).body(()).unwrap();
      let mut tx = stream.send_response(rsp, false).unwrap();
      tx.send_data(vec![0; 0].into(), false).unwrap();
      tx
    };

    // Promise stream 2 and push response headers
    {
      let pushed_req = http::Request::builder()
        .method("GET")
        .uri("https://http2.akamai.com/style.css")
        .body(())
        .unwrap();
      let rsp = http::Response::builder().status(200).body(()).unwrap();
      stream
        .push_request(pushed_req)
        .unwrap()
        .send_response(rsp, true)
        .unwrap();
    }

    // End response for stream 1
    s1_tx.send_data(vec![0; 0].into(), true).unwrap();

    assert!(srv.next().await.is_none());
  };

  join(client, srv).await;
}

#[tokio::test]
async fn accept_with_pending_connections_after_socket_close() {
  let (transport, mut peer) = mock::new();
  let client = async move {
    peer.assert_server_handshake().await;
    peer
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    drop(peer);
  };
  let server = async move {
    let mut connection = server::handshake(transport).await.unwrap();
    assert!(connection.accept().await.is_none());
  };
  join(server, client).await;
}

#[tokio::test]
async fn recv_invalid_authority() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let bad_auth = util::byte_str("not:a/good authority");
  let mut bad_headers: frame::Headers = frames::headers(1)
    .request("GET", "https://example.com/")
    .eos()
    .into();
  bad_headers.pseudo_mut().authority = Some(bad_auth);

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    client.send_frame(bad_headers).await;
    client.recv_frame(frames::reset(1).protocol_error()).await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    assert!(srv.next().await.is_none());
  };

  join(client, srv).await;
}

#[tokio::test]
async fn recv_connection_header() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let req = |id, name, val| {
    frames::headers(id)
      .request("GET", "https://example.com/")
      .field(name, val)
      .eos()
  };

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    client.send_frame(req(1, "connection", "foo")).await;
    client.send_frame(req(3, "keep-alive", "5")).await;
    client.send_frame(req(5, "proxy-connection", "bar")).await;
    client
      .send_frame(req(7, "transfer-encoding", "chunked"))
      .await;
    client.send_frame(req(9, "upgrade", "HTTP/2")).await;
    client.recv_frame(frames::reset(1).protocol_error()).await;
    client.recv_frame(frames::reset(3).protocol_error()).await;
    client.recv_frame(frames::reset(5).protocol_error()).await;
    client.recv_frame(frames::reset(7).protocol_error()).await;
    client.recv_frame(frames::reset(9).protocol_error()).await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    assert!(srv.next().await.is_none());
  };

  join(client, srv).await;
}

#[tokio::test]
async fn sends_reset_no_error_when_req_body_is_dropped() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    client
      .send_frame(frames::headers(1).request("POST", "https://example.com/"))
      .await;
    // server responded with data before consuming POST-request's body, resulting in `RST_STREAM(NO_ERROR)`.
    client.recv_frame(frames::headers(1).response(200)).await;
    client.recv_frame(frames::data(1, vec![0; 16384])).await;
    client
      .recv_frame(frames::data(1, vec![0; 16384]).eos())
      .await;
    client
      .recv_frame(frames::reset(1).reason(Reason::NO_ERROR))
      .await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    {
      let (req, mut stream) = srv.next().await.unwrap().unwrap();
      assert_eq!(req.method(), &http::Method::POST);

      let rsp = http::Response::builder().status(200).body(()).unwrap();
      let mut tx = stream.send_response(rsp, false).unwrap();
      tx.send_data(vec![0; 16384 * 2].into(), true).unwrap();
    }
    assert!(srv.next().await.is_none());
  };

  join(client, srv).await;
}

#[tokio::test]
async fn no_error_response_body_delivered_before_rst() {
  // When a server sends a large response body and drops the request
  // body without reading it, NO_ERROR is scheduled. The response DATA
  // must still be delivered.
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    client
      .send_frame(frames::headers(1).request("POST", "https://example.com/"))
      .await;
    client.recv_frame(frames::headers(1).response(200)).await;
    client.recv_frame(frames::data(1, vec![0; 16384])).await;
    client.recv_frame(frames::data(1, vec![0; 16384])).await;
    client.recv_frame(frames::data(1, vec![0; 16384])).await;
    client.recv_frame(frames::data(1, vec![0; 16383])).await;
    // These window updates allow the full response to be delivered.
    client.send_frame(frames::window_update(0, 65535)).await;
    client.send_frame(frames::window_update(1, 65535)).await;
    client.recv_frame(frames::data(1, vec![0; 16384])).await;
    client.recv_frame(frames::data(1, vec![0; 16384])).await;
    client.recv_frame(frames::data(1, vec![0; 1]).eos()).await;
    client
      .recv_frame(frames::reset(1).reason(Reason::NO_ERROR))
      .await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    {
      let (req, mut stream) = srv.next().await.unwrap().unwrap();
      assert_eq!(req.method(), &http::Method::POST);

      let rsp = http::Response::builder().status(200).body(()).unwrap();
      let mut tx = stream.send_response(rsp, false).unwrap();
      // Response body larger than the stream window. The first 65535 bytes
      // are sent immediately, and the remaining bytes wait for the client's
      // WINDOW_UPDATE.
      tx.send_data(vec![0; 16384 * 6].into(), true).unwrap();
    }
    assert!(srv.next().await.is_none());
  };

  join(client, srv).await;
}

#[tokio::test]
async fn abrupt_shutdown() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    client
      .send_frame(frames::headers(1).request("POST", "https://example.com/"))
      .await;
    client.recv_frame(frames::go_away(1).internal_error()).await;
    client.recv_eof().await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    let (req, tx) = srv.next().await.unwrap().expect("server receives request");

    let req_fut = async move {
      let body = util::concat(req.into_body()).await;
      drop(tx);
      let err = body.expect_err("request body should error");
      assert_eq!(
        err.reason(),
        Some(Reason::INTERNAL_ERROR),
        "streams should be also error with user's reason",
      );
    };

    srv.abrupt_shutdown(Reason::INTERNAL_ERROR);

    let srv_fut = async move {
      poll_fn(move |cx| srv.poll_closed(cx))
        .await
        .expect("server");
    };

    join(req_fut, srv_fut).await;
  };

  join(client, srv).await;
}

#[tokio::test]
async fn graceful_shutdown() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    // 2^31 - 1 = 2147483647
    // Note: not using a constant in the library because library devs
    // can be unsmart.
    client.recv_frame(frames::go_away(2147483647)).await;
    client.recv_frame(frames::ping(frame::Ping::SHUTDOWN)).await;
    client
      .recv_frame(frames::headers(1).response(200).eos())
      .await;
    // Pretend this stream was sent while the GOAWAY was in flight
    client
      .send_frame(frames::headers(3).request("POST", "https://example.com/"))
      .await;
    client
      .send_frame(frames::ping(frame::Ping::SHUTDOWN).pong())
      .await;
    client.recv_frame(frames::go_away(3)).await;
    // streams sent after GOAWAY receive no response
    client
      .send_frame(frames::headers(7).request("GET", "https://example.com/"))
      .await;
    client.send_frame(frames::data(7, "").eos()).await;
    client.send_frame(frames::data(3, "").eos()).await;
    client
      .recv_frame(frames::headers(3).response(200).eos())
      .await;
    client.recv_eof().await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    let (req, mut stream) = srv.next().await.unwrap().unwrap();
    assert_eq!(req.method(), &http::Method::GET);

    srv.graceful_shutdown();

    let rsp = http::Response::builder().status(200).body(()).unwrap();
    stream.send_response(rsp, true).unwrap();

    let (req, mut stream) = srv.next().await.unwrap().unwrap();
    assert_eq!(req.method(), &http::Method::POST);
    let body = req.into_parts().1;

    let body = async move {
      let buf = util::concat(body).await.unwrap();
      assert!(buf.is_empty());

      let rsp = http::Response::builder().status(200).body(()).unwrap();
      stream.send_response(rsp, true).unwrap();
    };

    let mut srv = Box::pin(async move {
      assert!(srv.next().await.is_none(), "unexpected request");
    });
    srv.drive(body).await;
    srv.await;
  };

  join(client, srv).await;
}

#[tokio::test]
async fn goaway_even_if_client_sent_goaway() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    client
      .send_frame(
        frames::headers(5)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    // Ping-pong so as to wait until server gets req
    client.ping_pong([0; 8]).await;
    client.send_frame(frames::go_away(0)).await;
    // 2^31 - 1 = 2147483647
    // Note: not using a constant in the library because library devs
    // can be unsmart.
    client.recv_frame(frames::go_away(2147483647)).await;
    client.recv_frame(frames::ping(frame::Ping::SHUTDOWN)).await;
    client
      .recv_frame(frames::headers(5).response(200).eos())
      .await;
    client
      .send_frame(frames::ping(frame::Ping::SHUTDOWN).pong())
      .await;
    client.recv_frame(frames::go_away(5)).await;
    client.recv_eof().await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    let (req, mut stream) = srv.next().await.unwrap().unwrap();
    assert_eq!(req.method(), &http::Method::GET);

    srv.graceful_shutdown();

    let rsp = http::Response::builder().status(200).body(()).unwrap();
    stream.send_response(rsp, true).unwrap();

    assert!(srv.next().await.is_none(), "unexpected request");
  };

  join(client, srv).await;
}

#[tokio::test]
async fn client_goaway_does_not_classify_a_received_request_as_in_flight() {
  let (io, mut peer) = mock::new();
  let client = async move {
    peer.assert_server_handshake().await;
    peer
      .send_frame(frames::headers(1).request("POST", "https://example.com/"))
      .await;
    peer.recv_frame(frames::headers(1).response(200)).await;
    peer
      .send_frame(frames::go_away(0).reason(Reason::INTERNAL_ERROR))
      .await;
  };
  let server = async move {
    let mut connection = server::handshake(io).await.unwrap();
    let (request, mut reply) = connection.accept().await.unwrap().unwrap();
    let _response =
      reply.send_response(http::Response::new(()), false).unwrap();
    let mut body = request.into_body();
    let _ = poll_fn(|context| connection.poll_closed(context)).await;
    let error = body.data().await.unwrap().unwrap_err();
    assert!(!error.check_in_flight_at_go_away());
  };
  tokio::time::timeout(std::time::Duration::from_secs(3), join(server, client))
    .await
    .unwrap();
}

#[tokio::test]
async fn client_goaway_does_not_kill_remote_initiated_streams() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    // Client sends a request on stream 1
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    // Receive response headers (no END_STREAM)
    client.recv_frame(frames::headers(1).response(200)).await;
    // Client sends GOAWAY(0)
    client.send_frame(frames::go_away(0)).await;
    // Server should still be able to send the response body
    client
      .recv_frame(frames::data(1, "the response body").eos())
      .await;
    // Server sends its own GOAWAY and closes
    client.recv_frame(frames::go_away(1)).await;
    client.recv_eof().await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    let (req, mut stream) = srv.next().await.unwrap().unwrap();
    assert_eq!(req.method(), &http::Method::GET);

    // Send response headers without END_STREAM
    let rsp = http::Response::builder().status(200).body(()).unwrap();
    let mut tx = stream.send_response(rsp, false).unwrap();

    // Drive the connection while sending the body.
    // The yields ensure the connection processes the client's GOAWAY
    // before we attempt to send data.
    let send_body = async {
      // First yield: connection flushes headers. Client receives them
      // and sends GOAWAY(0).
      tokio::task::yield_now().await;
      // Second yield: connection reads and processes GOAWAY(0).
      // Before the fix, stream 1 was killed here.
      tokio::task::yield_now().await;
      // Send response body. Before the fix, this failed because
      // stream 1 was incorrectly closed by recv_go_away.
      tx.send_data("the response body".into(), true).unwrap();
    };

    let mut srv = Box::pin(async move {
      assert!(srv.next().await.is_none(), "unexpected request");
    });
    srv.drive(send_body).await;
    srv.await;
  };

  join(client, srv).await;
}

#[tokio::test]
async fn sends_reset_cancel_when_res_body_is_dropped() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    client.recv_frame(frames::headers(1).response(200)).await;
    client.recv_frame(frames::reset(1).cancel()).await;
    client
      .send_frame(
        frames::headers(3)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    client.recv_frame(frames::headers(3).response(200)).await;
    // CANCEL means "stream is no longer needed" (RFC 9113 §7). Buffered DATA
    // is discarded and RST_STREAM is sent immediately.
    client.recv_frame(frames::reset(3).cancel()).await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    {
      let (req, mut stream) = srv.next().await.unwrap().unwrap();

      assert_eq!(req.method(), &http::Method::GET);

      let rsp = http::Response::builder().status(200).body(()).unwrap();
      stream.send_response(rsp, false).unwrap();
      // SendStream dropped
    }
    {
      let (_req, mut stream) = srv.next().await.unwrap().unwrap();
      let rsp = http::Response::builder().status(200).body(()).unwrap();
      let mut tx = stream.send_response(rsp, false).unwrap();
      tx.send_data(vec![0; 10].into(), false).unwrap();
      // no send_data with eos
    }

    assert!(srv.next().await.is_none());
  };

  join(client, srv).await;
}

#[tokio::test]
async fn too_big_headers_sends_431() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_frame_eq(settings, frames::settings().max_header_list_size(64));
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .field("some-header", "some-value")
          .eos(),
      )
      .await;
    client
      .recv_frame(frames::headers(1).response(431).eos())
      .await;
    idle_ms(10).await;
  };

  let srv = async move {
    let mut srv = server::Builder::new()
      .max_header_list_size(64)
      .handshake::<_, Bytes>(io)
      .await
      .expect("handshake");

    let req = srv.next().await;
    assert!(req.is_none(), "req is {:?}", req);
  };

  join(client, srv).await;
}

#[tokio::test]
async fn too_big_headers_sends_reset_after_431_if_not_eos() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_frame_eq(settings, frames::settings().max_header_list_size(64));
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .field("some-header", "some-value"),
      )
      .await;
    client
      .recv_frame(frames::headers(1).response(431).eos())
      .await;
    client.recv_frame(frames::reset(1).protocol_error()).await;
  };

  let srv = async move {
    let mut srv = server::Builder::new()
      .max_header_list_size(64)
      .handshake::<_, Bytes>(io)
      .await
      .expect("handshake");

    let req = srv.next().await;
    assert!(req.is_none(), "req is {:?}", req);
  };

  join(client, srv).await;
}

#[tokio::test]
async fn abusive_headers_send_goaway() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_frame_eq(settings, frames::settings().max_header_list_size(64));
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .field("x-abuse", "a".repeat(200))
          .eos(),
      )
      .await;
    client
      .recv_frame(frames::go_away(0).calm().data("header_list_way_too_large"))
      .await;
  };

  let srv = async move {
    let mut srv = server::Builder::new()
      .max_header_list_size(64)
      .handshake::<_, Bytes>(io)
      .await
      .expect("handshake");

    let err = srv.next().await.unwrap().expect_err("server");
    assert!(err.is_go_away());
    assert!(err.is_library());
    assert_eq!(err.reason(), Some(Reason::ENHANCE_YOUR_CALM));
  };

  join(client, srv).await;
}

#[tokio::test]
async fn too_many_continuation_frames_sends_goaway() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_frame_eq(
      settings,
      frames::settings().max_header_list_size(1024 * 32),
    );

    // the mock impl automatically splits into CONTINUATION frames if the
    // headers are too big for one frame. So without a max header list size
    // set, we'll send a bunch of headers that will eventually get nuked.
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .field("a".repeat(10_000), "b".repeat(10_000))
          .field("c".repeat(10_000), "d".repeat(10_000))
          .field("e".repeat(10_000), "f".repeat(10_000))
          .field("g".repeat(10_000), "h".repeat(10_000))
          .field("i".repeat(10_000), "j".repeat(10_000))
          .field("k".repeat(10_000), "l".repeat(10_000))
          .field("m".repeat(10_000), "n".repeat(10_000))
          .field("o".repeat(10_000), "p".repeat(10_000))
          .field("y".repeat(10_000), "z".repeat(10_000)),
      )
      .await;
    client
      .recv_frame(frames::go_away(0).calm().data("too_many_continuations"))
      .await;
  };

  let srv = async move {
    let mut srv = server::Builder::new()
      // should mean ~3 continuation
      .max_header_list_size(1024 * 32)
      .handshake::<_, Bytes>(io)
      .await
      .expect("handshake");

    let err = srv.next().await.unwrap().expect_err("server");
    assert!(err.is_go_away());
    assert!(err.is_library());
    assert_eq!(err.reason(), Some(Reason::ENHANCE_YOUR_CALM));
  };

  join(client, srv).await;
}

#[tokio::test]
async fn pending_accept_recv_illegal_content_length_data() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    client
      .send_frame(
        frames::headers(1)
          .request("POST", "https://a.b")
          .field("content-length", "1"),
      )
      .await;
    client
      .send_frame(frames::data(1, &b"hello"[..]).eos())
      .await;
    client.recv_frame(frames::reset(1).protocol_error()).await;
    idle_ms(10).await;
  };

  let srv = async move {
    let mut srv = server::Builder::new()
      .handshake::<_, Bytes>(io)
      .await
      .expect("handshake");

    let _req = srv.next().await.expect("req").expect("is_ok");
  };

  join(client, srv).await;
}

#[tokio::test]
async fn poll_reset() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    idle_ms(10).await;
    client.send_frame(frames::reset(1).cancel()).await;
  };

  let srv = async move {
    let mut srv = server::Builder::new()
      .handshake::<_, Bytes>(io)
      .await
      .expect("handshake");
    let (_req, mut tx) = srv.next().await.expect("server").unwrap();
    let conn = async move {
      let req = srv.next().await;
      assert!(req.is_none(), "no second request");
    };
    join(conn, async move {
      let reason = poll_fn(move |cx| tx.poll_reset(cx))
        .await
        .expect("poll_reset");
      assert_eq!(reason, Reason::CANCEL);
    })
    .await;
  };
  join(client, srv).await;
}

#[tokio::test]
async fn poll_reset_io_error() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);

    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    idle_ms(10).await;
  };

  let srv = async move {
    let mut srv = server::Builder::new()
      .handshake::<_, Bytes>(io)
      .await
      .expect("handshake");

    let (_req, mut tx) = srv.next().await.expect("server").unwrap();
    let conn = async move {
      let req = srv.next().await;
      assert!(req.is_none(), "no second request");
    };
    join(conn, async move {
      poll_fn(move |cx| tx.poll_reset(cx))
        .await
        .expect_err("poll_reset should error")
    })
    .await;
  };

  join(client, srv).await;
}

#[tokio::test]
async fn poll_reset_after_send_response_is_user_error() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    client.recv_frame(frames::headers(1).response(200)).await;
    client
      .recv_frame(
        // After the error, our server will drop the handles,
        // meaning we receive a RST_STREAM here.
        frames::reset(1).cancel(),
      )
      .await;
    idle_ms(10).await;
  };

  let srv = async move {
    let mut srv = server::Builder::new()
      .handshake::<_, Bytes>(io)
      .await
      .expect("handshake");

    let (_req, mut tx) = srv.next().await.expect("server").expect("request");
    let conn = async move {
      let req = srv.next().await;
      assert!(req.is_none(), "no second request");
    };
    tx.send_response(Response::new(()), false)
      .expect("response");
    drop(_req);
    join(
      async {
        poll_fn(move |cx| tx.poll_reset(cx))
          .await
          .expect_err("poll_reset should error")
      },
      conn,
    )
    .await;
  };

  join(client, srv).await;
}

#[tokio::test]
async fn server_error_on_unclean_shutdown() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let srv = server::Builder::new().handshake::<_, Bytes>(io);

  client.write_all(b"PRI *").await.expect("write");
  drop(client);

  srv.await.expect_err("should error");
}

#[tokio::test]
async fn server_error_on_status_in_request() {
  h2_support::trace_init!();

  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    client
      .send_frame(frames::headers(1).status(StatusCode::OK))
      .await;
    client.recv_frame(frames::reset(1).protocol_error()).await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");

    assert!(srv.next().await.is_none());
  };

  join(client, srv).await;
}

#[tokio::test]
async fn request_without_authority() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "/just-a-path")
          .field("host", "example.com")
          .scheme("http")
          .eos(),
      )
      .await;
    client
      .recv_frame(frames::headers(1).response(200).eos())
      .await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    let (req, mut stream) = srv.next().await.unwrap().unwrap();
    assert_eq!(req.uri().path(), "/just-a-path");

    let rsp = Response::new(());
    stream.send_response(rsp, true).unwrap();

    assert!(srv.next().await.is_none());
  };

  join(client, srv).await;
}

#[tokio::test]
async fn serve_when_request_in_response_extensions() {
  use std::sync::Arc;
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    client
      .recv_frame(frames::headers(1).response(200).eos())
      .await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    let (req, mut stream) = srv.next().await.unwrap().unwrap();

    let mut rsp = http::Response::new(());
    rsp.extensions_mut().insert(Arc::new(req));
    stream.send_response(rsp, true).unwrap();

    assert!(srv.next().await.is_none());
  };

  join(client, srv).await;
}

#[tokio::test]
async fn send_reset_explicitly() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    client
      .recv_frame(frames::reset(1).reason(Reason::ENHANCE_YOUR_CALM))
      .await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");
    let (_req, mut stream) = srv.next().await.unwrap().unwrap();

    stream.send_reset(Reason::ENHANCE_YOUR_CALM);

    assert!(srv.next().await.is_none());
  };

  join(client, srv).await;
}

#[tokio::test]
async fn send_reset_explicitly_does_not_affect_local_limit() {
  h2_support::trace_init!();
  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;
    assert_default_settings!(settings);
    for s in (1..9).step_by(2) {
      client
        .send_frame(
          frames::headers(s)
            .request("GET", "https://example.com/")
            .eos(),
        )
        .await;
      client
        .recv_frame(frames::reset(s).reason(Reason::INTERNAL_ERROR))
        .await;
    }
  };

  let srv = async move {
    let mut srv = server::Builder::new()
      .max_local_error_reset_streams(Some(3))
      .handshake::<_, Bytes>(io)
      .await
      .expect("handshake");

    for _s in (1..9).step_by(2) {
      let (_req, mut stream) = srv.next().await.unwrap().unwrap();
      stream.send_reset(Reason::INTERNAL_ERROR);
    }

    assert!(srv.next().await.is_none());
  };

  join(client, srv).await;
}

#[tokio::test]
async fn extended_connect_protocol_disabled_by_default() {
  h2_support::trace_init!();

  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;

    assert_eq!(settings.is_extended_connect_protocol_enabled(), None);

    client
      .send_frame(frames::headers(1).pseudo(frame::Pseudo::request(
        Method::CONNECT,
        uri::Uri::from_static("http://bread/baguette"),
        Protocol::from_static("the-bread-protocol").into(),
      )))
      .await;

    client.recv_frame(frames::reset(1).protocol_error()).await;
  };

  let srv = async move {
    let mut srv = server::handshake(io).await.expect("handshake");

    poll_fn(move |cx| srv.poll_closed(cx))
      .await
      .expect("server");
  };

  join(client, srv).await;
}

#[tokio::test]
async fn extended_connect_protocol_enabled_during_handshake() {
  h2_support::trace_init!();

  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;

    assert_eq!(settings.is_extended_connect_protocol_enabled(), Some(true));

    client
      .send_frame(frames::headers(1).pseudo(frame::Pseudo::request(
        Method::CONNECT,
        uri::Uri::from_static("http://bread/baguette"),
        Protocol::from_static("the-bread-protocol").into(),
      )))
      .await;

    client.recv_frame(frames::headers(1).response(200)).await;
  };

  let srv = async move {
    let mut builder = server::Builder::new();

    builder.enable_connect_protocol();

    let mut srv = builder.handshake::<_, Bytes>(io).await.expect("handshake");

    let (req, mut stream) = srv.next().await.unwrap().unwrap();

    assert_eq!(
      req.extensions().get::<crate::ext::Protocol>(),
      Some(&crate::ext::Protocol::from_static("the-bread-protocol"))
    );

    let rsp = Response::new(());
    stream.send_response(rsp, false).unwrap();

    poll_fn(move |cx| srv.poll_closed(cx))
      .await
      .expect("server");
  };

  join(client, srv).await;
}

#[tokio::test]
async fn reject_pseudo_protocol_on_non_connect_request() {
  h2_support::trace_init!();

  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;

    assert_eq!(settings.is_extended_connect_protocol_enabled(), Some(true));

    client
      .send_frame(frames::headers(1).pseudo(frame::Pseudo::request(
        Method::GET,
        uri::Uri::from_static("http://bread/baguette"),
        Some(Protocol::from_static("the-bread-protocol")),
      )))
      .await;

    client.recv_frame(frames::reset(1).protocol_error()).await;
  };

  let srv = async move {
    let mut builder = server::Builder::new();

    builder.enable_connect_protocol();

    let mut srv = builder.handshake::<_, Bytes>(io).await.expect("handshake");

    assert!(srv.next().await.is_none());

    poll_fn(move |cx| srv.poll_closed(cx))
      .await
      .expect("server");
  };

  join(client, srv).await;
}

#[tokio::test]
async fn reject_extended_connect_request_without_scheme() {
  h2_support::trace_init!();

  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;

    assert_eq!(settings.is_extended_connect_protocol_enabled(), Some(true));

    client
      .send_frame(frames::headers(1).pseudo(frame::Pseudo {
        method: Method::CONNECT.into(),
        authority: util::byte_str("example.com").into(),
        path: util::byte_str("/").into(),
        protocol: Protocol::from("the-bread-protocol").into(),
        ..Default::default()
      }))
      .await;

    client.recv_frame(frames::reset(1).protocol_error()).await;
  };

  let srv = async move {
    let mut builder = server::Builder::new();

    builder.enable_connect_protocol();

    let mut srv = builder.handshake::<_, Bytes>(io).await.expect("handshake");

    assert!(srv.next().await.is_none());

    poll_fn(move |cx| srv.poll_closed(cx))
      .await
      .expect("server");
  };

  join(client, srv).await;
}

#[tokio::test]
async fn reject_extended_connect_request_without_path() {
  h2_support::trace_init!();

  let (io, mut client) = mock::new();

  let client = async move {
    let settings = client.assert_server_handshake().await;

    assert_eq!(settings.is_extended_connect_protocol_enabled(), Some(true));

    client
      .send_frame(frames::headers(1).pseudo(frame::Pseudo {
        method: Method::CONNECT.into(),
        authority: util::byte_str("example.com").into(),
        scheme: util::byte_str("https").into(),
        protocol: Protocol::from("the-bread-protocol").into(),
        ..Default::default()
      }))
      .await;

    client.recv_frame(frames::reset(1).protocol_error()).await;
  };

  let srv = async move {
    let mut builder = server::Builder::new();

    builder.enable_connect_protocol();

    let mut srv = builder.handshake::<_, Bytes>(io).await.expect("handshake");

    assert!(srv.next().await.is_none());

    poll_fn(move |cx| srv.poll_closed(cx))
      .await
      .expect("server");
  };

  join(client, srv).await;
}

#[tokio::test]
async fn reject_informational_status_header_in_request() {
  h2_support::trace_init!();

  let (io, mut client) = mock::new();

  let client = async move {
    let _ = client.assert_server_handshake().await;

    let status_code = 128;
    assert!(StatusCode::from_u16(status_code)
      .unwrap()
      .is_informational());

    client
      .send_frame(frames::headers(1).response(status_code))
      .await;

    client.recv_frame(frames::reset(1).protocol_error()).await;
  };

  let srv = async move {
    let builder = server::Builder::new();
    let mut srv = builder.handshake::<_, Bytes>(io).await.expect("handshake");

    poll_fn(move |cx| srv.poll_closed(cx))
      .await
      .expect("server");
  };

  join(client, srv).await;
}

#[tokio::test]
async fn client_drop_connection_without_close_notify() {
  h2_support::trace_init!();

  let (io, mut client) = mock::new();
  let client = async move {
    let _recv_settings = client.assert_server_handshake().await;
    client
      .send_frame(frames::headers(1).request("GET", "https://example.com/"))
      .await;
    client.send_frame(frames::data(1, &b"hello"[..])).await;
    client.recv_frame(frames::headers(1).response(200)).await;

    client.close_without_notify(); // Client closed without notify causing UnexpectedEof
  };

  let mut builder = server::Builder::new();
  builder.max_concurrent_streams(1);

  let h2 = async move {
    let mut srv = builder.handshake::<_, Bytes>(io).await.expect("handshake");
    let (req, mut stream) = srv.next().await.unwrap().unwrap();

    assert_eq!(req.method(), &http::Method::GET);

    let rsp = http::Response::builder().status(200).body(()).unwrap();
    stream.send_response(rsp, false).unwrap();

    // Step the conn state forward and hitting the EOF
    // But we have no outstanding request from client to be satisfied, so we should not return
    // an error
    poll_fn(|cx| srv.poll_closed(cx)).await.unwrap();
  };

  join(client, h2).await;
}

#[tokio::test]
async fn init_window_size_smaller_than_default_should_use_default_before_ack() {
  h2_support::trace_init!();

  let (io, mut client) = mock::new();
  let client = async move {
    // Client can send in some data before ACK;
    // Server needs to make sure the Recv stream has default window size
    // as per https://datatracker.ietf.org/doc/html/rfc9113#name-initial-flow-control-window
    client.write_preface().await;
    client
      .send(frame::Settings::default().into())
      .await
      .unwrap();
    client.next().await.expect("unexpected EOF").unwrap();
    client
      .send_frame(frames::headers(1).request("GET", "https://example.com/"))
      .await;
    client.send_frame(frames::data(1, &b"hello"[..])).await;
    client.send(frame::Settings::ack().into()).await.unwrap();
    client.next().await;
    client
      .recv_frame(frames::headers(1).response(200).eos())
      .await;
  };

  let mut builder = server::Builder::new();
  builder.max_concurrent_streams(1);
  builder.initial_window_size(1);
  let h2 = async move {
    let mut srv = builder.handshake::<_, Bytes>(io).await.expect("handshake");
    let (req, mut stream) = srv.next().await.unwrap().unwrap();

    assert_eq!(req.method(), &http::Method::GET);

    let rsp = http::Response::builder().status(200).body(()).unwrap();
    stream.send_response(rsp, true).unwrap();

    // Drive the state forward
    poll_fn(|cx| srv.poll_closed(cx)).await.unwrap();
  };

  join(client, h2).await;
}

#[tokio::test]
async fn remote_reset_does_not_panic_connection_driver() {
  h2_support::trace_init!();

  let (mut client_io, server_io) = tokio::io::duplex(256 * 1024);
  let server_task = tokio::spawn(async move {
    let mut server = server::handshake(server_io).await.unwrap();

    while let Some(Ok(_)) = server.next().await {}
  });

  client_io
    .write_all(ADVERSARIAL_WIRE)
    .await
    .expect("write adversarial wire");
  client_io.shutdown().await.unwrap();

  tokio::time::timeout(std::time::Duration::from_secs(1), server_task)
    .await
    .expect("server task timed out")
    .expect("server task panicked");
}

#[tokio::test]
async fn dropped_push_before_flush_sends_reset() {
  let (io, mut client) = mock::new();
  let peer = async move {
    client.assert_server_handshake().await;
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    client
      .recv_frame(
        frames::push_promise(1, 2).request("GET", "https://example.com/style"),
      )
      .await;
    client.recv_frame(frames::reset(2).cancel()).await;
    client
      .recv_frame(frames::headers(1).response(200).eos())
      .await;
  };
  let server = async move {
    let mut connection = server::Builder::new()
      .max_concurrent_reset_streams(0)
      .handshake::<_, Bytes>(io)
      .await
      .unwrap();
    let (_, mut response) = connection.next().await.unwrap().unwrap();
    let request = Request::get("https://example.com/style").body(()).unwrap();
    drop(response.push_request(request).unwrap());
    response.send_response(Response::new(()), true).unwrap();
    assert!(poll_fn(|cx| response.poll_reset(cx)).await.is_err());
    assert!(connection.next().await.is_none());
  };
  join(peer, server).await;
}

#[tokio::test]
async fn reset_during_a_partial_final_write_discards_the_remaining_chunks() {
  let (transport, mut peer) = mock::new();
  let (blocked, wait_for_write) = oneshot::channel();
  let client = async move {
    peer.assert_server_handshake().await;
    peer
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    peer.buffer_bytes(11).await;
    blocked.send(()).unwrap();
    peer.recv_frame(frames::headers(1).response(200)).await;
    peer.recv_frame(frames::data(1, vec![1; 16_384])).await;
    peer.recv_frame(frames::reset(1).cancel()).await;
  };
  let server = async move {
    let mut connection = server::handshake(transport).await.unwrap();
    let (_request, mut response) = connection.accept().await.unwrap().unwrap();
    let mut body = response.send_response(Response::new(()), false).unwrap();
    body.send_data(Bytes::from(vec![1; 32_768]), true).unwrap();
    let reset = async move {
      wait_for_write.await.unwrap();
      body.send_reset(Reason::CANCEL);
    };
    let (_, result) = join(reset, connection.accept()).await;
    assert!(result.is_none());
  };
  tokio::time::timeout(Duration::from_secs(3), join(client, server))
    .await
    .unwrap();
}

#[tokio::test]
async fn reset_before_push_cancels_child() {
  let (io, mut client) = mock::new();
  let peer = async move {
    client.assert_server_handshake().await;
    client
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    client.recv_frame(frames::reset(1).cancel()).await;
  };
  let server = async move {
    let mut connection = server::handshake(io).await.unwrap();
    let (_, mut response) = connection.next().await.unwrap().unwrap();
    let request = Request::get("https://example.com/style").body(()).unwrap();
    let mut push = response.push_request(request).unwrap();
    let mut body = push.send_response(Response::new(()), false).unwrap();
    body
      .send_data(Bytes::from_static(b"content"), false)
      .unwrap();
    response.send_reset(Reason::CANCEL);
    assert!(body.send_data(Bytes::new(), true).is_err());
    assert!(connection.next().await.is_none());
  };
  join(peer, server).await;
}

#[tokio::test]
async fn cancelling_a_parent_releases_later_promises_before_flush() {
  let (transport, mut peer) = mock::new();
  let client = async move {
    peer.assert_server_handshake().await;
    for identifier in [1, 3] {
      peer
        .send_frame(
          frames::headers(identifier)
            .request("GET", "https://example.com/")
            .eos(),
        )
        .await;
    }
    peer.recv_frame(frames::reset(1).cancel()).await;
    peer
      .recv_frame(
        frames::push_promise(3, 6).request("GET", "https://example.com/style"),
      )
      .await;
    peer
      .recv_frame(frames::headers(3).response(200).eos())
      .await;
  };
  let server = async move {
    let mut connection = server::handshake(transport).await.unwrap();
    let (_, mut first) = connection.accept().await.unwrap().unwrap();
    let (_, mut second) = connection.accept().await.unwrap().unwrap();
    let request =
      || Request::get("https://example.com/style").body(()).unwrap();
    let _promises = [
      first.push_request(request()).unwrap(),
      first.push_request(request()).unwrap(),
      second.push_request(request()).unwrap(),
    ];
    first.send_reset(Reason::CANCEL);
    second.send_response(Response::new(()), true).unwrap();
    assert!(connection.accept().await.is_none());
  };
  tokio::time::timeout(Duration::from_secs(3), join(server, client))
    .await
    .unwrap();
}

#[tokio::test]
async fn promises_follow_stream_ids_across_parents() {
  for (should_cancel, is_blocked) in
    [(false, false), (true, false), (true, true)]
  {
    let (transport, mut peer) = mock::new();
    let client = async move {
      peer
        .assert_server_handshake_with_settings(
          frames::settings().initial_window_size(if is_blocked {
            16_384
          } else {
            0
          }),
        )
        .await;
      for id in [1, 3] {
        peer
          .send_frame(
            frames::headers(id)
              .request("GET", "https://example.com/")
              .eos(),
          )
          .await;
      }
      if is_blocked {
        peer.buffer_bytes(11).await;
        peer.send_frame(frames::reset(1).cancel()).await;
      }
      peer.recv_frame(frames::headers(1).response(200)).await;
      if is_blocked {
        peer.recv_frame(frames::data(1, vec![1; 16_384])).await;
      } else if should_cancel {
        peer.send_frame(frames::reset(1).cancel()).await;
      }
      if !is_blocked {
        for id in [2, 4] {
          peer
            .recv_frame(
              frames::push_promise(1, id)
                .request("GET", "https://example.com/style"),
            )
            .await;
        }
      }
      peer
        .recv_frame(
          frames::push_promise(3, 6)
            .request("GET", "https://example.com/style"),
        )
        .await;
      peer
        .recv_frame(frames::headers(3).response(200).eos())
        .await;
    };
    let server = async move {
      let mut connection = server::handshake(transport).await.unwrap();
      let (_, mut first) = connection.accept().await.unwrap().unwrap();
      let (_, mut second) = connection.accept().await.unwrap().unwrap();
      let mut body = first.send_response(Response::new(()), false).unwrap();
      let payload = if is_blocked {
        Bytes::from(vec![1; 16_384])
      } else {
        Bytes::from_static(b"x")
      };
      body.send_data(payload, false).unwrap();
      let request =
        || Request::get("https://example.com/style").body(()).unwrap();
      let _promises = [
        first.push_request(request()).unwrap(),
        first.push_request(request()).unwrap(),
        second.push_request(request()).unwrap(),
      ];
      second.send_response(Response::new(()), true).unwrap();
      assert!(connection.accept().await.is_none());
    };
    tokio::time::timeout(Duration::from_secs(3), join(server, client))
      .await
      .unwrap();
  }
}

#[tokio::test]
async fn graceful_shutdown_accepts_a_reset_for_a_reserved_push() {
  let (transport, mut peer) = mock::new();
  let (sent, received) = oneshot::channel();
  let client = async move {
    peer.assert_server_handshake().await;
    peer
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    peer
      .recv_frame(
        frames::push_promise(1, 2).request("GET", "https://example.com/style"),
      )
      .await;
    peer
      .recv_frame(frames::headers(1).response(200).eos())
      .await;
    sent.send(()).unwrap();
    peer.recv_frame(frames::go_away(2_147_483_647)).await;
    peer.recv_frame(frames::ping(frame::Ping::SHUTDOWN)).await;
    peer
      .send_frame(frames::ping(frame::Ping::SHUTDOWN).pong())
      .await;
    peer.recv_frame(frames::go_away(1)).await;
    peer.send_frame(frames::reset(2).cancel()).await;
    peer.recv_eof().await;
  };
  let server = async move {
    let mut connection = server::handshake(transport).await.unwrap();
    let mut pushed = {
      let (_, mut parent) = connection.accept().await.unwrap().unwrap();
      let request = Request::get("https://example.com/style").body(()).unwrap();
      let child = parent.push_request(request).unwrap();
      parent.send_response(Response::new(()), true).unwrap();
      child
    };
    Box::pin(connection.accept()).drive(received).await.unwrap();
    connection.graceful_shutdown();
    let cancelled = async move {
      let reason = poll_fn(|cx| pushed.poll_reset(cx)).await.unwrap();
      assert_eq!(reason, Reason::CANCEL);
    };
    let (result, _) = join(connection.accept(), cancelled).await;
    assert!(result.is_none());
  };
  tokio::time::timeout(Duration::from_secs(3), join(client, server))
    .await
    .unwrap();
}

#[tokio::test]
async fn notified_push_keeps_a_draining_connection_alive() {
  let (transport, mut peer) = mock::new();
  let (sent, received) = oneshot::channel();
  let client = async move {
    peer.assert_server_handshake().await;
    peer
      .send_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    peer
      .recv_frame(
        frames::push_promise(1, 2).request("GET", "https://example.com/style"),
      )
      .await;
    peer
      .recv_frame(frames::headers(1).response(200).eos())
      .await;
    peer.send_frame(frames::go_away(2)).await;
    peer.send_frame(frames::ping([7; 8])).await;
    peer.recv_frame(frames::ping([7; 8]).pong()).await;
    sent.send(()).unwrap();
    peer
      .recv_frame(frames::headers(2).response(200).eos())
      .await;
    peer.recv_frame(frames::go_away(1)).await;
    peer.recv_eof().await;
  };
  let server = async move {
    let mut connection = server::handshake(transport).await.unwrap();
    let mut pushed = {
      let (_, mut parent) = connection.accept().await.unwrap().unwrap();
      let request = Request::get("https://example.com/style").body(()).unwrap();
      let child = parent.push_request(request).unwrap();
      parent.send_response(Response::new(()), true).unwrap();
      child
    };
    let respond = async move {
      received.await.unwrap();
      pushed.send_response(Response::new(()), true).unwrap();
    };
    let (result, _) = join(connection.accept(), respond).await;
    assert!(result.is_none());
  };
  tokio::time::timeout(Duration::from_secs(3), join(client, server))
    .await
    .unwrap();
}

#[tokio::test]
async fn explicit_push_reset_bypasses_the_stream_limit() {
  for is_explicit in [true, false] {
    let (transport, mut peer) = mock::new();
    let client = async move {
      peer
        .assert_server_handshake_with_settings(
          frames::settings().max_concurrent_streams(0),
        )
        .await;
      peer
        .send_frame(
          frames::headers(1)
            .request("GET", "https://example.com/")
            .eos(),
        )
        .await;
      peer
        .recv_frame(
          frames::push_promise(1, 2)
            .request("GET", "https://example.com/style"),
        )
        .await;
      peer.recv_frame(frames::reset(2).cancel()).await;
      peer
        .recv_frame(frames::headers(1).response(200).eos())
        .await;
    };
    let server = async move {
      let mut connection = server::handshake(transport).await.unwrap();
      let (_, mut response) = connection.accept().await.unwrap().unwrap();
      let request = Request::get("https://example.com/style").body(()).unwrap();
      {
        let mut pushed = response.push_request(request).unwrap();
        if is_explicit {
          pushed.send_reset(Reason::CANCEL);
        } else {
          let mut body =
            pushed.send_response(Response::new(()), false).unwrap();
          body.send_data(Bytes::from_static(b"body"), false).unwrap();
        }
      }
      response.send_response(Response::new(()), true).unwrap();
      assert!(connection.accept().await.is_none());
    };
    tokio::time::timeout(Duration::from_secs(3), join(server, client))
      .await
      .unwrap();
  }
}

#[tokio::test]
async fn reject_content_for_responses_without_a_body() {
  for (method, status) in
    [("GET", 204), ("GET", 205), ("GET", 304), ("HEAD", 200)]
  {
    let (transport, mut peer) = mock::new();
    let client = async move {
      peer.assert_server_handshake().await;
      peer
        .send_frame(
          frames::headers(1)
            .request(method, "https://example.com/")
            .eos(),
        )
        .await;
      peer.recv_frame(frames::headers(1).response(status)).await;
      peer.recv_frame(frames::data(1, "").eos()).await;
    };
    let server = async move {
      let mut connection = server::handshake(transport).await.unwrap();
      let (_, mut response) = connection.accept().await.unwrap().unwrap();
      let headers = Response::builder().status(status).body(()).unwrap();
      let mut body = response.send_response(headers, false).unwrap();
      assert!(body
        .send_data(Bytes::from_static(b"invalid"), true)
        .is_err());
      body.send_data(Bytes::new(), true).unwrap();
      assert!(connection.accept().await.is_none());
    };
    join(server, client).await;
  }
}
