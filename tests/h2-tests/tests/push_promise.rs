use futures::{StreamExt, TryStreamExt};
use h2_support::prelude::*;

#[tokio::test]
async fn recv_push_works() {
  h2_support::trace_init!();

  let (io, mut srv) = mock::new();
  let mock = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://http2.akamai.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(404)).await;
    srv
      .send_frame(
        frames::push_promise(1, 2)
          .request("GET", "https://http2.akamai.com/style.css"),
      )
      .await;
    srv.send_frame(frames::data(1, "").eos()).await;
    srv.send_frame(frames::headers(2).response(103)).await;
    srv.send_frame(frames::headers(2).response(200)).await;
    srv.send_frame(frames::data(2, "promised_data").eos()).await;
  };
  let h2 = async move {
    let (mut client, mut h2) = client::handshake(io).await.unwrap();
    let request = Request::builder()
      .method(Method::GET)
      .uri("https://http2.akamai.com/")
      .body(())
      .unwrap();
    let (mut resp, _) = client.send_request(request, true).unwrap();
    let pushed = resp.push_promises();
    let check_resp_status = async move {
      let resp = resp.await.unwrap();
      assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    };
    let check_pushed_response = async move {
      let p = pushed.and_then(|headers| async move {
        let (request, response) = headers.into_parts();
        assert_eq!(request.into_parts().0.method, Method::GET);
        let resp = response.await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let b = util::concat(resp.into_body()).await.unwrap();
        assert_eq!(b, "promised_data");
        Ok(())
      });
      let ps: Vec<_> = p.try_collect().await.unwrap();
      assert_eq!(1, ps.len())
    };

    h2.drive(join(check_resp_status, check_pushed_response))
      .await;
  };

  join(mock, h2).await;
}

#[tokio::test]
async fn pushed_streams_arent_dropped_too_early() {
  // tests that by default, received push promises work
  h2_support::trace_init!();

  let (io, mut srv) = mock::new();
  let mock = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://http2.akamai.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(404)).await;
    srv
      .send_frame(
        frames::push_promise(1, 2)
          .request("GET", "https://http2.akamai.com/style.css"),
      )
      .await;
    srv
      .send_frame(
        frames::push_promise(1, 4)
          .request("GET", "https://http2.akamai.com/style2.css"),
      )
      .await;
    srv.send_frame(frames::data(1, "").eos()).await;
    idle_ms(10).await;
    srv.send_frame(frames::headers(2).response(200)).await;
    srv.send_frame(frames::headers(4).response(200).eos()).await;
    srv.send_frame(frames::data(2, "").eos()).await;
    srv.recv_eof().await;
  };

  let h2 = async move {
    let (mut client, mut h2) = client::handshake(io).await.unwrap();
    let request = Request::builder()
      .method(Method::GET)
      .uri("https://http2.akamai.com/")
      .body(())
      .unwrap();
    let (mut resp, _) = client.send_request(request, true).unwrap();
    let mut pushed = resp.push_promises();
    let check_status = async move {
      let resp = resp.await.unwrap();
      assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    };

    let check_pushed = async move {
      let mut count = 0;
      while let Some(headers) = pushed.next().await {
        let (request, response) = headers.unwrap().into_parts();
        assert_eq!(request.into_parts().0.method, Method::GET);
        let resp = response.await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        count += 1;
      }
      assert_eq!(2, count);
    };

    drop(client);

    h2.drive(join(check_pushed, check_status)).await;
    h2.await.expect("client");
  };

  join(mock, h2).await;
}

#[tokio::test]
async fn recv_push_when_push_disabled_is_conn_error() {
  h2_support::trace_init!();

  let (io, mut srv) = mock::new();
  let mock = async move {
    let _ = srv.assert_client_handshake().await;
    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://http2.akamai.com/")
          .eos(),
      )
      .await;
    srv
      .send_frame(
        frames::push_promise(1, 2)
          .request("GET", "https://http2.akamai.com/style.css"),
      )
      .await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
    srv.recv_frame(frames::go_away(0).protocol_error()).await;
  };

  let h2 = async move {
    let (mut client, h2) = client::Builder::new()
      .enable_push(false)
      .handshake::<_, Bytes>(io)
      .await
      .unwrap();
    let request = Request::builder()
      .method(Method::GET)
      .uri("https://http2.akamai.com/")
      .body(())
      .unwrap();

    let req = async move {
      let res = client.send_request(request, true).unwrap().0.await;
      let err = res.unwrap_err();
      assert_eq!(
        err.to_string(),
        "connection error detected: unspecific protocol error detected"
      );
    };

    // client should see a protocol error
    let conn = async move {
      let res = h2.await;
      let err = res.unwrap_err();
      assert_eq!(
        err.to_string(),
        "connection error detected: unspecific protocol error detected"
      );
    };

    join(conn, req).await;
  };

  join(mock, h2).await;
}

#[tokio::test]
async fn pending_push_promises_reset_when_dropped() {
  h2_support::trace_init!();

  let (io, mut srv) = mock::new();
  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://http2.akamai.com/")
          .eos(),
      )
      .await;
    srv
      .send_frame(
        frames::push_promise(1, 2)
          .request("GET", "https://http2.akamai.com/style.css"),
      )
      .await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
    srv.recv_frame(frames::reset(2).cancel()).await;
  };

  let client = async move {
    let (mut client, mut conn) = client::handshake(io).await.unwrap();
    let request = Request::builder()
      .method(Method::GET)
      .uri("https://http2.akamai.com/")
      .body(())
      .unwrap();
    let req = async {
      let resp = client
        .send_request(request, true)
        .unwrap()
        .0
        .await
        .expect("response");
      assert_eq!(resp.status(), StatusCode::OK);
    };

    conn.drive(req).await;
    conn.await.expect("client");
    drop(client);
  };

  join(srv, client).await;
}

#[tokio::test]
async fn recv_push_promise_over_max_header_list_size() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_frame_eq(settings, frames::settings().max_header_list_size(64));
    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://http2.akamai.com/")
          .eos(),
      )
      .await;
    srv
      .send_frame(
        frames::push_promise(1, 2)
          .request("GET", "https://http2.akamai.com/style.css"),
      )
      .await;
    srv.recv_frame(frames::reset(2).protocol_error()).await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
    idle_ms(10).await;
  };

  let client = async move {
    let (mut client, mut conn) = client::Builder::new()
      .max_header_list_size(64)
      .handshake::<_, Bytes>(io)
      .await
      .expect("handshake");
    let request = Request::builder()
      .uri("https://http2.akamai.com/")
      .body(())
      .unwrap();

    let req = async move {
      let resp = client
        .send_request(request, true)
        .expect("send_request")
        .0
        .await
        .expect("response");
      assert_eq!(resp.status(), StatusCode::OK);
    };

    conn.drive(req).await;
    conn.await.expect("client");
  };
  join(srv, client).await;
}

#[tokio::test]
async fn recv_invalid_push_promise_headers_is_stream_protocol_error() {
  // Unsafe method or content length is stream protocol error
  h2_support::trace_init!();

  let (io, mut srv) = mock::new();
  let mock = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://http2.akamai.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(404)).await;
    srv
      .send_frame(
        frames::push_promise(1, 2)
          .request("POST", "https://http2.akamai.com/style.css"),
      )
      .await;
    srv
      .send_frame(
        frames::push_promise(1, 4)
          .request("GET", "https://http2.akamai.com/style.css")
          .field(http::header::CONTENT_LENGTH, 1),
      )
      .await;
    srv
      .send_frame(
        frames::push_promise(1, 6)
          .request("GET", "https://http2.akamai.com/style.css")
          .field(http::header::CONTENT_LENGTH, 0),
      )
      .await;
    srv.send_frame(frames::data(1, "").eos()).await;
    srv.recv_frame(frames::reset(2).protocol_error()).await;
    srv.recv_frame(frames::reset(4).protocol_error()).await;
    srv.send_frame(frames::headers(6).response(200).eos()).await;
  };

  let h2 = async move {
    let (mut client, mut h2) = client::handshake(io).await.unwrap();
    let request = Request::builder()
      .method(Method::GET)
      .uri("https://http2.akamai.com/")
      .body(())
      .unwrap();
    let (mut resp, _) = client.send_request(request, true).unwrap();
    let check_pushed_response = async move {
      let pushed = resp.push_promises();
      let p = pushed.and_then(|headers| headers.into_parts().1);
      let ps: Vec<_> = p.try_collect().await.unwrap();
      // CONTENT_LENGTH = 0 is ok
      assert_eq!(1, ps.len());
    };
    h2.drive(check_pushed_response).await;
  };

  join(mock, h2).await;
}

#[tokio::test]
async fn invalid_push_authority_only_resets_the_promised_stream() {
  // if server is foo.com, :authority = bar.com is stream error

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
    peer
      .send_frame(
        frames::push_promise(1, 2)
          .request("GET", "https://other.example/style")
          .field("host", "example.com"),
      )
      .await;
    peer.recv_frame(frames::reset(2).protocol_error()).await;
    let mut pseudo = frame::Pseudo::request(
      Method::GET,
      "https://example.com/style".parse().unwrap(),
      None,
    );
    pseudo.authority = None;
    let mut fields = HeaderMap::new();
    fields.insert("host", "example.com".parse().unwrap());
    peer
      .send_frame(frame::PushPromise::new(1.into(), 4.into(), pseudo, fields))
      .await;
    peer.recv_frame(frames::reset(4).protocol_error()).await;
    peer
      .send_frame(frames::headers(1).response(200).eos())
      .await;
  };
  let client = async move {
    let (mut client, mut connection) =
      client::handshake(transport).await.unwrap();
    let request = Request::get("https://example.com/").body(()).unwrap();
    let (mut response, _) = client.send_request(request, true).unwrap();
    let mut pushes = response.push_promises();
    assert_eq!(
      connection.drive(response).await.unwrap().status(),
      StatusCode::OK
    );
    assert!(pushes.next().await.is_none());
  };
  join(server, client).await;
}

#[tokio::test]
async fn recv_push_promise_skipped_stream_id() {
  h2_support::trace_init!();

  let (io, mut srv) = mock::new();
  let mock = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://http2.akamai.com/")
          .eos(),
      )
      .await;
    srv
      .send_frame(
        frames::push_promise(1, 4)
          .request("GET", "https://http2.akamai.com/style.css"),
      )
      .await;
    srv
      .send_frame(
        frames::push_promise(1, 2)
          .request("GET", "https://http2.akamai.com/style.css"),
      )
      .await;
    srv.recv_frame(frames::go_away(0).protocol_error()).await;
  };

  let h2 = async move {
    let (mut client, h2) = client::handshake(io).await.unwrap();
    let request = Request::builder()
      .method(Method::GET)
      .uri("https://http2.akamai.com/")
      .body(())
      .unwrap();

    let req = async move {
      let err = client
        .send_request(request, true)
        .unwrap()
        .0
        .await
        .unwrap_err();
      assert_eq!(
        err.to_string(),
        "connection error detected: unspecific protocol error detected"
      );
    };

    // client should see a protocol error
    let conn = async move {
      let res = h2.await;
      let err = res.unwrap_err();
      assert_eq!(
        err.to_string(),
        "connection error detected: unspecific protocol error detected"
      );
    };

    join(conn, req).await;
  };

  join(mock, h2).await;
}

#[tokio::test]
async fn recv_push_promise_dup_stream_id() {
  h2_support::trace_init!();

  let (io, mut srv) = mock::new();
  let mock = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://http2.akamai.com/")
          .eos(),
      )
      .await;
    srv
      .send_frame(
        frames::push_promise(1, 2)
          .request("GET", "https://http2.akamai.com/style.css"),
      )
      .await;
    srv
      .send_frame(
        frames::push_promise(1, 2)
          .request("GET", "https://http2.akamai.com/style.css"),
      )
      .await;
    srv.recv_frame(frames::go_away(0).protocol_error()).await;
  };

  let h2 = async move {
    let (mut client, h2) = client::handshake(io).await.unwrap();
    let request = Request::builder()
      .method(Method::GET)
      .uri("https://http2.akamai.com/")
      .body(())
      .unwrap();

    let req = async move {
      let res = client.send_request(request, true).unwrap().0.await;
      let err = res.unwrap_err();
      assert_eq!(
        err.to_string(),
        "connection error detected: unspecific protocol error detected"
      );
    };

    // client should see a protocol error
    let conn = async move {
      let res = h2.await;
      let err = res.unwrap_err();
      assert_eq!(
        err.to_string(),
        "connection error detected: unspecific protocol error detected"
      );
    };

    join(conn, req).await;
  };

  join(mock, h2).await;
}

#[tokio::test]
async fn push_waiter_wakes_on_response_end() {
  let (transport, mut server) = mock::new();
  let (ready, wait) = tokio::sync::oneshot::channel();
  let peer = async move {
    server.assert_client_handshake().await;
    server
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    wait.await.unwrap();
    server.send_frame(frames::headers(1).response(200)).await;
    server.send_frame(frames::data(1, "")).await;
    server.send_frame(frames::data(1, "body").eos()).await;
    server.recv_eof().await;
  };

  let request = async move {
    let (mut client, connection) = client::handshake(transport).await.unwrap();
    let driver = tokio::spawn(connection);
    let request = Request::builder()
      .uri("https://example.com/")
      .body(())
      .unwrap();
    let (mut response, _) = client.send_request(request, true).unwrap();
    let mut promises = response.push_promises();
    let waiter = tokio::spawn(async move {
      ready.send(()).unwrap();
      assert!(promises.next().await.is_none());
    });
    let mut body = response.await.unwrap().into_body();
    tokio::time::timeout(std::time::Duration::from_secs(2), waiter)
      .await
      .unwrap()
      .unwrap();
    assert_eq!(body.data().await.unwrap().unwrap(), "body");
    assert!(body.data().await.is_none());
    drop(body);
    drop(client);
    driver.await.unwrap().unwrap();
  };
  join(peer, request).await;
}

#[tokio::test]
async fn promised_stream_after_local_reset_is_cancelled() {
  let (transport, mut peer) = mock::new();
  let (opened, wait) = tokio::sync::oneshot::channel();
  let server = async move {
    peer.assert_client_handshake().await;
    peer
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    opened.send(()).unwrap();
    peer.recv_frame(frames::reset(1).cancel()).await;
    peer
      .send_frame(
        frames::push_promise(1, 2).request("GET", "https://example.com/style"),
      )
      .await;
    peer.recv_frame(frames::reset(2).cancel()).await;
    peer.ping_pong([1; 8]).await;
  };
  let client = async move {
    let (mut client, mut connection) = client::Builder::new()
      .max_local_error_reset_streams(Some(0))
      .handshake::<_, Bytes>(transport)
      .await
      .unwrap();
    let request = Request::get("https://example.com/").body(()).unwrap();
    let (_response, mut stream) = client.send_request(request, true).unwrap();
    connection.drive(wait).await.unwrap();
    stream.send_reset(Reason::CANCEL);
    connection.await.unwrap();
  };
  tokio::time::timeout(Duration::from_secs(3), join(server, client))
    .await
    .unwrap();
}
