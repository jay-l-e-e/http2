use futures::future::{ready, Either};
use futures::stream::FuturesUnordered;
use futures::StreamExt;
use h2_support::constants::{SETTINGS, SETTINGS_ACK};
use h2_support::prelude::*;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::Context;
use std::task::{Wake, Waker};
use std::{io, panic};

#[derive(Clone, Copy)]
enum UploadTermination {
  Reset,
  EndOfFile,
  ReadError,
  GoAway,
}

#[derive(Clone, Copy)]
enum WriteOutcome {
  Complete,
  Cancel,
  Disconnect,
}

#[derive(Default)]
struct Signal(AtomicBool);

impl Wake for Signal {
  fn wake(self: Arc<Self>) {
    self.0.store(true, Ordering::SeqCst);
  }
}

#[test]
fn builder_remains_unwind_safe() {
  fn check<T: std::panic::UnwindSafe + std::panic::RefUnwindSafe>() {}
  check::<client::Builder>();
}

#[tokio::test]
async fn alternating_handshake_polls_preserve_the_initial_settings() {
  for capacity in [24, 1, 8, 9, 23, 25, 27, 33] {
    let (client_io, server_io) = tokio::io::duplex(capacity);
    let mut builder = client::Builder::new();
    builder
      .initial_window_size(1024)
      .max_concurrent_streams(3)
      .max_header_list_size(4096);
    let (client, server) =
      tokio::time::timeout(std::time::Duration::from_secs(2), async {
        tokio::join!(
          builder.handshake::<_, Bytes>(client_io),
          server::handshake(server_io)
        )
      })
      .await
      .unwrap_or_else(|_| panic!("stalled at {} bytes", capacity));
    let (mut sender, mut connection) = client.unwrap();
    let mut server = server.unwrap();
    let (response, _) = sender
      .send_request(
        Request::get("https://example.com/").body(()).unwrap(),
        true,
      )
      .unwrap();
    drop(sender);
    let receive = async move {
      let (_, mut reply) = server.accept().await.unwrap().unwrap();
      reply.send_response(http::Response::new(()), true).unwrap();
      drop(reply);
      assert!(server.accept().await.is_none());
    };
    let send = async move {
      assert_eq!(connection.drive(response).await.unwrap().status(), 200);
    };
    tokio::time::timeout(
      std::time::Duration::from_secs(2),
      join(send, receive),
    )
    .await
    .unwrap();
  }
}

#[tokio::test]
async fn handshake_allows_a_peer_to_write_two_frames_before_reading_settings() {
  use tokio::io::{AsyncReadExt, AsyncWriteExt};
  for should_read_first in [false, true] {
    let (client_io, mut peer) = tokio::io::duplex(1);
    let remote = async move {
      if should_read_first {
        peer.read_exact(&mut [0; 24]).await.unwrap();
      }
      peer
        .write_all(&[
          0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 4, 8, 0, 0, 0, 0, 0, 0, 0, 0, 1,
        ])
        .await
        .unwrap();
      if !should_read_first {
        peer.read_exact(&mut [0; 24]).await.unwrap();
      }
      let mut settings = [0; 9];
      peer.read_exact(&mut settings).await.unwrap();
      assert_eq!(settings, [0, 0, 0, 4, 0, 0, 0, 0, 0]);
    };
    let client = async move {
      let (_sender, connection) = client::handshake(client_io).await.unwrap();
      let _ = connection.await;
    };
    tokio::time::timeout(
      std::time::Duration::from_secs(2),
      join(remote, client),
    )
    .await
    .unwrap();
  }
}

#[tokio::test]
async fn returning_capacity_wakes_a_buffered_upload() {
  use futures::FutureExt;

  let (transport, _peer) = mock::new();
  let (mut sender, mut connection) =
    client::handshake(transport).await.unwrap();
  let request = || Request::post("https://example.com/").body(()).unwrap();
  let (_first, mut first) = sender.send_request(request(), false).unwrap();
  let (_second, mut second) = sender.send_request(request(), false).unwrap();
  let signal = Arc::new(Signal::default());
  let waker = Waker::from(signal.clone());
  let mut context = Context::from_waker(&waker);
  assert!(connection.poll_unpin(&mut context).is_pending());
  first.reserve_capacity(1_usize.checked_shl(32).unwrap_or(65535));
  second
    .send_data(Bytes::from_static(b"queued"), true)
    .unwrap();
  assert!(connection.poll_unpin(&mut context).is_pending());
  signal.0.store(false, Ordering::SeqCst);
  first.reserve_capacity(0);
  assert!(signal.0.load(Ordering::SeqCst));
}

#[tokio::test]
async fn cancelling_unopened_requests_preserves_the_reset_budget() {
  for should_reset in [false, true] {
    let (io, mut peer) = mock::new();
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
      peer.recv_frame(frames::reset(1).cancel()).await;
      peer.send_frame(frames::data(1, "late")).await;
      peer.ping_pong([1; 8]).await;
      peer
        .send_frame(
          frames::push_promise(1, 2)
            .request("GET", "https://example.com/style"),
        )
        .await;
      peer.recv_frame(frames::reset(2).cancel()).await;
      peer.ping_pong([2; 8]).await;
    };
    let client = async move {
      let (mut sender, mut connection) = client::Builder::new()
        .max_concurrent_reset_streams(1)
        .handshake::<_, Bytes>(io)
        .await
        .unwrap();
      let request = || Request::get("https://example.com/").body(()).unwrap();
      let (response, stream) = sender.send_request(request(), true).unwrap();
      let body = connection.drive(response).await.unwrap();
      let (pending, mut unsent) = sender.send_request(request(), true).unwrap();
      if should_reset {
        unsent.send_reset(Reason::CANCEL);
      }
      drop(pending);
      drop(unsent);
      drop(stream);
      drop(body);
      connection.await.unwrap();
    };
    tokio::time::timeout(
      std::time::Duration::from_secs(3),
      join(server, client),
    )
    .await
    .unwrap();
  }
}

#[tokio::test]
async fn large_peer_frames_allow_chromium_header_fragments() {
  let (io, remote) = tokio::io::duplex(65536);
  let client = async move {
    let (mut sender, mut connection) = client::handshake(io).await.unwrap();
    let request = Request::get("https://example.com/")
      .header("x-large", "Z".repeat(120 * 1024))
      .body(())
      .unwrap();
    let (response, _) = sender.send_request(request, true).unwrap();
    drop(sender);
    assert_eq!(connection.drive(response).await.unwrap().status(), 200);
  };
  let server = async move {
    let mut connection = server::Builder::new()
      .max_frame_size(65536)
      .max_header_list_size(262144)
      .handshake::<_, Bytes>(remote)
      .await
      .unwrap();
    let (request, mut reply) = connection.accept().await.unwrap().unwrap();
    assert_eq!(request.headers()["x-large"].as_bytes().len(), 120 * 1024);
    reply.send_response(http::Response::new(()), true).unwrap();
    drop(reply);
    drop(request);
    assert!(connection.accept().await.is_none());
  };
  tokio::time::timeout(std::time::Duration::from_secs(5), join(server, client))
    .await
    .unwrap();
}

#[test]
fn initial_stream_windows_end_at_the_signed_limit() {
  let limit = i32::MAX as u32;
  client::Builder::new().initial_window_size(limit);
  server::Builder::new().initial_window_size(limit);
  assert!(panic::catch_unwind(|| {
    client::Builder::new().initial_window_size(limit + 1);
  })
  .is_err());
  assert!(panic::catch_unwind(|| {
    server::Builder::new().initial_window_size(limit + 1);
  })
  .is_err());
}

#[tokio::test]
async fn preface_preserves_a_remote_goaway_while_writes_are_pending() {
  use tokio::io::AsyncWriteExt;
  let (io, mut peer) = tokio::io::duplex(1);
  let server = async move {
    peer
      .write_all(&[
        0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 8, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0, 13,
      ])
      .await
      .unwrap();
    peer.shutdown().await.unwrap();
    tokio::task::yield_now().await;
  };
  let client = async move {
    let error = match client::handshake(io).await {
      Ok(_) => panic!("incomplete preface was accepted"),
      Err(error) => error,
    };
    assert!(error.is_remote());
    assert_eq!(error.reason(), Some(Reason::HTTP_1_1_REQUIRED));
  };
  tokio::time::timeout(std::time::Duration::from_secs(3), join(server, client))
    .await
    .unwrap();
}

#[tokio::test]
async fn a_buffered_preface_checks_complete_frames_before_deferring() {
  use tokio::io::{AsyncWriteExt, BufWriter};
  let settings = [0, 0, 0, 4, 0, 0, 0, 0, 0];
  let ignored = [0, 0, 0, 0xfa, 0, 0, 0, 0, 0];
  let failure = [0, 0, 8, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 13];
  for (has_extra, length) in [(false, 17), (false, 16), (true, 17), (true, 0)] {
    let mut frames = settings.to_vec();
    if has_extra {
      frames.extend(ignored);
    }
    frames.extend_from_slice(&failure[..length]);
    let (transport, mut peer) = tokio::io::duplex(frames.len());
    peer.write_all(&frames).await.unwrap();
    let result = tokio::time::timeout(
      Duration::from_secs(3),
      client::Builder::new()
        .max_concurrent_streams(8)
        .handshake::<_, Bytes>(BufWriter::new(transport)),
    )
    .await
    .unwrap();
    if length == failure.len() {
      let error = result
        .err()
        .expect("a complete GOAWAY must fail the handshake");
      assert!(error.is_remote());
      assert_eq!(error.reason(), Some(Reason::HTTP_1_1_REQUIRED));
    } else {
      drop(result.unwrap());
    }
  }
}

#[tokio::test]
async fn preface_reports_excess_read_ahead_instead_of_stalling() {
  use tokio::io::{AsyncReadExt, AsyncWriteExt};
  let (io, mut peer) = tokio::io::duplex(1);
  let (release, released) = tokio::sync::oneshot::channel::<()>();
  let server = async move {
    peer.read_exact(&mut [0; 24]).await.unwrap();
    peer.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).await.unwrap();
    for _ in 0..65 {
      peer
        .write_all(&[0, 0, 5, 2, 0, 0, 0, 0, 1, 0, 0, 0, 0, 15])
        .await
        .unwrap();
    }
    let _ = released.await;
  };
  let client = async move {
    let error = match client::handshake(io).await {
      Ok(_) => panic!("unexpected handshake success"),
      Err(error) => error,
    };
    drop(release);
    assert!(error.is_library());
    assert_eq!(error.reason(), Some(Reason::ENHANCE_YOUR_CALM));
  };
  tokio::time::timeout(std::time::Duration::from_secs(3), join(server, client))
    .await
    .unwrap();
}

#[tokio::test]
async fn preface_read_ahead_pauses_until_the_peer_reads() {
  use tokio::io::{AsyncReadExt, AsyncWriteExt};
  let (io, mut peer) = tokio::io::duplex(1);
  let server = async move {
    peer.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).await.unwrap();
    for _ in 0..64 {
      peer
        .write_all(&[0, 0, 5, 2, 0, 0, 0, 0, 1, 0, 0, 0, 0, 15])
        .await
        .unwrap();
    }
    peer.read_exact(&mut [0; 33]).await.unwrap();
  };
  let client = async move {
    let (_, connection) = client::handshake(io).await.unwrap();
    let _ = connection.await;
  };
  tokio::time::timeout(std::time::Duration::from_secs(3), join(server, client))
    .await
    .unwrap();
}

#[tokio::test]
async fn an_active_request_keeps_the_remote_goaway_reason() {
  for has_read_error in [false, true] {
    let (io, mut peer) = mock::new();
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
        .send_frame(frames::go_away(1).reason(Reason::HTTP_1_1_REQUIRED))
        .await;
      if has_read_error {
        peer.send_frame(frames::ping([7; 8])).await;
        peer.recv_frame(frames::ping([7; 8]).pong()).await;
        peer.close_without_notify();
      }
    };
    let client = async move {
      let (mut sender, connection) = client::handshake(io).await.unwrap();
      let (response, _) = sender
        .send_request(
          Request::get("https://example.com/").body(()).unwrap(),
          true,
        )
        .unwrap();
      let (response, closed) = join(response, connection).await;
      let error = response.unwrap_err();
      assert!(error.check_in_flight_at_go_away());
      for error in [error, closed.unwrap_err()] {
        assert!(error.is_remote());
        assert_eq!(error.reason(), Some(Reason::HTTP_1_1_REQUIRED));
      }
    };
    tokio::time::timeout(
      std::time::Duration::from_secs(3),
      join(server, client),
    )
    .await
    .unwrap();
  }
}

#[tokio::test]
async fn completed_response_survives_a_failed_upload() {
  for has_read_error in [false, true] {
    let (io, mut peer) = mock::new();
    let server = async move {
      peer.assert_client_handshake().await;
      peer
        .recv_frame(frames::headers(1).request("POST", "https://example.com/"))
        .await;
      peer.send_frame(frames::headers(1).response(200)).await;
      peer.send_frame(frames::data(1, vec![1; 16_384])).await;
      peer
        .send_frame(frames::data(1, vec![2; 16_384]).eos())
        .await;
      if has_read_error {
        peer.send_frame(frames::ping([7; 8])).await;
        peer.recv_frame(frames::ping([7; 8]).pong()).await;
        peer.close_without_notify();
      }
    };
    let client = async move {
      let (mut sender, connection) = client::handshake(io).await.unwrap();
      let (response, mut upload) = sender
        .send_request(
          Request::post("https://example.com/").body(()).unwrap(),
          false,
        )
        .unwrap();
      let _ = connection.await;
      let mut body = response.await.unwrap().into_body();
      for byte in [1, 2] {
        let data = body.data().await.unwrap().unwrap();
        assert_eq!(data, vec![byte; 16_384]);
        body.flow_control().release_capacity(data.len()).unwrap();
      }
      assert!(body.data().await.is_none());
      assert!(body.trailers().await.unwrap().is_none());
      assert!(poll_fn(|context| upload.poll_reset(context))
        .await
        .unwrap_err()
        .is_io());
    };
    tokio::time::timeout(
      std::time::Duration::from_secs(3),
      join(server, client),
    )
    .await
    .unwrap();
  }
}

#[tokio::test]
async fn refusing_a_push_does_not_count_as_a_protocol_error() {
  let (io, mut peer) = mock::new();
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
        frames::push_promise(1, 2).request("GET", "https://example.com/style"),
      )
      .await;
    peer
      .send_frame(frames::headers(2).response(200).eos())
      .await;
    peer.recv_frame(frames::reset(2).refused()).await;
    peer
      .send_frame(frames::headers(1).response(200).eos())
      .await;
  };
  let client = async move {
    let (mut sender, mut connection) = client::Builder::new()
      .enable_push(true)
      .max_concurrent_streams(0)
      .max_local_error_reset_streams(Some(0))
      .handshake::<_, Bytes>(io)
      .await
      .unwrap();
    let (response, _) = sender
      .send_request(
        Request::get("https://example.com/").body(()).unwrap(),
        true,
      )
      .unwrap();
    assert_eq!(connection.drive(response).await.unwrap().status(), 200);
  };
  tokio::time::timeout(std::time::Duration::from_secs(3), join(server, client))
    .await
    .unwrap();
}

#[tokio::test]
async fn a_lower_goaway_boundary_keeps_the_remote_error() {
  for (initial, final_reason, expected) in [
    (
      Reason::HTTP_1_1_REQUIRED,
      Reason::NO_ERROR,
      Reason::HTTP_1_1_REQUIRED,
    ),
    (
      Reason::NO_ERROR,
      Reason::HTTP_1_1_REQUIRED,
      Reason::HTTP_1_1_REQUIRED,
    ),
    (
      Reason::HTTP_1_1_REQUIRED,
      Reason::INTERNAL_ERROR,
      Reason::INTERNAL_ERROR,
    ),
    (Reason::NO_ERROR, Reason::NO_ERROR, Reason::NO_ERROR),
  ] {
    let (io, mut peer) = mock::new();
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
        .send_frame(frames::go_away(1).reason(initial).data("first"))
        .await;
      peer
        .send_frame(frames::go_away(0).reason(final_reason).data("second"))
        .await;
    };
    let client = async move {
      let (mut sender, connection) = client::handshake(io).await.unwrap();
      let (response, _) = sender
        .send_request(
          Request::get("https://example.com/").body(()).unwrap(),
          true,
        )
        .unwrap();
      let (response, _) = join(response, connection).await;
      for error in [response.unwrap_err(), sender.ready().await.unwrap_err()] {
        assert!(error.is_remote());
        assert!(!error.check_in_flight_at_go_away());
        assert_eq!(error.reason(), Some(expected));
        let detail = if final_reason == Reason::NO_ERROR {
          "first"
        } else {
          "second"
        };
        assert!(error.to_string().contains(detail), "{}", error);
      }
    };
    tokio::time::timeout(
      std::time::Duration::from_secs(3),
      join(server, client),
    )
    .await
    .unwrap();
  }
}

#[tokio::test]
async fn reading_a_goaway_at_the_poll_limit_keeps_the_following_error() {
  let settings = [0, 0, 0, 4, 0, 0, 0, 0, 0];
  let priority = [0, 0, 5, 2, 0, 0, 0, 0, 1, 0, 0, 0, 0, 0];
  let unknown = [0, 0, 0, 0xfa, 0, 0, 0, 0, 0];
  let graceful = [0, 0, 8, 7, 0, 0, 0, 0, 0, 127, 255, 255, 255, 0, 0, 0, 0];
  let failure = [0, 0, 8, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 13];
  for (priorities, ignored) in [
    (61, 0),
    (62, 0),
    (63, 0),
    (0, 63),
    (0, 64),
    (0, 128),
    (62, 64),
  ] {
    let mut frames = settings.to_vec();
    frames.extend(priority.repeat(priorities));
    frames.extend(graceful);
    frames.extend(unknown.repeat(ignored));
    frames.extend(failure);
    let io = tokio::io::join(frames.as_slice(), tokio::io::sink());
    let (sender, connection) = client::handshake(io).await.unwrap();
    let result =
      tokio::time::timeout(std::time::Duration::from_secs(3), connection)
        .await
        .unwrap();
    for error in [result.unwrap_err(), sender.ready().await.unwrap_err()] {
      assert!(error.is_remote());
      assert_eq!(
        error.reason(),
        Some(Reason::HTTP_1_1_REQUIRED),
        "priority={} ignored={}",
        priorities,
        ignored
      );
    }
  }
}

#[tokio::test]
async fn graceful_goaway_keeps_the_previous_remote_error() {
  for last in [0, 1] {
    let frames = [
      0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 8, 7, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0,
      0, 13, 0, 0, 8, 7, 0, 0, 0, 0, 0, 0, 0, 0, last, 0, 0, 0, 0,
    ];
    let io = tokio::io::join(frames.as_slice(), tokio::io::sink());
    let (sender, connection) = client::handshake(io).await.unwrap();
    for failure in [
      connection.await.unwrap_err(),
      sender.ready().await.unwrap_err(),
    ] {
      assert!(failure.is_remote());
      assert_eq!(failure.reason(), Some(Reason::HTTP_1_1_REQUIRED));
    }
  }
}

#[tokio::test]
async fn a_write_failure_preserves_the_remote_goaway_reason() {
  use std::task::Poll;
  use tokio::io::{AsyncWrite, AsyncWriteExt};

  struct Writer {
    should_fail_flush: bool,
    has_flushed: bool,
  }

  impl AsyncWrite for Writer {
    fn poll_write(
      self: Pin<&mut Self>,
      _: &mut Context<'_>,
      buf: &[u8],
    ) -> Poll<io::Result<usize>> {
      Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(
      mut self: Pin<&mut Self>,
      _: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
      if self.should_fail_flush && self.has_flushed {
        return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
      }
      self.has_flushed = true;
      Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
      self: Pin<&mut Self>,
      _: &mut Context<'_>,
    ) -> Poll<io::Result<()>> {
      Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()))
    }
  }

  for should_fail_flush in [true, false] {
    let (reader, mut peer) = tokio::io::duplex(64);
    peer
      .write_all(&[
        0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 8, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0, 13,
      ])
      .await
      .unwrap();
    let writer = Writer {
      should_fail_flush,
      has_flushed: false,
    };
    let io = tokio::io::join(reader, writer);
    let (sender, connection) = client::handshake(io).await.unwrap();
    let result =
      tokio::time::timeout(std::time::Duration::from_secs(2), connection)
        .await
        .unwrap();
    for failure in [result.unwrap_err(), sender.ready().await.unwrap_err()] {
      assert!(failure.is_remote());
      assert_eq!(failure.reason(), Some(Reason::HTTP_1_1_REQUIRED));
    }
  }
}

#[tokio::test]
async fn remote_goaway_reason_survives_a_read_failure() {
  use std::task::Poll;
  use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};
  struct ReadFailure(io::ErrorKind);
  impl AsyncRead for ReadFailure {
    fn poll_read(
      self: Pin<&mut Self>,
      _: &mut Context<'_>,
      _: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
      Poll::Ready(Err(self.0.into()))
    }
  }

  let frames = [
    0, 0, 0, 4, 0, 0, 0, 0, 0, 0, 0, 8, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
    13,
  ];
  for kind in [io::ErrorKind::UnexpectedEof, io::ErrorKind::ConnectionReset] {
    let io = tokio::io::join(
      AsyncReadExt::chain(frames.as_slice(), ReadFailure(kind)),
      tokio::io::sink(),
    );
    let (sender, connection) = client::handshake(io).await.unwrap();
    for failure in [
      connection.await.unwrap_err(),
      sender.ready().await.unwrap_err(),
    ] {
      assert!(failure.is_remote());
      assert_eq!(failure.reason(), Some(Reason::HTTP_1_1_REQUIRED));
    }
  }
}

#[tokio::test]
async fn both_handshakes_finish_before_the_connections_are_polled() {
  let (client_io, server_io) = tokio::io::duplex(24);
  let mut client = client::Builder::new();
  client
    .initial_window_size(1024)
    .max_concurrent_streams(3)
    .max_header_list_size(4096);
  let (client, server) = tokio::time::timeout(
    std::time::Duration::from_secs(3),
    join(
      client.handshake::<_, Bytes>(client_io),
      server::handshake(server_io),
    ),
  )
  .await
  .unwrap();
  let (_sender, _connection) = client.unwrap();
  let _server = server.unwrap();
}

async fn exchange_with_initial_window<
  T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
>(
  client_io: T,
  server_io: tokio::io::DuplexStream,
  capacity: usize,
) {
  let mut client = client::Builder::new();
  client.initial_connection_window_size(65_536);
  let (client, server) = tokio::time::timeout(
    std::time::Duration::from_secs(3),
    join(
      client.handshake::<_, Bytes>(client_io),
      server::handshake(server_io),
    ),
  )
  .await
  .unwrap_or_else(|_| panic!("stalled at {} bytes", capacity));
  let (mut sender, mut connection) = client.unwrap();
  let mut server = server.unwrap();
  let request = Request::get("https://example.com/").body(()).unwrap();
  let (response, _) = sender.send_request(request, true).unwrap();
  drop(sender);
  let receive = async move {
    let (_, mut sender) = server.accept().await.unwrap().unwrap();
    sender.send_response(http::Response::new(()), true).unwrap();
    drop(sender);
    assert!(server.accept().await.is_none());
  };
  let send = async move {
    assert_eq!(connection.drive(response).await.unwrap().status(), 200);
  };
  tokio::time::timeout(std::time::Duration::from_secs(3), join(send, receive))
    .await
    .unwrap();
}

#[tokio::test]
async fn a_buffered_flush_can_finish_after_both_handshakes() {
  for capacity in 1..=46 {
    let (client, server) = tokio::io::duplex(capacity);
    exchange_with_initial_window(
      tokio::io::BufWriter::new(client),
      server,
      capacity,
    )
    .await;
  }
}

#[tokio::test]
async fn small_buffers_fit_the_initial_window_update() {
  for capacity in 1..=46 {
    let (client, server) = tokio::io::duplex(capacity);
    exchange_with_initial_window(client, server, capacity).await;
  }
}

#[tokio::test]
async fn a_default_priority_never_blocks_the_next_request() {
  use h2::frame::StreamDependency;
  let (transport, _peer) = mock::new();
  let parent = StreamDependency::new(StreamId::from(3), 12, false);
  let (mut sender, _connection) = client::Builder::new()
    .headers_stream_dependency(parent)
    .handshake::<_, Bytes>(transport)
    .await
    .unwrap();
  let request = || Request::get("https://example.com/").body(()).unwrap();
  let first = sender.send_request(request(), true).unwrap();
  let mut invalid = request();
  invalid.extensions_mut().insert(parent);
  assert!(sender.send_request(invalid, true).is_err());
  let second = sender.send_request(request(), true).unwrap();
  let third = sender.send_request(request(), true).unwrap();
  assert_eq!(first.1.stream_id().as_u32(), 1);
  assert_eq!(second.1.stream_id().as_u32(), 3);
  assert_eq!(third.1.stream_id().as_u32(), 5);
}

#[tokio::test]
async fn explicit_and_implicit_default_ports_refer_to_the_same_authority() {
  for (uri, host, is_valid) in [
    ("https://example.com/", "EXAMPLE.COM:443", true),
    ("https://example.com:443/", "example.com", true),
    ("http://[::1]/", "[::1]:80", true),
    ("https://[::1]/", "[0:0:0:0:0:0:0:1]:443", true),
    ("https://[::1]/", "[0:0:0:0:0:0:0:1]:80", false),
    ("https://[::1]/", "[0:0:0:0:0:0:0:2]", false),
    ("https://[fe80::1%25eth0]/", "[fe80::1%25eth0]", false),
    ("https://[v1.local]/", "[v2.local]", false),
    ("https://[]/", "[]", false),
    ("https://host[]/", "host[]", false),
    ("https://[v1.local]/", "[v1.local]", true),
    ("https://[host]/", "[host]", false),
    ("https://example.com/", "example.com:80", false),
    ("https://example.com/", "example.com:+443", false),
    ("https://example.com:+443/", "example.com", false),
    ("https://example.com/", "example.com:", false),
    ("https://[::1]/", "[::1]:+443", false),
    ("http://example.com:8080/", "example.com", false),
    ("https://example.com/", "different.example:443", false),
  ] {
    let (transport, _peer) = mock::new();
    let (mut sender, _connection) = client::handshake(transport).await.unwrap();
    let request = Request::get(uri).header("host", host).body(()).unwrap();
    assert_eq!(sender.send_request(request, true).is_ok(), is_valid);
  }
}

#[tokio::test]
async fn unread_informational_responses_are_limited_per_stream() {
  for count in [16, 17] {
    let (io, mut peer) = mock::new();
    let server = async move {
      peer.assert_client_handshake().await;
      peer
        .recv_frame(
          frames::headers(1)
            .request("GET", "https://example.com/")
            .eos(),
        )
        .await;
      for _ in 0..count {
        peer
          .send_frame(
            frames::headers(1).response(http::StatusCode::EARLY_HINTS),
          )
          .await;
      }
      if count == 16 {
        peer
          .send_frame(frames::headers(1).response(http::StatusCode::OK).eos())
          .await;
      } else {
        peer
          .recv_frame(frames::reset(1).reason(Reason::ENHANCE_YOUR_CALM))
          .await;
      }
    };
    let client = async move {
      let (mut sender, connection) = client::handshake(io).await.unwrap();
      let request = Request::get("https://example.com/").body(()).unwrap();
      let (response, _) = sender.send_request(request, true).unwrap();
      connection.await.unwrap();
      if count == 16 {
        assert_eq!(response.await.unwrap().status(), http::StatusCode::OK);
      } else {
        assert_eq!(
          response.await.unwrap_err().reason(),
          Some(Reason::ENHANCE_YOUR_CALM)
        );
      }
    };
    tokio::time::timeout(
      std::time::Duration::from_secs(3),
      join(server, client),
    )
    .await
    .unwrap();
  }
}

#[tokio::test]
async fn handshake_with_limited_duplex_capacity() {
  let (client_io, server_io) = tokio::io::duplex(24);
  let mut builder = server::Builder::new();
  builder
    .max_concurrent_streams(2)
    .initial_window_size(1024)
    .max_header_list_size(4096);
  let client = async move {
    let (mut sender, mut connection) = client::Builder::new()
      .initial_window_size(1024)
      .max_concurrent_streams(3)
      .max_header_list_size(4096)
      .handshake::<_, Bytes>(client_io)
      .await
      .unwrap();
    let request = Request::get("https://example.com/").body(()).unwrap();
    let (response, _) = sender.send_request(request, true).unwrap();
    assert_eq!(connection.drive(response).await.unwrap().status(), 200);
  };
  let server = async move {
    let mut connection =
      builder.handshake::<_, Bytes>(server_io).await.unwrap();
    let (request, mut sender) = connection.accept().await.unwrap().unwrap();
    assert_eq!(request.method(), Method::GET);
    sender.send_response(http::Response::new(()), true).unwrap();
    drop(sender);
    drop(request);
    assert!(connection.accept().await.is_none());
  };
  tokio::time::timeout(std::time::Duration::from_secs(3), join(client, server))
    .await
    .unwrap();
}

#[tokio::test]
async fn cancelled_requests_behind_another_sender_never_open() {
  for is_explicit in [true, false] {
    let (transport, mut peer) = mock::new();
    let client = async move {
      let (mut sender, mut connection) = client::Builder::new()
        .initial_max_send_streams(1)
        .handshake::<_, Bytes>(transport)
        .await
        .unwrap();
      let mut other = sender.clone();
      let first = Request::get("https://example.com/first").body(()).unwrap();
      let (first, _) = sender.send_request(first, true).unwrap();
      let cancelled =
        Request::post("https://example.com/old").body(()).unwrap();
      let (response, mut body) = other.send_request(cancelled, false).unwrap();
      body.send_data(Bytes::from_static(b"old"), true).unwrap();
      if is_explicit {
        body.send_reset(Reason::CANCEL);
      }
      drop((body, response));
      let last = Request::get("https://example.com/last").body(()).unwrap();
      let (last, _) = other.clone().send_request(last, true).unwrap();
      drop((sender, other));
      assert_eq!(connection.drive(first).await.unwrap().status(), 200);
      assert_eq!(connection.drive(last).await.unwrap().status(), 200);
    };
    let server = async move {
      peer
        .assert_client_handshake_with_settings(
          frames::settings().max_concurrent_streams(1),
        )
        .await;
      for (stream, uri) in [
        (1, "https://example.com/first"),
        (5, "https://example.com/last"),
      ] {
        peer
          .recv_frame(frames::headers(stream).request("GET", uri).eos())
          .await;
        peer
          .send_frame(frames::headers(stream).response(200).eos())
          .await;
      }
    };
    tokio::time::timeout(
      std::time::Duration::from_secs(3),
      join(server, client),
    )
    .await
    .unwrap();
  }
}

#[tokio::test]
async fn opening_a_stream_wakes_the_sender_independently_of_the_upload() {
  use futures::FutureExt;

  let (transport, _peer) = mock::new();
  let (mut sender, mut connection) = client::Builder::new()
    .initial_max_send_streams(1)
    .handshake::<_, Bytes>(transport)
    .await
    .unwrap();
  let request = Request::post("https://example.com/").body(()).unwrap();
  let (_response, mut upload) = sender.send_request(request, false).unwrap();
  let signal = Arc::new(Signal::default());
  let waker = Waker::from(signal.clone());
  let mut context = Context::from_waker(&waker);
  assert!(sender.poll_ready(&mut context).is_pending());
  let noop = futures::task::noop_waker();
  assert!(upload
    .poll_reset(&mut Context::from_waker(&noop))
    .is_pending());
  assert!(connection
    .poll_unpin(&mut Context::from_waker(&noop))
    .is_pending());
  assert!(signal.0.load(Ordering::SeqCst));
  assert!(sender.poll_ready(&mut context).is_ready());
}

#[tokio::test]
async fn cancelled_waiting_requests_never_reach_the_peer() {
  for should_reset in [true, false] {
    for has_body in [true, false] {
      let (transport, mut peer) = mock::new();
      let client = async move {
        let (mut sender, mut connection) = client::Builder::new()
          .initial_max_send_streams(0)
          .handshake::<_, Bytes>(transport)
          .await
          .unwrap();
        let request =
          Request::post("https://example.com/old").body(()).unwrap();
        let (response, mut stream) =
          sender.send_request(request, !has_body).unwrap();
        if has_body {
          stream.send_data(Bytes::from_static(b"old"), true).unwrap();
        }
        if should_reset {
          stream.send_reset(Reason::CANCEL);
        }
        drop(response);
        drop(stream);
        let mut sender = sender.ready().await.unwrap();
        let request = Request::get("https://example.com/new").body(()).unwrap();
        let (response, _) = sender.send_request(request, true).unwrap();
        drop(sender);
        assert_eq!(connection.drive(response).await.unwrap().status(), 200);
      };
      let server = async move {
        peer
          .assert_client_handshake_with_settings(
            frames::settings().max_concurrent_streams(1),
          )
          .await;
        peer
          .recv_frame(
            frames::headers(3)
              .request("GET", "https://example.com/new")
              .eos(),
          )
          .await;
        peer
          .send_frame(frames::headers(3).response(200).eos())
          .await;
      };
      tokio::time::timeout(
        std::time::Duration::from_secs(3),
        join(server, client),
      )
      .await
      .unwrap();
    }
  }
}

#[tokio::test]
async fn goaway_preserves_the_remote_reason_before_the_first_headers() {
  for last in [0, 2_147_483_647] {
    for reason in [Reason::NO_ERROR, Reason::HTTP_1_1_REQUIRED] {
      let (transport, mut peer) = mock::new();
      let client = async move {
        let (mut sender, connection) = client::Builder::new()
          .initial_max_send_streams(0)
          .handshake::<_, Bytes>(transport)
          .await
          .unwrap();
        let request = Request::get("https://example.com/").body(()).unwrap();
        let (response, _) = sender.send_request(request, true).unwrap();
        let response = async move {
          let result = response.await.unwrap_err();
          assert!(result.is_remote());
          assert!(result.is_go_away());
          assert!(!result.check_in_flight_at_go_away());
          assert_eq!(result.reason(), Some(reason));
          drop(sender);
        };
        let (result, ()) = join(connection, response).await;
        if reason == Reason::NO_ERROR {
          result.unwrap();
        } else {
          assert_eq!(result.unwrap_err().reason(), Some(reason));
        }
      };
      let server = async move {
        peer
          .assert_client_handshake_with_settings(
            frames::settings().max_concurrent_streams(0),
          )
          .await;
        peer.send_frame(frames::go_away(last).reason(reason)).await;
        peer.recv_eof().await;
      };
      tokio::time::timeout(
        std::time::Duration::from_secs(3),
        join(server, client),
      )
      .await
      .unwrap();
    }
  }
}

#[tokio::test]
async fn connect_authority_is_checked_without_a_scheme() {
  let (transport, _peer) = mock::new();
  let (mut sender, _connection) = client::handshake(transport).await.unwrap();
  for (host, is_valid) in [("example.com", false), ("example.com:443", true)] {
    let request = Request::connect("https://example.com:443/")
      .header("host", host)
      .body(())
      .unwrap();
    assert_eq!(sender.send_request(request, true).is_ok(), is_valid);
  }
}

#[tokio::test]
async fn preface_requires_the_entire_settings_frame() {
  let (transport, mut peer) = mock::new_with_write_capacity(24);
  peer.send_frame(frames::settings()).await;
  let mut handshake = Box::pin(client::handshake(transport));
  for _ in 0..3 {
    assert!(futures::FutureExt::now_or_never(&mut handshake).is_none());
  }
  peer.read_preface().await.unwrap();
  peer.unbounded_bytes().await;
  let connection = handshake.await.unwrap();
  peer.recv_frame(frames::settings()).await;
  drop(connection);
}

#[tokio::test]
async fn preface_propagates_peer_errors_while_blocked() {
  let (transport, mut peer) = mock::new_with_write_capacity(24);
  peer.send_frame(frames::settings_ack()).await;
  let mut handshake = Box::pin(client::handshake(transport));
  assert!(matches!(
    futures::FutureExt::now_or_never(&mut handshake),
    Some(Err(_))
  ));
}

#[tokio::test]
async fn handshake() {
  h2_support::trace_init!();

  let mock = mock_io::Builder::new()
    .handshake()
    .write(SETTINGS_ACK)
    .build();

  let (_client, h2) = client::handshake(mock).await.unwrap();

  tracing::trace!("hands have been shook");

  // At this point, the connection should be closed
  h2.await.unwrap();
}

#[tokio::test]
async fn client_other_thread() {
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
    srv.send_frame(frames::headers(1).response(200).eos()).await;
  };

  let h2 = async move {
    let (mut client, h2) = client::handshake(io).await.unwrap();
    let request_task = tokio::spawn(async move {
      let request = Request::builder()
        .uri("https://http2.akamai.com/")
        .body(())
        .unwrap();
      let _res = client
        .send_request(request, true)
        .unwrap()
        .0
        .await
        .expect("request");
    });
    h2.await.expect("h2");
    request_task.await.unwrap();
  };
  join(srv, h2).await;
}

#[tokio::test]
async fn recv_invalid_server_stream_id() {
  h2_support::trace_init!();

  let mock = mock_io::Builder::new()
    .handshake()
    .write(SETTINGS_ACK)
    // Write GET /
    .write(&[
      0, 0, 0x10, 1, 5, 0, 0, 0, 1, 0x82, 0x87, 0x41, 0x8B, 0x9D, 0x29, 0xAC,
      0x4B, 0x8F, 0xA8, 0xE9, 0x19, 0x97, 0x21, 0xE9, 0x84,
    ])
    // Read response
    .read(&[0, 0, 1, 1, 5, 0, 0, 0, 2, 137])
    // Write GO_AWAY
    .write(&[0, 0, 8, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1])
    .build();

  let (mut client, h2) = client::handshake(mock).await.unwrap();

  // Send the request
  let request = Request::builder()
    .uri("https://http2.akamai.com/")
    .body(())
    .unwrap();

  tracing::info!("sending request");
  let (response, _) = client.send_request(request, true).unwrap();

  // The connection errors
  assert!(h2.await.is_err());

  // The stream errors
  assert!(response.await.is_err());
}

#[tokio::test]
async fn request_stream_id_overflows() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let h2 = async move {
    let (mut client, mut h2) = client::Builder::new()
      .initial_stream_id(u32::MAX >> 1)
      .handshake::<_, Bytes>(io)
      .await
      .unwrap();
    let request = Request::builder()
      .method(Method::GET)
      .uri("https://example.com/")
      .body(())
      .unwrap();

    // first request is allowed
    let (response, _) = client.send_request(request, true).unwrap();
    let _x = h2.drive(response).await.unwrap();

    let request = Request::builder()
      .method(Method::GET)
      .uri("https://example.com/")
      .body(())
      .unwrap();
    // second cannot use the next stream id, it's over
    let poll_err = poll_fn(|cx| client.poll_ready(cx)).await.unwrap_err();
    assert_eq!(poll_err.to_string(), "user error: stream ID overflowed");

    let err = client.send_request(request, true).unwrap_err();
    assert_eq!(err.to_string(), "user error: stream ID overflowed");

    h2.await.unwrap();
  };

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(
        frames::headers(u32::MAX >> 1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    srv
      .send_frame(frames::headers(u32::MAX >> 1).response(200).eos())
      .await;
    idle_ms(10).await;
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn client_builder_max_concurrent_streams() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let mut settings = frame::Settings::default();
  settings.set_max_concurrent_streams(Some(1));

  let srv = async move {
    let rcvd_settings = srv.assert_client_handshake().await;
    assert_frame_eq(settings, rcvd_settings);

    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
  };

  let mut builder = client::Builder::new();
  builder.max_concurrent_streams(1);

  let h2 = async move {
    let (mut client, mut h2) = builder.handshake::<_, Bytes>(io).await.unwrap();
    let request = Request::builder()
      .method(Method::GET)
      .uri("https://example.com/")
      .body(())
      .unwrap();
    let (response, _) = client.send_request(request, true).unwrap();
    h2.drive(response).await.unwrap();
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn request_over_max_concurrent_streams_errors() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv
      .assert_client_handshake_with_settings(
        frames::settings()
          // super tiny server
          .max_concurrent_streams(1),
      )
      .await;
    assert_default_settings!(settings);
    srv
      .recv_frame(
        frames::headers(1)
          .request("POST", "https://example.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
    srv
      .recv_frame(frames::headers(3).request("POST", "https://example.com/"))
      .await;
    srv.send_frame(frames::headers(3).response(200)).await;
    srv.recv_frame(frames::data(3, "hello").eos()).await;
    srv.send_frame(frames::data(3, "").eos()).await;
    srv
      .recv_frame(frames::headers(5).request("POST", "https://example.com/"))
      .await;
    srv.send_frame(frames::headers(5).response(200)).await;
    srv.recv_frame(frames::data(5, "hello").eos()).await;
    srv.send_frame(frames::data(5, "").eos()).await;
  };

  let h2 = async move {
    let (mut client, mut h2) = client::handshake(io).await.expect("handshake");
    // we send a simple req here just to drive the connection so we can
    // receive the server settings.
    let request = Request::builder()
      .method(Method::POST)
      .uri("https://example.com/")
      .body(())
      .unwrap();
    // first request is allowed
    let (response, _) = client.send_request(request, true).unwrap();
    h2.drive(response).await.unwrap();

    let request = Request::builder()
      .method(Method::POST)
      .uri("https://example.com/")
      .body(())
      .unwrap();

    // first request is allowed
    let (resp1, mut stream1) = client.send_request(request, false).unwrap();
    // as long as we let the connection internals tick
    client = h2.drive(client.ready()).await.unwrap();

    let request = Request::builder()
      .method(Method::POST)
      .uri("https://example.com/")
      .body(())
      .unwrap();

    // second request is put into pending_open
    let (resp2, mut stream2) = client.send_request(request, false).unwrap();

    let request = Request::builder()
      .method(Method::GET)
      .uri("https://example.com/")
      .body(())
      .unwrap();

    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);

    // third stream is over max concurrent
    assert!(!client.poll_ready(&mut cx).is_ready());

    let err = client.send_request(request, true).unwrap_err();
    assert_eq!(err.to_string(), "user error: rejected");

    stream1
      .send_data("hello".into(), true)
      .expect("req send_data");

    h2.drive(async move {
      resp1.await.expect("req");
      stream2
        .send_data("hello".into(), true)
        .expect("req2 send_data");
    })
    .await;
    join(async move { h2.await.unwrap() }, async move {
      resp2.await.unwrap()
    })
    .await;
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn recv_decrement_max_concurrent_streams_when_requests_queued() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(
        frames::headers(1)
          .request("POST", "https://example.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;

    srv.ping_pong([0; 8]).await;

    // limit this server later in life
    srv
      .send_frame(frames::settings().max_concurrent_streams(1))
      .await;
    srv.recv_frame(frames::settings_ack()).await;
    srv
      .recv_frame(
        frames::headers(3)
          .request("POST", "https://example.com/")
          .eos(),
      )
      .await;
    srv.ping_pong([1; 8]).await;
    srv.send_frame(frames::headers(3).response(200).eos()).await;

    srv
      .recv_frame(
        frames::headers(5)
          .request("POST", "https://example.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(5).response(200).eos()).await;
  };

  let h2 = async move {
    let (mut client, mut h2) = client::handshake(io).await.expect("handshake");
    // we send a simple req here just to drive the connection so we can
    // receive the server settings.
    let request = Request::builder()
      .method(Method::POST)
      .uri("https://example.com/")
      .body(())
      .unwrap();
    // first request is allowed
    let (response, _) = client.send_request(request, true).unwrap();
    h2.drive(response).await.unwrap();

    let request = Request::builder()
      .method(Method::POST)
      .uri("https://example.com/")
      .body(())
      .unwrap();

    // first request is allowed
    let (resp1, _) = client.send_request(request, true).unwrap();

    let request = Request::builder()
      .method(Method::POST)
      .uri("https://example.com/")
      .body(())
      .unwrap();

    // second request is put into pending_open
    let (resp2, _) = client.send_request(request, true).unwrap();

    h2.drive(async move {
      resp1.await.expect("req");
    })
    .await;
    join(async move { h2.await.unwrap() }, async move {
      resp2.await.unwrap()
    })
    .await;
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn send_request_poll_ready_when_connection_error() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv
      .assert_client_handshake_with_settings(
        frames::settings()
          // super tiny server
          .max_concurrent_streams(1),
      )
      .await;
    assert_default_settings!(settings);
    srv
      .recv_frame(
        frames::headers(1)
          .request("POST", "https://example.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
    srv
      .recv_frame(
        frames::headers(3)
          .request("POST", "https://example.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(8).response(200).eos()).await;
  };

  let h2 = async move {
    let (mut client, mut h2) = client::handshake(io).await.expect("handshake");
    // we send a simple req here just to drive the connection so we can
    // receive the server settings.
    let request = Request::builder()
      .method(Method::POST)
      .uri("https://example.com/")
      .body(())
      .unwrap();

    // first request is allowed
    let (response, _) = client.send_request(request, true).unwrap();
    h2.drive(response).await.unwrap();

    let request = Request::builder()
      .method(Method::POST)
      .uri("https://example.com/")
      .body(())
      .unwrap();

    // first request is allowed
    let (resp1, _) = client.send_request(request, true).unwrap();
    // as long as we let the connection internals tick
    client = h2.drive(client.ready()).await.unwrap();

    let request = Request::builder()
      .method(Method::POST)
      .uri("https://example.com/")
      .body(())
      .unwrap();

    // second request is put into pending_open
    let (resp2, _) = client.send_request(request, true).unwrap();

    // third stream is over max concurrent
    let until_ready = async move {
      poll_fn(move |cx| client.poll_ready(cx))
        .await
        .expect_err("client poll_ready");
    };

    // a FuturesUnordered is used on purpose!
    //
    // We don't want a join, since any of the other futures notifying
    // will make the until_ready future polled again, but we are
    // specifically testing that until_ready gets notified on its own.
    let mut unordered = futures::stream::FuturesUnordered::<
      Pin<Box<dyn Future<Output = ()>>>,
    >::new();
    unordered.push(Box::pin(until_ready));
    unordered.push(Box::pin(async move {
      h2.await.expect_err("client conn");
    }));
    unordered.push(Box::pin(async move {
      resp1.await.expect_err("req1");
    }));
    unordered.push(Box::pin(async move {
      resp2.await.expect_err("req2");
    }));

    while unordered.next().await.is_some() {}
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn send_reset_notifies_recv_stream() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(frames::headers(1).request("POST", "https://example.com/"))
      .await;
    srv.send_frame(frames::headers(1).response(200)).await;
    srv.recv_frame(frames::reset(1).refused()).await;
    srv.recv_eof().await;
  };

  let client = async move {
    let (mut client, mut conn) =
      client::handshake(io).await.expect("handshake");
    let request = Request::builder()
      .method(Method::POST)
      .uri("https://example.com/")
      .body(())
      .unwrap();

    // first request is allowed
    let (resp1, mut tx) = client.send_request(request, false).unwrap();
    let res = conn.drive(resp1).await.unwrap();

    let tx = async move {
      tx.send_reset(h2::Reason::REFUSED_STREAM);
    };
    let rx = async {
      let mut body = res.into_body();
      let err = body.next().await.unwrap().expect_err("RecvBody");
      assert_eq!(
                err.to_string(),
                "stream error sent by user: refused stream before processing any application logic"
            );
    };

    // a FuturesUnordered is used on purpose!
    //
    // We don't want a join, since any of the other futures notifying
    // will make the rx future polled again, but we are
    // specifically testing that rx gets notified on its own.
    let unordered =
      FuturesUnordered::<Pin<Box<dyn Future<Output = ()>>>>::new();
    unordered.push(Box::pin(rx));
    unordered.push(Box::pin(tx));

    conn.drive(unordered.for_each(ready)).await;
    drop(client); // now let client gracefully goaway
    conn.await.expect("client");
  };

  join(srv, client).await;
}

#[tokio::test]
async fn http_11_request_without_scheme_or_authority() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "/")
          .scheme("http")
          .field("host", "example.com")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
  };

  let h2 = async move {
    let (mut client, mut h2) = client::handshake(io).await.expect("handshake");

    // HTTP_11 request with just :path and Host is allowed
    let request = Request::builder()
      .method(Method::GET)
      .uri("/")
      .header("host", "example.com")
      .body(())
      .unwrap();

    let (response, _) = client.send_request(request, true).unwrap();
    h2.drive(response).await.unwrap();
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn http_2_request_without_scheme_or_authority() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
  };

  let h2 = async move {
    let (mut client, h2) = client::handshake(io).await.expect("handshake");

    // HTTP_2 with only a :path is illegal, so this request should
    // be rejected as a user error.
    let request = Request::builder()
      .version(Version::HTTP_2)
      .method(Method::GET)
      .uri("/")
      .body(())
      .unwrap();

    client
      .send_request(request, true)
      .expect_err("should be UserError");
    let _: () = h2.await.expect("h2");
    drop(client);
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn http_2_connect_request_omit_scheme_and_path_fields() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(
        frames::headers(1)
          .pseudo(frame::Pseudo {
            method: Method::CONNECT.into(),
            authority: util::byte_str("tunnel.example.com:8443").into(),
            ..Default::default()
          })
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
  };

  let h2 = async move {
    let (mut client, mut h2) = client::handshake(io).await.expect("handshake");

    // In HTTP_2 CONNECT request the ":scheme" and ":path" pseudo-header fields MUST be omitted.
    let request = Request::builder()
      .version(Version::HTTP_2)
      .method(Method::CONNECT)
      .uri("https://tunnel.example.com:8443/")
      .body(())
      .unwrap();

    let (response, _) = client.send_request(request, true).unwrap();
    h2.drive(response).await.unwrap();
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn request_with_h1_version() {
  let (transport, mut peer) = mock::new();
  let server = async move {
    peer.assert_client_handshake().await;
    let headers = poll_frame!(Headers, peer);
    let (pseudo, _) = headers.into_parts();
    assert_eq!(pseudo.scheme.as_deref().unwrap(), "http");
    assert_eq!(pseudo.path.as_deref().unwrap(), "/forwarded");
    peer
      .send_frame(frames::headers(1).response(200).eos())
      .await;
  };
  let client = async move {
    let (mut client, mut connection) =
      client::handshake(transport).await.unwrap();
    let request = Request::get("/forwarded")
      .header("host", "example.com")
      .version(Version::HTTP_11)
      .body(())
      .unwrap();
    let (response, _) = client.send_request(request, true).unwrap();
    assert_eq!(
      connection.drive(response).await.unwrap().status(),
      StatusCode::OK
    );
  };
  join(server, client).await;
}

#[tokio::test]
async fn request_with_connection_headers() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  // can't assert full handshake, since client never sends a request, and
  // thus never bothers to ack the settings...
  let srv = async move {
    srv.read_preface().await.unwrap();
    srv.recv_frame(frames::settings()).await;
    // The connection closes without GOAWAY when no streams remain.
    srv.recv_eof().await;
  };

  let headers = vec![
    ("connection", "foo"),
    ("keep-alive", "5"),
    ("proxy-connection", "bar"),
    ("transfer-encoding", "chunked"),
    ("upgrade", "HTTP/2"),
    ("te", "boom"),
  ];

  let client = async move {
    let (mut client, conn) = client::handshake(io).await.expect("handshake");

    for (name, val) in headers {
      let req = Request::builder()
        .uri("https://http2.akamai.com/")
        .header(name, val)
        .body(())
        .unwrap();
      let err = client.send_request(req, true).expect_err(name);
      assert_eq!(err.to_string(), "user error: malformed headers");
    }
    drop(client);
    conn.await.unwrap();
  };

  join(srv, client).await;
}

#[tokio::test]
async fn connection_close_notifies_response_future() {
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
    // don't send any response, just close
  };

  let client = async move {
    let (mut client, conn) = client::handshake(io).await.expect("handshake");

    let request = Request::builder()
      .uri("https://http2.akamai.com/")
      .body(())
      .unwrap();

    let req = async move {
      let res = client
        .send_request(request, true)
        .expect("send_request1")
        .0
        .await;
      let err = res.expect_err("response");
      assert_eq!(err.to_string(), "stream closed because of a broken pipe");
    };
    join(async move { conn.await.expect("conn") }, req).await;
  };

  join(srv, client).await;
}

#[tokio::test]
async fn connection_close_notifies_client_poll_ready() {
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
  };

  let client = async move {
    let (mut client, mut conn) =
      client::handshake(io).await.expect("handshake");

    let request = Request::builder()
      .uri("https://http2.akamai.com/")
      .body(())
      .unwrap();

    let req = async {
      let res = client
        .send_request(request, true)
        .expect("send_request1")
        .0
        .await;
      let err = res.expect_err("response");
      assert_eq!(err.to_string(), "stream closed because of a broken pipe");
    };

    conn.drive(req).await;

    let err = poll_fn(move |cx| client.poll_ready(cx))
      .await
      .expect_err("poll_ready");
    assert_eq!(
      err.to_string(),
      "connection closed because of a broken pipe"
    );
  };

  join(srv, client).await;
}

#[tokio::test]
async fn sending_request_on_closed_connection() {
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
    srv.send_frame(frames::headers(1).response(200).eos()).await;
    // a bad frame!
    srv.send_frame(frames::headers(0).response(200).eos()).await;
  };

  let h2 = async move {
    let (mut client, h2) = client::handshake(io).await.expect("handshake");

    let request = Request::builder()
      .uri("https://http2.akamai.com/")
      .body(())
      .unwrap();

    // first request works
    let req = Box::pin(async {
      client
        .send_request(request, true)
        .expect("send_request1")
        .0
        .await
        .expect("response1");
    });

    // after finish request1, there should be a conn error
    let h2 = Box::pin(async move {
      h2.await.expect_err("h2 error");
    });

    match select(h2, req).await {
      Either::Left((_, req)) => req.await,
      Either::Right((_, _h2)) => unreachable!("Shouldn't happen"), // TODO: Is this correct?
    };

    let poll_err = poll_fn(|cx| client.poll_ready(cx)).await.unwrap_err();
    let msg = "connection error detected: unspecific protocol error detected";
    assert_eq!(poll_err.to_string(), msg);

    let request = Request::builder()
      .uri("https://http2.akamai.com/")
      .body(())
      .unwrap();
    let send_err = client.send_request(request, true).unwrap_err();
    assert_eq!(send_err.to_string(), msg);
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn recv_too_big_headers() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_frame_eq(settings, frames::settings().max_header_list_size(40));
    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://http2.akamai.com/")
          .eos(),
      )
      .await;
    srv
      .recv_frame(
        frames::headers(3)
          .request("GET", "https://http2.akamai.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
    srv.send_frame(frames::headers(3).response(200)).await;
    // no reset for 1, since it's closed anyway
    // but reset for 3, since server hasn't closed stream
    srv.recv_frame(frames::reset(3).protocol_error()).await;
    idle_ms(10).await;
  };

  let client = async move {
    let (mut client, mut conn) = client::Builder::new()
      .max_header_list_size(40)
      .handshake::<_, Bytes>(io)
      .await
      .expect("handshake");

    let request = Request::builder()
      .uri("https://http2.akamai.com/")
      .body(())
      .unwrap();

    let req1 = client.send_request(request, true);
    // Spawn tasks to ensure that the error wakes up tasks that are blocked
    // waiting for a response.
    let req1 = async move {
      let err = req1.expect("send_request").0.await.expect_err("response1");
      assert_eq!(err.reason(), Some(Reason::PROTOCOL_ERROR));
    };

    let request = Request::builder()
      .uri("https://http2.akamai.com/")
      .body(())
      .unwrap();

    let req2 = client.send_request(request, true);
    let req2 = async move {
      let err = req2.expect("send_request").0.await.expect_err("response2");
      assert_eq!(err.reason(), Some(Reason::PROTOCOL_ERROR));
    };

    conn.drive(join(req1, req2)).await;
  };

  join(srv, client).await;
}

#[tokio::test]
async fn pending_send_request_gets_reset_by_peer_properly() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let payload =
    Bytes::from(vec![0; (frame::DEFAULT_INITIAL_WINDOW_SIZE * 2) as usize]);
  let max_frame_size = frame::DEFAULT_MAX_FRAME_SIZE as usize;

  let srv = async {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(
        frames::headers(1).request("GET", "https://http2.akamai.com/"),
      )
      .await;
    // Note that we can only send up to ~4 frames of data by default
    srv
      .recv_frame(frames::data(1, &payload[0..max_frame_size]))
      .await;
    srv
      .recv_frame(frames::data(
        1,
        &payload[max_frame_size..(max_frame_size * 2)],
      ))
      .await;
    srv
      .recv_frame(frames::data(
        1,
        &payload[(max_frame_size * 2)..(max_frame_size * 3)],
      ))
      .await;
    srv
      .recv_frame(frames::data(
        1,
        &payload[(max_frame_size * 3)..(max_frame_size * 4 - 1)],
      ))
      .await;

    idle_ms(100).await;

    srv.send_frame(frames::reset(1).refused()).await;
    // After the last request is reset, the peer should see EOF.
    srv.recv_eof().await;
    drop(srv);
  };

  let client = async {
    let (mut client, mut conn) = client::Builder::new()
      .handshake::<_, Bytes>(io)
      .await
      .expect("handshake");

    let request = Request::builder()
      .uri("https://http2.akamai.com/")
      .body(())
      .unwrap();

    let (response, mut stream) =
      client.send_request(request, false).expect("send_request");

    let response = async move {
      let err = response.await.expect_err("response");
      assert_eq!(err.reason(), Some(Reason::REFUSED_STREAM));
    };

    // Send the data
    stream.send_data(payload.clone(), true).unwrap();
    conn.drive(response).await;
    drop(client);
    drop(stream);
    conn.await.expect("client");
  };

  join(srv, client).await;
}

#[tokio::test]
async fn request_without_path() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);

    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "http://example.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
  };

  let client = async move {
    let (mut client, mut conn) =
      client::handshake(io).await.expect("handshake");
    // Note the lack of trailing slash.
    let request = Request::get("http://example.com").body(()).unwrap();

    let (response, _) = client.send_request(request, true).unwrap();

    conn.drive(response).await.unwrap();
  };

  join(srv, client).await;
}

#[tokio::test]
async fn request_options_with_star() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  // Note the lack of trailing slash.
  let uri = uri::Uri::from_parts({
    let mut parts = uri::Parts::default();
    parts.scheme = Some(uri::Scheme::HTTP);
    parts.authority = Some(uri::Authority::from_static("example.com"));
    parts.path_and_query = Some(uri::PathAndQuery::from_static("*"));
    parts
  })
  .unwrap();

  let uri_clone = uri.clone();
  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(frames::headers(1).request("OPTIONS", uri_clone).eos())
      .await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
  };

  let client = async move {
    let (mut client, mut conn) =
      client::handshake(io).await.expect("handshake");
    let request = Request::builder()
      .method(Method::OPTIONS)
      .uri(uri)
      .body(())
      .unwrap();

    let (response, _) = client.send_request(request, true).unwrap();

    conn.drive(response).await.unwrap();
  };

  join(srv, client).await;
}

#[tokio::test]
async fn notify_on_send_capacity() {
  // This test ensures that the client gets notified when there is additional
  // send capacity. In other words, when the server is ready to accept a new
  // stream, the client is notified.
  use tokio::sync::oneshot;

  h2_support::trace_init!();

  let (io, mut srv) = mock::new();
  let (done_tx, done_rx) = oneshot::channel();
  let (tx, rx) = oneshot::channel();

  let mut settings = frame::Settings::default();
  settings.set_max_concurrent_streams(Some(1));

  let srv = async move {
    let settings = srv.assert_client_handshake_with_settings(settings).await;
    // This is the ACK
    assert_default_settings!(settings);
    tx.send(()).unwrap();
    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://www.example.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
    srv
      .recv_frame(
        frames::headers(3)
          .request("GET", "https://www.example.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(3).response(200).eos()).await;
    srv
      .recv_frame(
        frames::headers(5)
          .request("GET", "https://www.example.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(5).response(200).eos()).await;
    // Don't close the connection until the client is done doing its
    // checks.
    done_rx.await.unwrap();
  };

  let client = async move {
    let (mut client, conn) = client::handshake(io).await.expect("handshake");
    tokio::spawn(async move {
      rx.await.unwrap();

      let mut responses = vec![];

      for _ in 0..3usize {
        // Wait for capacity. If the client is **not** notified,
        // this hangs.
        poll_fn(|cx| client.poll_ready(cx)).await.unwrap();

        let request = Request::builder()
          .uri("https://www.example.com/")
          .body(())
          .unwrap();

        let response = client.send_request(request, true).unwrap().0;

        responses.push(response);
      }

      for response in responses {
        let response = response.await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
      }

      poll_fn(|cx| client.poll_ready(cx)).await.unwrap();

      done_tx.send(()).unwrap();
    });

    conn.await.expect("h2");
  };

  join(srv, client).await;
}

#[tokio::test]
async fn completed_response_preserves_upload_reset() {
  let (transport, mut peer) = mock::new();
  let server = async move {
    peer.assert_client_handshake().await;
    peer
      .recv_frame(frames::headers(1).request("POST", "https://example.com/"))
      .await;
    peer
      .send_frame(frames::headers(1).response(200).eos())
      .await;
    peer
      .send_frame(frames::reset(1).reason(Reason::NO_ERROR))
      .await;
    peer.recv_eof().await;
  };
  let client = async move {
    let (mut sender, mut connection) =
      client::handshake(transport).await.unwrap();
    let request = Request::post("https://example.com/").body(()).unwrap();
    let (response, mut upload) = sender.send_request(request, false).unwrap();
    let response = connection.drive(response).await.unwrap();
    assert_eq!(response.status(), 200);
    assert!(response.body().is_end_stream());
    let reason = connection
      .drive(poll_fn(|context| upload.poll_reset(context)))
      .await
      .unwrap();
    assert_eq!(reason, Reason::NO_ERROR);
  };
  tokio::time::timeout(std::time::Duration::from_secs(3), join(server, client))
    .await
    .unwrap();
}

async fn check_final_write(
  outcome: WriteOutcome,
  has_response: bool,
  size: usize,
) {
  use futures::FutureExt;
  use tokio::io::AsyncWriteExt;

  let (reader, mut peer) = tokio::io::duplex(128);
  let (writer, mut receiver) = mock::new();
  peer.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).await.unwrap();
  let transport = tokio::io::join(reader, writer);
  let (mut sender, mut connection) =
    client::handshake(transport).await.unwrap();
  let request = Request::post("https://example.com/").body(()).unwrap();
  let (response, mut upload) = sender.send_request(request, false).unwrap();
  assert!((&mut connection).now_or_never().is_none());
  let headers = [0, 0, 1, 1, 5, 0, 0, 0, 1, 0x88];
  if has_response {
    peer.write_all(&headers).await.unwrap();
    assert!((&mut connection).now_or_never().is_none());
  }

  let mut partial = Box::pin(receiver.buffer_bytes(1));
  assert!(partial.as_mut().now_or_never().is_none());
  if size == 0 {
    upload.send_trailers(HeaderMap::new()).unwrap();
  } else {
    upload.send_data(Bytes::from(vec![7; size]), true).unwrap();
  }
  assert!((&mut connection).now_or_never().is_none());
  assert_eq!(sender.num_active_streams(), 1);
  if !has_response {
    peer.write_all(&headers).await.unwrap();
    assert!((&mut connection).now_or_never().is_none());
    assert_eq!(sender.num_active_streams(), 1);
  }
  assert!(poll_fn(|context| upload.poll_reset(context))
    .now_or_never()
    .is_none());
  match outcome {
    WriteOutcome::Complete => {
      partial.await;
      assert!((&mut connection).now_or_never().is_none());
    }
    WriteOutcome::Cancel => {
      peer
        .write_all(&[0, 0, 4, 3, 0, 0, 0, 0, 1, 0, 0, 0, 0])
        .await
        .unwrap();
      assert!((&mut connection).now_or_never().is_none());
      assert_eq!(
        poll_fn(|context| upload.poll_reset(context)).await.unwrap(),
        Reason::NO_ERROR
      );
      partial.await;
      assert!((&mut connection).now_or_never().is_none());
    }
    WriteOutcome::Disconnect => {
      drop(peer);
      let _ = (&mut connection).now_or_never();
      assert!(poll_fn(|context| upload.poll_reset(context))
        .await
        .unwrap_err()
        .is_io());
    }
  }
  assert_eq!(sender.num_active_streams(), 0);
  let response = response.await.unwrap();
  assert_eq!(response.status(), 200);
  assert!(response.body().is_end_stream());
}

#[tokio::test]
async fn a_partial_final_write_keeps_the_upload_until_completion() {
  for outcome in [
    WriteOutcome::Complete,
    WriteOutcome::Cancel,
    WriteOutcome::Disconnect,
  ] {
    for has_response in [true, false] {
      for size in [0, 4, 16_384] {
        tokio::time::timeout(
          Duration::from_secs(3),
          check_final_write(outcome, has_response, size),
        )
        .await
        .unwrap();
      }
    }
  }
}

#[tokio::test]
async fn abrupt_shutdown_interrupts_an_upload_after_the_response_ends() {
  use futures::FutureExt;
  use tokio::io::AsyncWriteExt;

  for (end_stream, refuse_alternative) in
    [(false, false), (true, false), (false, true), (true, true)]
  {
    let (transport, mut peer) = tokio::io::duplex(4096);
    peer
      .write_all(&[0, 0, 6, 4, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 0])
      .await
      .unwrap();
    let mut builder = client::Builder::new();
    if refuse_alternative {
      builder
        .alternative_service_handler(|_, _, _, _| Err(Reason::PROTOCOL_ERROR));
    }
    let (mut sender, mut connection) =
      builder.handshake::<_, Bytes>(transport).await.unwrap();
    let request = Request::post("https://example.com/").body(()).unwrap();
    let (response, mut upload) = sender.send_request(request, false).unwrap();
    assert!((&mut connection).now_or_never().is_none());
    upload
      .send_data(Bytes::from_static(b"pending"), end_stream)
      .unwrap();
    peer
      .write_all(&[0, 0, 1, 1, 5, 0, 0, 0, 1, 0x88])
      .await
      .unwrap();
    let response = connection.drive(response).await.unwrap();
    assert!(poll_fn(|cx| upload.poll_reset(cx)).now_or_never().is_none());
    let reason = if refuse_alternative {
      peer
        .write_all(&[0, 0, 4, 10, 0, 0, 0, 0, 1, 0, 0, b'h', b'3'])
        .await
        .unwrap();
      let error = (&mut connection).await.unwrap_err();
      assert_eq!(error.reason(), Some(Reason::PROTOCOL_ERROR));
      Reason::PROTOCOL_ERROR
    } else {
      connection.abrupt_shutdown_with_debug_data(
        Reason::CANCEL,
        Bytes::from_static(b"stop"),
      );
      Reason::CANCEL
    };
    assert_eq!(
      poll_fn(|cx| upload.poll_reset(cx))
        .now_or_never()
        .unwrap()
        .unwrap(),
      reason,
    );
    assert_eq!(response.status(), 200);
    assert!(response.body().is_end_stream());
    assert_eq!(sender.num_active_streams(), 0);
  }
}

#[tokio::test]
async fn a_failed_final_write_keeps_the_completed_response() {
  use futures::FutureExt;
  use tokio::io::AsyncWriteExt;

  let (reader, mut peer) = tokio::io::duplex(128);
  let (writer, receiver) = tokio::io::duplex(1024);
  peer.write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0]).await.unwrap();
  let (mut sender, mut connection) =
    client::handshake(tokio::io::join(reader, writer))
      .await
      .unwrap();
  let request = Request::post("https://example.com/").body(()).unwrap();
  let (response, mut upload) = sender.send_request(request, false).unwrap();
  assert!((&mut connection).now_or_never().is_none());
  peer
    .write_all(&[0, 0, 1, 1, 5, 0, 0, 0, 1, 0x88])
    .await
    .unwrap();
  let response = connection.drive(response).await.unwrap();
  drop(receiver);
  upload.send_data(Bytes::from_static(b"body"), true).unwrap();
  assert!(connection.now_or_never().unwrap().unwrap_err().is_io());
  let reset = poll_fn(|context| upload.poll_reset(context)).now_or_never();
  assert!(reset.unwrap().unwrap_err().is_io());
  assert_eq!(response.status(), 200);
  assert!(response.body().is_end_stream());
  assert_eq!(sender.num_active_streams(), 0);
}

async fn check_blocked_final_upload(termination: UploadTermination) {
  use tokio::sync::oneshot;

  let (transport, mut peer) = mock::new();
  let (received, wait_for_headers) = oneshot::channel();
  let (queued, wait_for_upload) = oneshot::channel();

  let server = async move {
    peer
      .assert_client_handshake_with_settings(
        frames::settings().initial_window_size(0),
      )
      .await;
    peer
      .recv_frame(frames::headers(1).request("POST", "https://example.com/"))
      .await;
    received.send(()).unwrap();
    wait_for_upload.await.unwrap();
    peer
      .send_frame(frames::headers(1).response(200).eos())
      .await;
    match termination {
      UploadTermination::Reset => {
        peer
          .send_frame(frames::reset(1).reason(Reason::NO_ERROR))
          .await;
        peer.recv_eof().await;
      }
      UploadTermination::GoAway => {
        peer
          .send_frame(frames::go_away(1).reason(Reason::HTTP_1_1_REQUIRED))
          .await;
      }
      UploadTermination::ReadError => {
        peer.send_frame(frames::ping([7; 8])).await;
        peer.recv_frame(frames::ping([7; 8]).pong()).await;
        peer.close_without_notify();
      }
      UploadTermination::EndOfFile => {}
    }
  };

  let client = async move {
    let (mut sender, mut connection) =
      client::handshake(transport).await.unwrap();
    let request = Request::post("https://example.com/").body(()).unwrap();
    let (response, mut upload) = sender.send_request(request, false).unwrap();
    connection.drive(wait_for_headers).await.unwrap();
    upload.send_data("pending".into(), true).unwrap();
    queued.send(()).unwrap();

    let (response, reset) = if matches!(termination, UploadTermination::Reset) {
      let response = connection.drive(response).await.unwrap();
      let reset = connection
        .drive(poll_fn(|context| upload.poll_reset(context)))
        .await;
      (response, reset)
    } else {
      let _ = connection.await;
      (
        response.await.unwrap(),
        poll_fn(|context| upload.poll_reset(context)).await,
      )
    };
    assert_eq!(response.status(), 200);
    assert!(response.body().is_end_stream());
    match termination {
      UploadTermination::Reset => assert_eq!(reset.unwrap(), Reason::NO_ERROR),
      UploadTermination::GoAway => {
        assert_eq!(reset.unwrap(), Reason::HTTP_1_1_REQUIRED)
      }
      UploadTermination::EndOfFile | UploadTermination::ReadError => {
        assert!(reset.unwrap_err().is_io())
      }
    }
  };
  tokio::time::timeout(std::time::Duration::from_secs(3), join(server, client))
    .await
    .unwrap();
}

#[tokio::test]
async fn completed_response_cancels_a_blocked_final_upload() {
  check_blocked_final_upload(UploadTermination::Reset).await;
}

#[tokio::test]
async fn a_blocked_final_upload_reports_end_of_file() {
  check_blocked_final_upload(UploadTermination::EndOfFile).await;
}

#[tokio::test]
async fn a_blocked_final_upload_reports_a_read_error() {
  check_blocked_final_upload(UploadTermination::ReadError).await;
}

#[tokio::test]
async fn a_blocked_final_upload_preserves_the_goaway_reason() {
  check_blocked_final_upload(UploadTermination::GoAway).await;
}

#[tokio::test]
async fn invalid_forwarded_requests_do_not_consume_stream_ids() {
  let (transport, _peer) = mock::new();
  let (mut sender, _connection) = client::handshake(transport).await.unwrap();
  for request in [
    Request::get("/"),
    Request::get("/").header("host", "invalid host"),
    Request::get("/").header("host", "user@example.com"),
    Request::get("https://example.com/").header("te", "gzip"),
  ] {
    assert!(sender
      .send_request(request.body(()).unwrap(), true)
      .is_err());
  }
  let request = Request::get("/")
    .header("host", "example.com")
    .header("te", "Trailers")
    .body(())
    .unwrap();
  let (_, stream) = sender.send_request(request, true).unwrap();
  assert_eq!(stream.stream_id().as_u32(), 1);
}

#[tokio::test]
async fn successful_connect_ignores_response_length() {
  let (transport, mut peer) = mock::new();
  let server = async move {
    peer.assert_client_handshake().await;
    let _request = poll_frame!(Headers, peer);
    peer
      .send_frame(frames::headers(1).response(200).field("content-length", 0))
      .await;
    peer.send_frame(frames::data(1, "tunnel").eos()).await;
    peer.recv_eof().await;
  };
  let client = async move {
    let (mut sender, mut connection) =
      client::handshake(transport).await.unwrap();
    let request = Request::builder()
      .method(Method::CONNECT)
      .uri("example.com:443")
      .body(())
      .unwrap();
    let (response, _stream) = sender.send_request(request, true).unwrap();
    let response = connection.drive(response).await.unwrap();
    assert!(!response.headers().contains_key("content-length"));
    let mut body = response.into_body();
    assert_eq!(
      connection.drive(body.data()).await.unwrap().unwrap(),
      "tunnel"
    );
  };
  join(server, client).await;
}

#[tokio::test]
async fn send_stream_poll_reset() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(frames::headers(1).request("POST", "https://example.com/"))
      .await;
    srv.send_frame(frames::reset(1).refused()).await;
  };

  let client = async move {
    let (mut client, mut conn) = client::Builder::new()
      .handshake::<_, Bytes>(io)
      .await
      .expect("handshake");
    let request = Request::builder()
      .method(Method::POST)
      .uri("https://example.com/")
      .body(())
      .unwrap();

    let (_response, mut tx) = client.send_request(request, false).unwrap();
    let reason = conn
      .drive(poll_fn(move |cx| tx.poll_reset(cx)))
      .await
      .unwrap();
    assert_eq!(reason, Reason::REFUSED_STREAM);
  };

  join(srv, client).await;
}

#[tokio::test]
async fn drop_pending_open() {
  // This test checks that a stream queued for pending open behaves correctly when its
  // client drops.
  use tokio::sync::oneshot;
  h2_support::trace_init!();

  let (io, mut srv) = mock::new();
  let (init_tx, init_rx) = oneshot::channel();
  let (trigger_go_away_tx, trigger_go_away_rx) = oneshot::channel();
  let (sent_go_away_tx, sent_go_away_rx) = oneshot::channel();
  let (drop_tx, drop_rx) = oneshot::channel();

  let mut settings = frame::Settings::default();
  settings.set_max_concurrent_streams(Some(2));

  let srv = async move {
    let settings = srv.assert_client_handshake_with_settings(settings).await;
    // This is the ACK
    assert_default_settings!(settings);
    init_tx.send(()).unwrap();
    srv
      .recv_frame(frames::headers(1).request("GET", "https://www.example.com/"))
      .await;
    srv
      .recv_frame(
        frames::headers(3)
          .request("GET", "https://www.example.com/")
          .eos(),
      )
      .await;
    trigger_go_away_rx.await.unwrap();
    srv.send_frame(frames::go_away(3)).await;
    sent_go_away_tx.send(()).unwrap();
    drop_rx.await.unwrap();
    srv.send_frame(frames::headers(3).response(200).eos()).await;
    srv.recv_frame(frames::data(1, vec![]).eos()).await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
  };

  fn request() -> Request<()> {
    Request::builder()
      .uri("https://www.example.com/")
      .body(())
      .unwrap()
  }

  let client = async move {
    let (mut client, conn) = client::Builder::new()
      .max_concurrent_reset_streams(0)
      .handshake::<_, Bytes>(io)
      .await
      .expect("handshake");
    let f = async move {
      init_rx.await.expect("init_rx");
      // Fill up the concurrent stream limit.
      poll_fn(|cx| client.poll_ready(cx)).await.unwrap();
      let mut response1 = client.send_request(request(), false).unwrap();
      poll_fn(|cx| client.poll_ready(cx)).await.unwrap();
      let response2 = client.send_request(request(), true).unwrap();
      poll_fn(|cx| client.poll_ready(cx)).await.unwrap();
      let response3 = client.send_request(request(), true).unwrap();

      // Trigger a GOAWAY frame to invalidate our third request.
      trigger_go_away_tx.send(()).unwrap();
      sent_go_away_rx.await.expect("sent_go_away_rx");
      // Now drop all the references to that stream.
      drop(response3);
      drop(client);
      drop_tx.send(()).unwrap();

      // Complete the second request, freeing up a stream.
      response2.0.await.expect("resp2");
      response1.1.send_data(Default::default(), true).unwrap();
      response1.0.await.expect("resp1")
    };

    join(
      async move {
        conn.await.expect("h2");
      },
      f,
    )
    .await;
  };

  join(srv, client).await;
}

#[tokio::test]
async fn malformed_response_headers_dont_unlink_stream() {
  // This test checks that receiving malformed headers frame on a stream with
  // no remaining references correctly resets the stream, without prematurely
  // unlinking it.
  use tokio::sync::oneshot;
  h2_support::trace_init!();

  let (io, mut srv) = mock::new();
  let (drop_tx, drop_rx) = oneshot::channel();
  let (queued_tx, queued_rx) = oneshot::channel();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);

    srv
      .recv_frame(frames::headers(1).request("GET", "http://example.com/"))
      .await;
    srv
      .recv_frame(frames::headers(3).request("GET", "http://example.com/"))
      .await;
    srv
      .recv_frame(frames::headers(5).request("GET", "http://example.com/"))
      .await;
    drop_tx.send(()).unwrap();
    queued_rx.await.unwrap();
    srv
      .send_bytes(&[
        // 2 byte frame
        0, 0, 2, // type: HEADERS
        1, // flags: END_STREAM | END_HEADERS
        5, // stream identifier: 3
        0, 0, 0, 3, // data - invalid (pseudo not at end of block)
        144,
        135, // Per the spec, this frame should cause a stream error of type
             // PROTOCOL_ERROR.
      ])
      .await;
  };

  fn request() -> Request<()> {
    Request::builder()
      .uri("http://example.com/")
      .body(())
      .unwrap()
  }

  let client = async move {
    let (mut client, conn) = client::Builder::new()
      .handshake::<_, Bytes>(io)
      .await
      .expect("handshake");

    let (_req1, mut send1) = client.send_request(request(), false).unwrap();
    // Use up most of the connection window.
    send1.send_data(vec![0; 65534].into(), true).unwrap();
    let (req2, mut send2) = client.send_request(request(), false).unwrap();
    let (req3, mut send3) = client.send_request(request(), false).unwrap();

    let f = async move {
      drop_rx.await.unwrap();
      // Use up the remainder of the connection window.
      send2.send_data(vec![0; 2].into(), true).unwrap();
      // Queue up for more connection window.
      send3.send_data(vec![0; 1].into(), true).unwrap();
      queued_tx.send(()).unwrap();
      drop((req2, req3));
    };

    join(async move { conn.await.expect("h2") }, f).await;
  };

  join(srv, client).await;
}

#[tokio::test]
async fn allow_empty_data_for_head() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(
        frames::headers(1)
          .request("HEAD", "https://example.com/")
          .eos(),
      )
      .await;
    srv
      .send_frame(
        frames::headers(1)
          .response(200)
          .field("content-length", 100),
      )
      .await;
    srv.send_frame(frames::data(1, "").eos()).await;
  };

  let h2 = async move {
    let (mut client, h2) = client::Builder::new()
      .handshake::<_, Bytes>(io)
      .await
      .unwrap();
    tokio::spawn(async {
      h2.await.expect("connection failed");
    });
    let request = Request::builder()
      .method(Method::HEAD)
      .uri("https://example.com/")
      .body(())
      .unwrap();
    let (response, _) = client.send_request(request, true).unwrap();
    let (_, mut body) = response.await.unwrap().into_parts();
    assert_eq!(body.data().await.unwrap().unwrap(), "");
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn reject_none_zero_content_length_header_with_end_stream() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    srv
      .send_frame(
        frames::headers(1)
          .response(200)
          .field("content-length", 100)
          .eos(),
      )
      .await;
  };

  let h2 = async move {
    let (mut client, h2) = client::Builder::new()
      .handshake::<_, Bytes>(io)
      .await
      .unwrap();
    tokio::spawn(async {
      h2.await.expect("connection failed");
    });
    let request = Request::builder()
      .method(Method::GET)
      .uri("https://example.com/")
      .body(())
      .unwrap();
    let (response, _) = client.send_request(request, true).unwrap();
    let _ = response.await.unwrap_err();
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn early_hints() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(103)).await;
    srv
      .send_frame(frames::headers(1).response(200).field("content-length", 2))
      .await;
    srv.send_frame(frames::data(1, "ok").eos()).await;
  };

  let h2 = async move {
    let (mut client, h2) = client::Builder::new()
      .handshake::<_, Bytes>(io)
      .await
      .unwrap();
    tokio::spawn(async {
      h2.await.expect("connection failed");
    });
    let request = Request::builder()
      .method(Method::GET)
      .uri("https://example.com/")
      .body(())
      .unwrap();
    let (response, _) = client.send_request(request, true).unwrap();
    let (ha, mut body) = response.await.unwrap().into_parts();
    eprintln!("{:?}", ha);
    assert_eq!(body.data().await.unwrap().unwrap(), "ok");
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn informational_while_local_streaming() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv
      .recv_frame(frames::headers(1).request("POST", "https://example.com/"))
      .await;
    srv.send_frame(frames::headers(1).response(103)).await;
    srv
      .send_frame(frames::headers(1).response(200).field("content-length", 2))
      .await;
    srv.recv_frame(frames::data(1, "hello").eos()).await;
    srv.send_frame(frames::data(1, "ok").eos()).await;
  };

  let h2 = async move {
    let (mut client, h2) = client::Builder::new()
      .handshake::<_, Bytes>(io)
      .await
      .unwrap();
    tokio::spawn(async {
      h2.await.expect("connection failed");
    });
    let request = Request::builder()
      .method(Method::POST)
      .uri("https://example.com/")
      .body(())
      .unwrap();
    // don't EOS stream yet..
    let (response, mut body_tx) = client.send_request(request, false).unwrap();
    // eventual response is 200, not 103
    let resp = response.await.expect("response");
    // assert_eq!(resp.status(), 200);
    // now we can end the stream
    body_tx.send_data("hello".into(), true).expect("send_data");
    let mut body = resp.into_body();
    assert_eq!(body.data().await.unwrap().unwrap(), "ok");
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn extended_connect_protocol_disabled_by_default() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);

    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
  };

  let h2 = async move {
    let (mut client, mut h2) = client::handshake(io).await.unwrap();

    // we send a simple req here just to drive the connection so we can
    // receive the server settings.
    let request = Request::get("https://example.com/").body(()).unwrap();
    // first request is allowed
    let (response, _) = client.send_request(request, true).unwrap();
    h2.drive(response).await.unwrap();

    assert!(!client.is_extended_connect_protocol_enabled());
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn extended_connect_protocol_enabled_during_handshake() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv
      .assert_client_handshake_with_settings(
        frames::settings().enable_connect_protocol(1),
      )
      .await;
    assert_default_settings!(settings);

    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
  };

  let h2 = async move {
    let (mut client, mut h2) = client::handshake(io).await.unwrap();

    // we send a simple req here just to drive the connection so we can
    // receive the server settings.
    let request = Request::get("https://example.com/").body(()).unwrap();
    let (response, _) = client.send_request(request, true).unwrap();
    h2.drive(response).await.unwrap();

    assert!(client.is_extended_connect_protocol_enabled());
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn invalid_connect_protocol_enabled_setting() {
  h2_support::trace_init!();

  let (io, mut srv) = mock::new();

  let srv = async move {
    // Send a settings frame
    srv
      .send_bytes(&[0, 0, 6, 4, 0, 0, 0, 0, 0, 0, 8, 0, 0, 0, 2])
      .await;
    srv.read_preface().await.unwrap();

    let settings =
      assert_settings!(srv.next().await.expect("unexpected EOF").unwrap());
    assert_default_settings!(settings);

    // Send the ACK
    let ack = frame::Settings::ack();

    // TODO: Don't unwrap?
    srv.send(ack.into()).await.unwrap();

    let frame = srv.next().await.unwrap().unwrap();
    let go_away = assert_go_away!(frame);
    assert_eq!(go_away.reason(), Reason::PROTOCOL_ERROR);
  };

  let h2 = async move {
    let (mut client, mut h2) = client::handshake(io).await.unwrap();

    // we send a simple req here just to drive the connection so we can
    // receive the server settings.
    let request = Request::get("https://example.com/").body(()).unwrap();
    let (response, _) = client.send_request(request, true).unwrap();

    let error = h2.drive(response).await.unwrap_err();
    assert_eq!(error.reason(), Some(Reason::PROTOCOL_ERROR));
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn extended_connect_request() {
  let (acknowledge, negotiated) = tokio::sync::oneshot::channel();
  h2_support::trace_init!();

  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv
      .assert_client_handshake_with_settings(
        frames::settings().enable_connect_protocol(1),
      )
      .await;
    assert_default_settings!(settings);
    acknowledge.send(()).unwrap();

    srv
      .recv_frame(
        frames::headers(1)
          .pseudo(frame::Pseudo {
            method: Method::CONNECT.into(),
            scheme: util::byte_str("http").into(),
            authority: util::byte_str("bread").into(),
            path: util::byte_str("/baguette").into(),
            protocol: Protocol::from_static("the-bread-protocol").into(),
            ..Default::default()
          })
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
  };

  let h2 = async move {
    let (mut client, mut h2) = client::handshake(io).await.unwrap();

    let premature = Request::connect("http://bread/baguette")
      .extension(Protocol::from("the-bread-protocol"))
      .body(())
      .unwrap();
    assert!(client.send_request(premature, true).is_err());
    h2.drive(negotiated).await.unwrap();
    let request = Request::connect("http://bread/baguette")
      .extension(Protocol::from("the-bread-protocol"))
      .body(())
      .unwrap();
    let (response, _) = client.send_request(request, true).unwrap();
    h2.drive(response).await.unwrap();
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn rogue_server_odd_headers() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv.send_frame(frames::headers(1)).await;
    srv.recv_frame(frames::go_away(0).protocol_error()).await;
  };

  let h2 = async move {
    let (_client, h2) = client::handshake(io).await.unwrap();

    let err = h2.await.unwrap_err();
    assert!(err.is_go_away());
    assert_eq!(err.reason(), Some(Reason::PROTOCOL_ERROR));
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn rogue_server_even_headers() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);
    srv.send_frame(frames::headers(2)).await;
    srv.recv_frame(frames::go_away(0).protocol_error()).await;
  };

  let h2 = async move {
    let (_client, h2) = client::handshake(io).await.unwrap();

    let err = h2.await.unwrap_err();
    assert!(err.is_go_away());
    assert_eq!(err.reason(), Some(Reason::PROTOCOL_ERROR));
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn rogue_server_reused_headers() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);

    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://camembert.fromage")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
    srv.send_frame(frames::headers(1)).await;
    srv.recv_frame(frames::reset(1).stream_closed()).await;
  };

  let h2 = async move {
    let (mut client, mut h2) = client::handshake(io).await.unwrap();

    h2.drive(async {
      let request = Request::builder()
        .method(Method::GET)
        .uri("https://camembert.fromage")
        .body(())
        .unwrap();
      let _res = client.send_request(request, true).unwrap().0.await.unwrap();
    })
    .await;

    h2.await.unwrap();
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn client_builder_header_table_size() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();
  let mut settings = frame::Settings::default();

  settings.set_header_table_size(Some(10000));

  let srv = async move {
    let recv_settings = srv.assert_client_handshake().await;
    assert_frame_eq(recv_settings, settings);

    srv
      .recv_frame(
        frames::headers(1)
          .request("GET", "https://example.com/")
          .eos(),
      )
      .await;
    srv.send_frame(frames::headers(1).response(200).eos()).await;
  };

  let mut builder = client::Builder::new();
  builder.header_table_size(10000);

  let h2 = async move {
    let (mut client, mut h2) = builder.handshake::<_, Bytes>(io).await.unwrap();
    let request = Request::get("https://example.com/").body(()).unwrap();
    let (response, _) = client.send_request(request, true).unwrap();
    h2.drive(response).await.unwrap();
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn configured_max_concurrent_send_streams_and_update_it_based_on_empty_settings_frame(
) {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    // Send empty SETTINGS frame (no MAX_CONCURRENT_STREAMS is provided)
    srv.send_frame(frames::settings()).await;
  };

  let h2 = async move {
    let (_client, h2) = client::Builder::new()
      // Configure the initial value to 2024
      .initial_max_send_streams(2024)
      .handshake::<_, bytes::Bytes>(io)
      .await
      .unwrap();
    let mut h2 = std::pin::pin!(h2);
    // It should be pre-configured value before it receives the initial
    // SETTINGS frame from the server
    assert_eq!(h2.max_concurrent_send_streams(), 2024);
    h2.as_mut().await.unwrap();
    // If the server's initial SETTINGS frame does not include
    // MAX_CONCURRENT_STREAMS, this should be updated to usize::MAX.
    assert_eq!(h2.max_concurrent_send_streams(), usize::MAX);
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn configured_max_concurrent_send_streams_and_update_it_based_on_non_empty_settings_frame(
) {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    // Send SETTINGS frame with MAX_CONCURRENT_STREAMS set to 42
    srv
      .send_frame(frames::settings().max_concurrent_streams(42))
      .await;
  };

  let h2 = async move {
    let (_client, h2) = client::Builder::new()
      // Configure the initial value to 2024
      .initial_max_send_streams(2024)
      .handshake::<_, bytes::Bytes>(io)
      .await
      .unwrap();
    let mut h2 = std::pin::pin!(h2);
    // It should be pre-configured value before it receives the initial
    // SETTINGS frame from the server
    assert_eq!(h2.max_concurrent_send_streams(), 2024);
    h2.as_mut().await.unwrap();
    // Now the client has received the initial SETTINGS frame from the
    // server, which should update the value accordingly
    assert_eq!(h2.max_concurrent_send_streams(), 42);
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn receive_settings_frame_twice_with_second_one_empty() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    // Send the initial SETTINGS frame with MAX_CONCURRENT_STREAMS set to 42
    srv
      .send_frame(frames::settings().max_concurrent_streams(42))
      .await;

    // Handle the client's connection preface
    srv.read_preface().await.unwrap();
    match srv.next().await {
      Some(frame) => match frame.unwrap() {
        h2::frame::Frame::Settings(_) => {
          let ack = frame::Settings::ack();
          srv.send(ack.into()).await.unwrap();
        }
        frame => {
          panic!("unexpected frame: {:?}", frame);
        }
      },
      None => {
        panic!("unexpected EOF");
      }
    }

    // Should receive the ack for the server's initial SETTINGS frame
    let frame = assert_settings!(srv.next().await.unwrap().unwrap());
    assert!(frame.is_ack());

    // Send another SETTINGS frame with no MAX_CONCURRENT_STREAMS
    // This should not update the max_concurrent_send_streams value that
    // the client manages.
    srv.send_frame(frames::settings()).await;
  };

  let h2 = async move {
    let (_client, h2) = client::handshake(io).await.unwrap();
    let mut h2 = std::pin::pin!(h2);
    assert_eq!(h2.max_concurrent_send_streams(), usize::MAX);
    h2.as_mut().await.unwrap();
    // Even though the second SETTINGS frame contained no value for
    // MAX_CONCURRENT_STREAMS, update to usize::MAX should not happen
    assert_eq!(h2.max_concurrent_send_streams(), 42);
  };

  join(srv, h2).await;
}

#[tokio::test]
async fn receive_settings_frame_twice_with_second_one_non_empty() {
  h2_support::trace_init!();
  let (io, mut srv) = mock::new();

  let srv = async move {
    // Send the initial SETTINGS frame with MAX_CONCURRENT_STREAMS set to 42
    srv
      .send_frame(frames::settings().max_concurrent_streams(42))
      .await;

    // Handle the client's connection preface
    srv.read_preface().await.unwrap();
    match srv.next().await {
      Some(frame) => match frame.unwrap() {
        h2::frame::Frame::Settings(_) => {
          let ack = frame::Settings::ack();
          srv.send(ack.into()).await.unwrap();
        }
        frame => {
          panic!("unexpected frame: {:?}", frame);
        }
      },
      None => {
        panic!("unexpected EOF");
      }
    }

    // Should receive the ack for the server's initial SETTINGS frame
    let frame = assert_settings!(srv.next().await.unwrap().unwrap());
    assert!(frame.is_ack());

    // Send another SETTINGS frame with no MAX_CONCURRENT_STREAMS
    // This should not update the max_concurrent_send_streams value that
    // the client manages.
    srv
      .send_frame(frames::settings().max_concurrent_streams(2024))
      .await;
  };

  let h2 = async move {
    let (_client, h2) = client::handshake(io).await.unwrap();
    let mut h2 = std::pin::pin!(h2);
    assert_eq!(h2.max_concurrent_send_streams(), usize::MAX);
    h2.as_mut().await.unwrap();
    // The most-recently advertised value should be used
    assert_eq!(h2.max_concurrent_send_streams(), 2024);
  };

  join(srv, h2).await;
}

// If the server has not sent a go_away message before dropping the connection
// make sure the UnexpectedEof error is propogated.
#[tokio::test]
async fn server_drop_connection_unexpectedly_return_unexpected_eof_err() {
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
    srv.close_without_notify();
  };

  let h2 = async move {
    let (mut client, h2) = client::handshake(io).await.unwrap();
    let request = Request::get("https://http2.akamai.com/").body(()).unwrap();
    let (response, _) = client.send_request(request, true).unwrap();
    let (response, closed) = join(response, h2).await;
    assert!(response.is_err());
    let err = closed.expect_err("should receive UnexpectedEof");
    assert_eq!(
      err.get_io().expect("should be UnexpectedEof").kind(),
      io::ErrorKind::UnexpectedEof,
    );
  };
  join(srv, h2).await;
}

#[tokio::test]
async fn server_drop_connection_after_go_away() {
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
    srv.send_frame(frames::go_away(1)).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    srv.close_without_notify();
  };

  let h2 = async move {
    let (mut client, h2) = client::handshake(io).await.unwrap();
    let request = Request::get("https://http2.akamai.com/").body(()).unwrap();
    let (response, _) = client.send_request(request, true).unwrap();
    let (response, closed) = join(response, h2).await;
    let error = response.unwrap_err();
    assert!(error.check_in_flight_at_go_away());
    closed.unwrap();
  };
  join(srv, h2).await;
}

#[tokio::test]
async fn reset_before_opening_sends_headers_then_reset_without_data() {
  // Repro: body future errors immediately and hyper/h2 converts that into a
  // RST_STREAM before the queued HEADERS are ever written, so the peer sees
  // a reset for an idle stream and treats it as a PROTOCOL_ERROR.
  h2_support::trace_init!();

  let (io, srv) = mock::new();

  // Server task: perform handshake then observe the first frame.
  let srv = async move {
    let mut srv = srv;
    let settings = srv.assert_client_handshake().await;
    assert_default_settings!(settings);

    let frame = tokio::time::timeout(Duration::from_secs(1), srv.next())
      .await
      .expect("timed out waiting for first frame")
      .expect("unexpected EOF")
      .expect("frame error");

    match frame {
      frame::Frame::Headers(h) if h.stream_id() == StreamId::from(1) => {
        assert!(!h.is_end_stream());
      }
      frame::Frame::Reset(rst) if rst.stream_id() == StreamId::from(1) => {
        panic!(
                    "BUG: client sent RST_STREAM before any HEADERS on stream 1; reason={:?}",
                    rst.reason()
                );
      }
      other => panic!("unexpected first frame: {:?}", other),
    }
    srv.recv_frame(frames::reset(1).internal_error()).await;
  };

  // Client task: queue HEADERS, immediately reset, then drive the connection.
  let client = async move {
    let (client, conn) = client::handshake(io).await.unwrap();

    let req = Request::builder()
      .method("POST")
      .uri("https://example.com/")
      .body(())
      .unwrap();
    let mut client = client.ready().await.expect("poll_ready");
    let (_resp_fut, mut send_stream) = client.send_request(req, false).unwrap();

    send_stream
      .send_data(Bytes::from_static(b"canceled"), false)
      .unwrap();

    // Simulate body error (reqwest wraps into io::Error::Other) by resetting
    // immediately after the stream is created.
    send_stream.send_reset(Reason::INTERNAL_ERROR);

    // Now start driving the connection so the queued frames get written.
    let conn_task = tokio::spawn(async move {
      conn.await.unwrap();
    });

    // Give the connection a moment to flush frames.
    tokio::time::sleep(Duration::from_millis(10)).await;

    drop(send_stream);
    conn_task.await.unwrap();
  };

  join(srv, client).await;
}

trait MockH2 {
  fn handshake(&mut self) -> &mut Self;
}

impl MockH2 for mock_io::Builder {
  fn handshake(&mut self) -> &mut Self {
    self
      .write(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
      // Settings frame
      .write(SETTINGS)
      .read(SETTINGS)
      .read(SETTINGS_ACK)
  }
}

/// RFC 9113 S5.1: "Receiving any frame other than HEADERS or PRIORITY on a
/// stream in [idle] state MUST be treated as a connection error of type
/// PROTOCOL_ERROR."
#[tokio::test]
async fn frame_on_pending_open_stream_is_conn_error() {
  h2_support::trace_init!();

  for scenario in 0..5u8 {
    let (io, mut srv) = mock::new();

    let srv = async move {
      let settings = srv
        .assert_client_handshake_with_settings(
          frames::settings().max_concurrent_streams(1),
        )
        .await;
      assert_default_settings!(settings);

      // 3. Receive stream 1 HEADERS.
      srv
        .recv_frame(
          frames::headers(1)
            .request("POST", "https://example.com/")
            .eos(),
        )
        .await;

      idle_ms(50).await;

      // 4. Send a frame targeting stream 3, whose HEADERS haven't
      //    been transmitted since it's pending. This is illegal.
      match scenario {
        0 => {
          srv
            .send_frame(frames::reset(3).reason(h2::Reason::NO_ERROR))
            .await
        }
        1 => {
          srv
            .send_frame(frames::reset(3).reason(h2::Reason::CANCEL))
            .await
        }
        2 => srv.send_frame(frames::window_update(3, 1024)).await,
        3 => srv.send_frame(frames::headers(3).response(200).eos()).await,
        4 => srv.send_frame(frames::data(3, &b"hello"[..])).await,
        _ => unreachable!(),
      }

      // 5. Client responds with GOAWAY(PROTOCOL_ERROR).
      srv.recv_frame(frames::go_away(0).protocol_error()).await;
    };

    let client = async move {
      let (mut client, mut conn) = client::Builder::new()
        .initial_max_send_streams(1)
        .handshake::<_, Bytes>(io)
        .await
        .unwrap();

      // 1. Stream 1 fills the concurrent slot
      let request = Request::builder()
        .method(Method::POST)
        .uri("https://example.com/")
        .body(())
        .unwrap();
      let (_resp1, _) = client.send_request(request, true).unwrap();
      client = conn.drive(client.ready()).await.unwrap();

      // 2. Stream 3 is queued
      let request = Request::builder()
        .method(Method::POST)
        .uri("https://example.com/")
        .body(())
        .unwrap();
      let (_resp3, _) = client.send_request(request, true).unwrap();

      // 6. Connection error propagates to poll_ready.
      conn
        .drive(client.ready())
        .await
        .expect_err("connection error");
    };

    join(srv, client).await;
  }
}

#[tokio::test]
async fn malformed_responses_reset_even_after_request_end() {
  for response in [
    frames::headers(1).response(103).eos(),
    frames::headers(1).response(101),
    frames::headers(1)
      .response(103)
      .field("content-length", "1"),
    frames::headers(1)
      .response(204)
      .field("content-length", "1")
      .eos(),
    frames::headers(1)
      .response(200)
      .field("content-length", "1")
      .eos(),
  ] {
    let (io, mut server) = mock::new();
    let peer = async move {
      server.assert_client_handshake().await;
      server
        .recv_frame(
          frames::headers(1)
            .request("GET", "https://example.com/")
            .eos(),
        )
        .await;
      server.send_frame(response).await;
      server.recv_frame(frames::reset(1).protocol_error()).await;
    };
    let request = async move {
      let (mut client, mut connection) = client::handshake(io).await.unwrap();
      let request = Request::get("https://example.com/").body(()).unwrap();
      let (response, _) = client.send_request(request, true).unwrap();
      let error = connection.drive(response).await.unwrap_err();
      assert_eq!(error.reason(), Some(Reason::PROTOCOL_ERROR));
    };
    join(peer, request).await;
  }
}

#[tokio::test]
async fn reject_invalid_content_length_without_consuming_capacity() {
  let (transport, _peer) = mock::new();
  let (mut client, _connection) = client::handshake(transport).await.unwrap();
  for declarations in [vec!["-1"], vec!["5", "6"], vec!["18446744073709551616"]]
  {
    let mut builder = Request::post("https://example.com/");
    for value in declarations {
      builder = builder.header("content-length", value);
    }
    assert!(client
      .send_request(builder.body(()).unwrap(), false)
      .is_err());
  }
  let request = Request::post("https://example.com/")
    .header("content-length", "3")
    .body(())
    .unwrap();
  let (_response, mut body) = client.send_request(request, false).unwrap();
  assert!(body.send_data("four".into(), false).is_err());
  assert!(body.send_data("no".into(), true).is_err());
  assert!(body.send_trailers(HeaderMap::new()).is_err());
  body.send_data("yes".into(), true).unwrap();
}

#[tokio::test]
async fn reject_unrecognized_or_malformed_frames_before_settings() {
  use tokio::io::AsyncWriteExt;
  for kind in [0xff, 2] {
    let (transport, mut peer) = mock::new();
    let server = async move {
      peer.read_preface().await.unwrap();
      peer.recv_frame(frames::settings()).await;
      peer
        .write_all(&[0, 0, 0, kind, 0, 0, 0, 0, 1])
        .await
        .unwrap();
      peer.send_frame(frames::settings()).await;
      peer.recv_frame(frames::go_away(0).protocol_error()).await;
    };
    let client = async move {
      let (_client, connection) = client::handshake(transport).await.unwrap();
      assert_eq!(
        connection.await.unwrap_err().reason(),
        Some(Reason::PROTOCOL_ERROR)
      );
    };
    join(server, client).await;
  }
}
