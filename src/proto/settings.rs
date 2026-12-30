use crate::codec::UserError;
use crate::error::Reason;
use crate::proto::*;
use crate::tracing;
use std::task::{Context, Poll};

#[derive(Debug)]
pub(crate) struct Settings {
    /// Our local SETTINGS sync state with the remote.
    local: Local,
    /// Received SETTINGS frame pending processing. The ACK must be written to
    /// the socket first then the settings applied **before** receiving any
    /// further frames.
    remote: Option<frame::Settings>,
    /// Whether the connection has received the initial SETTINGS frame from the
    /// remote peer.
    has_received_remote_initial_settings: bool,
    remote_no_rfc7540_priorities: u32,
}

#[derive(Debug)]
enum Local {
    /// We want to send these SETTINGS to the remote when the socket is ready.
    ToSend(frame::Settings),
    /// We have sent these SETTINGS and are waiting for the remote to ACK
    /// before we apply them.
    WaitingAck(frame::Settings),
    /// Our local settings are in sync with the remote.
    Synced,
}

impl Settings {
    pub(crate) fn new(local: frame::Settings) -> Self {
        Settings {
            // We assume the initial local SETTINGS were flushed during
            // the handshake process.
            local: Local::WaitingAck(local),
            remote: None,
            has_received_remote_initial_settings: false,
            remote_no_rfc7540_priorities: 0,
        }
    }

    pub(crate) fn apply_local_settings<T, B, C, P>(
        &self,
        codec: &mut Codec<T, B>,
        streams: &mut Streams<C, P>,
    ) -> Result<(), Error>
    where
        T: AsyncWrite + Unpin,
        B: Buf,
        C: Buf,
        P: Peer,
    {
        if let Local::WaitingAck(local) = &self.local {
            if let Some(max) = local.max_frame_size() {
                codec.set_max_recv_frame_size(max as usize);
            }

            if let Some(max) = local.max_header_list_size() {
                codec.set_max_recv_header_list_size(max as usize);
            }

            if let Some(val) = local.header_table_size() {
                codec.set_recv_header_table_size(val as usize);
            }

            streams.apply_local_settings(local)?;
        }

        Ok(())
    }

    pub(crate) fn recv_settings<T, B, C, P>(
        &mut self,
        mut frame: frame::Settings,
        codec: &mut Codec<T, B>,
        streams: &mut Streams<C, P>,
    ) -> Result<(), Error>
    where
        T: AsyncWrite + Unpin,
        B: Buf,
        C: Buf,
        P: Peer,
    {
        if frame.is_ack() {
            match &self.local {
                Local::WaitingAck(_) => {
                    tracing::debug!("received settings ACK; applying {:?}", self.local);

                    self.apply_local_settings(codec, streams)?;
                    self.local = Local::Synced;
                    Ok(())
                }
                // Chrome ignores such an ACK.
                //
                // <https://chromium.googlesource.com/chromium/src/+/refs/tags/159.0.8154.104/net/spdy/spdy_session.cc>
                Local::ToSend(..) | Local::Synced if !P::r#dyn().is_server() => Ok(()),
                Local::ToSend(..) | Local::Synced => {
                    // We haven't sent any SETTINGS frames to be ACKed, so
                    // this is very bizarre! Remote is either buggy or malicious.
                    proto_err!(conn: "received unexpected settings ack");
                    Err(Error::library_go_away(Reason::PROTOCOL_ERROR))
                }
            }
        } else {
            // We always ACK before reading more frames, so `remote` should
            // always be none!
            assert!(self.remote.is_none());

            if !P::r#dyn().is_server() {
                frame.drop_ignored_values();
            } else if !frame.is_valid() {
                proto_err!(conn: "received invalid settings; {:?}", frame);
                return Err(Error::library_go_away(Reason::PROTOCOL_ERROR));
            }

            self.remote = Some(frame);
            Ok(())
        }
    }

    pub(crate) fn send_settings(&mut self, frame: frame::Settings) -> Result<(), UserError> {
        assert!(!frame.is_ack());
        match &self.local {
            Local::ToSend(..) | Local::WaitingAck(..) => Err(UserError::SendSettingsWhilePending),
            Local::Synced => {
                tracing::trace!("queue to send local settings: {:?}", frame);
                self.local = Local::ToSend(frame);
                Ok(())
            }
        }
    }

    /// Sets `true` to `self.has_received_remote_initial_settings`.
    /// Returns `true` if this method is called for the first time.
    /// (i.e. it is the initial SETTINGS frame from the remote peer)
    fn mark_remote_initial_settings_as_received(&mut self) -> bool {
        let has_received = self.has_received_remote_initial_settings;
        self.has_received_remote_initial_settings = true;
        !has_received
    }

    /// Checks what Chrome checks once it has acknowledged the settings.
    ///
    /// <https://chromium.googlesource.com/chromium/src/+/refs/tags/159.0.8154.104/net/spdy/spdy_session.cc>
    fn check_remote_settings(
        &mut self,
        settings: &frame::Settings,
        is_initial: bool,
        is_connect_protocol_enabled: bool,
    ) -> Result<(), Error> {
        let connect_protocol = settings.enable_connect_protocol();
        let no_priorities = settings.no_rfc7540_priorities();

        if is_initial {
            self.remote_no_rfc7540_priorities = no_priorities.unwrap_or(0);
        }

        let description = if connect_protocol.map_or(false, |value| {
            value > 1 || value == 0 && is_connect_protocol_enabled
        }) {
            "Invalid value for spdy::SETTINGS_ENABLE_CONNECT_PROTOCOL."
        } else if no_priorities.map_or(false, |value| value > 1) {
            "Invalid value for spdy::SETTINGS_DEPRECATE_HTTP2_PRIORITIES."
        } else if no_priorities.map_or(false, |value| value != self.remote_no_rfc7540_priorities) {
            "spdy::SETTINGS_DEPRECATE_HTTP2_PRIORITIES value changed after first SETTINGS frame."
        } else {
            return Ok(());
        };

        Err(Error::library_go_away_data(
            Reason::PROTOCOL_ERROR,
            description,
        ))
    }

    pub(crate) fn poll_send<T, B, C, P>(
        &mut self,
        cx: &mut Context,
        dst: &mut Codec<T, B>,
        streams: &mut Streams<C, P>,
    ) -> Poll<Result<(), Error>>
    where
        T: AsyncWrite + Unpin,
        B: Buf,
        C: Buf,
        P: Peer,
    {
        if let Some(settings) = self.remote.clone() {
            if !dst.poll_ready(cx)?.is_ready() {
                return Poll::Pending;
            }

            // Create an ACK settings frame
            let frame = frame::Settings::ack();

            // Buffer the settings frame
            dst.buffer(frame.into()).expect("invalid settings frame");

            tracing::trace!("ACK sent; applying settings");

            let is_initial = self.mark_remote_initial_settings_as_received();

            if !P::r#dyn().is_server() {
                let is_enabled = streams.is_extended_connect_protocol_enabled();

                self.check_remote_settings(&settings, is_initial, is_enabled)?;
            }

            streams.apply_remote_settings(&settings, is_initial)?;

            if let Some(val) = settings.header_table_size() {
                dst.set_send_header_table_size(val as usize);
            }

            if let Some(val) = settings.max_frame_size() {
                dst.set_max_send_frame_size(val as usize);
            }
        }

        self.remote = None;

        match &self.local {
            Local::ToSend(settings) => {
                if !dst.poll_ready(cx)?.is_ready() {
                    return Poll::Pending;
                }

                // Buffer the settings frame
                dst.buffer(settings.clone().into())
                    .expect("invalid settings frame");
                tracing::trace!("local settings sent; waiting for ack: {:?}", settings);

                self.local = Local::WaitingAck(settings.clone());
            }
            Local::WaitingAck(..) | Local::Synced => {}
        }

        Poll::Ready(Ok(()))
    }
}
