//! A feed server for [`WebSocketLink`](crate::WebSocketLink) that plays one
//! [`Script`] per connection.

use prost::Message as _;
use source_sequenced::{
    testing::{Script, SubscribeLog},
    v1::SubscribeRequest,
};
use tungstenite::Message;

use super::{Conn, Server};
use crate::WebSocketLinkConfig;

impl<T> Server<T> {
    /// A link config that reaches this server, trusting its certificate.
    #[must_use]
    pub fn link_config(&self) -> WebSocketLinkConfig {
        WebSocketLinkConfig {
            tls: self.tls.clone(),
            ..WebSocketLinkConfig::new(self.url.clone())
        }
    }
}

/// Serve `scripts` in turn, one per connection, plain or over TLS. A
/// [`Script::Refuse`] turns the upgrade down. Otherwise the server reads the
/// subscribe request, records its cursors, and sends the script's messages;
/// it then closes the connection when `then_fail` is set, or holds it silent
/// until the link goes away. Returns a config that reaches the server and the
/// log of accepted subscribes.
///
/// # Panics
///
/// When the server cannot be set up, or a link sends anything but a
/// subscribe request first.
#[must_use]
pub fn feed_server(tls: bool, scripts: Vec<Script>) -> (WebSocketLinkConfig, SubscribeLog) {
    let log = SubscribeLog::default();
    let refused: Vec<bool> = scripts
        .iter()
        .map(|script| matches!(script, Script::Refuse))
        .collect();
    let server_log = log.clone();
    let server = Server::start_refusing(
        tls,
        scripts.len(),
        move |index| refused[index],
        move |index, conn| {
            let request = match conn.read() {
                Message::Binary(bytes) => {
                    SubscribeRequest::decode(bytes).expect("subscribe request")
                }
                other => panic!("expected a binary subscribe request, got {other:?}"),
            };
            server_log.record(request.cursors);
            if let Script::Serve {
                messages,
                then_fail,
            } = &scripts[index]
            {
                serve(conn, messages, *then_fail);
            }
        },
    );
    (server.link_config(), log)
}

// A link that resubscribes drops this connection mid-script, so a failed send
// ends the script quietly.
fn serve(conn: &mut Conn, messages: &[source_sequenced::v1::FeedMessage], then_fail: bool) {
    for message in messages {
        if conn
            .ws
            .send(Message::binary(message.encode_to_vec()))
            .is_err()
        {
            return;
        }
    }
    if then_fail {
        conn.close_and_wait();
    } else {
        conn.hold();
    }
}
