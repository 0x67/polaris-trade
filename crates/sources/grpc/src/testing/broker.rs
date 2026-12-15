//! A scripted broker that dials a [`GrpcAcceptLink`](crate::GrpcAcceptLink).

use std::{
    thread,
    time::{Duration, Instant},
};

use source_sequenced::{
    testing::{Script, SubscribeLog},
    v1::{FeedMessage, SubscribeRequest, feed_client::FeedClient},
};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{
    Code, Request, Streaming,
    metadata::AsciiMetadataValue,
    transport::{Certificate, Channel, ClientTlsConfig, Endpoint},
};

/// How a scripted broker reaches a listening link.
#[derive(Clone, Debug, Default)]
pub struct Dial {
    /// URL of the link, such as `http://127.0.0.1:50051`.
    pub endpoint: String,
    /// `authorization` metadata sent with every call.
    pub token: Option<String>,
    /// PEM root an `https://` endpoint must chain to.
    pub tls_root: Option<Vec<u8>>,
}

const RETRY_FOR: Duration = Duration::from_secs(5);

/// Play `scripts` into the link at `dial` on a thread of its own, one call
/// per script, and return the log of the cursors each call received first.
///
/// Each call sends the script's messages, then ends the call when `then_fail`
/// is set, and otherwise holds it until the link ends it. A call the link
/// answers with `UNAVAILABLE` is tried again every millisecond for up to 5 s.
/// The thread stops after the last script, or when the link goes away.
///
/// # Panics
///
/// When a script is [`Script::Refuse`]: a listening link has nothing to
/// refuse, since the broker opens every call.
pub fn dial_in(dial: Dial, scripts: Vec<Script>) -> SubscribeLog {
    assert!(
        scripts
            .iter()
            .all(|script| matches!(script, Script::Serve { .. })),
        "a broker that dials in cannot meet a refused subscribe"
    );
    let log = SubscribeLog::default();
    let broker_log = log.clone();
    thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("broker runtime");
        runtime.block_on(play(dial, scripts, broker_log));
    });
    log
}

async fn play(dial: Dial, scripts: Vec<Script>, log: SubscribeLog) {
    let Some(mut client) = client(&dial) else {
        return;
    };
    for script in scripts {
        let Script::Serve {
            messages,
            then_fail,
        } = script
        else {
            return;
        };
        let Some((tx, mut replies)) = call(&mut client, dial.token.as_deref()).await else {
            return;
        };
        let Ok(Some(first)) = replies.message().await else {
            return;
        };
        log.record(first.cursors);
        for message in messages {
            if tx.send(message).await.is_err() {
                break;
            }
        }
        if then_fail {
            drop(tx);
            while let Ok(Some(_)) = replies.message().await {}
        } else {
            // the link ends the call with ABORTED when it wants a new position
            while let Ok(Some(_)) = replies.message().await {}
            drop(tx);
        }
    }
}

fn client(dial: &Dial) -> Option<FeedClient<Channel>> {
    let mut endpoint = Endpoint::from_shared(dial.endpoint.clone()).ok()?;
    if let Some(root) = &dial.tls_root {
        let tls = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(root));
        endpoint = endpoint.tls_config(tls).ok()?;
    }
    Some(FeedClient::new(endpoint.connect_lazy()))
}

/// Open a `Publish` call, trying again while the link answers `UNAVAILABLE`.
async fn call(
    client: &mut FeedClient<Channel>,
    token: Option<&str>,
) -> Option<(mpsc::Sender<FeedMessage>, Streaming<SubscribeRequest>)> {
    let deadline = Instant::now() + RETRY_FOR;
    loop {
        let (tx, rx) = mpsc::channel(64);
        let mut request = Request::new(ReceiverStream::new(rx));
        if let Some(token) = token {
            let value = AsciiMetadataValue::try_from(token).ok()?;
            request.metadata_mut().insert("authorization", value);
        }
        match client.publish(request).await {
            Ok(response) => return Some((tx, response.into_inner())),
            Err(status) if status.code() == Code::Unavailable && Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            Err(_) => return None,
        }
    }
}
