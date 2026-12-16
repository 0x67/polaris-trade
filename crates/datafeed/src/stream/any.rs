//! The stream feeds a config opens, the mapping from config to each
//! transport's settings, and the [`StreamSource`] impls of the built-in
//! transports.

use std::sync::atomic::AtomicBool;
#[cfg(any(feature = "source-websocket", feature = "source-grpc"))]
use std::{collections::BTreeMap, time::Duration};

use md_pipeline::OutputSink;
#[cfg(any(feature = "source-websocket", feature = "source-grpc"))]
use source_sequenced::{SequencedConfig, SequencedLink, SequencedSource};

#[cfg(any(feature = "source-websocket", feature = "source-grpc"))]
use super::Loss;
use super::{Advance, StreamFeed, StreamSource};
#[cfg(feature = "source-websocket")]
use crate::config::Framing;
use crate::{
    ConfigError, FeedError,
    config::DatafeedConfig,
    feed::{Engine, Progress},
};
#[cfg(any(feature = "source-websocket", feature = "source-grpc"))]
use crate::{
    config::{ReconnectConfig, SourceConfig},
    source::SourceError,
};

/// A stream feed over a source this build can open from a config, or over one
/// a host supplied.
pub(crate) enum AnyStream<S: OutputSink> {
    #[cfg(feature = "source-websocket")]
    WebSocket(Box<StreamFeed<S, source_websocket::WebSocketSource>>),
    #[cfg(feature = "source-websocket")]
    WebSocketSequenced(Box<StreamFeed<S, SequencedSource<source_websocket::WebSocketLink>>>),
    #[cfg(feature = "source-grpc")]
    Grpc(Box<StreamFeed<S, SequencedSource<source_grpc::GrpcLink>>>),
    #[cfg(feature = "source-grpc-listen")]
    GrpcListen(Box<StreamFeed<S, SequencedSource<source_grpc::GrpcAcceptLink>>>),
    /// A source a host supplied; boxed because its type is the host's.
    Host(Box<dyn Advance<S>>),
}

impl<S: OutputSink> AnyStream<S> {
    /// Opens the stream source `config.source` names, publishing into `sink`.
    /// An opaque WebSocket feed connects every channel now; a feed in the
    /// polaris contract subscribes on the first poll, and a failure there
    /// runs the reconnect schedule.
    #[cfg_attr(
        not(any(feature = "source-websocket", feature = "source-grpc")),
        expect(unused_variables, reason = "a build with no broker source opens none")
    )]
    pub(crate) fn open(config: &DatafeedConfig, sink: S) -> Result<Self, FeedError> {
        let streams = config.venue.streams;
        match &config.source {
            #[cfg(feature = "source-websocket")]
            SourceConfig::WebSocket {
                framing: Framing::Opaque,
                channels,
                reconnect,
                ..
            } => {
                let settings = websocket::opaque(config.venue, channels, reconnect)?;
                let source = source_websocket::WebSocketSource::connect(settings)
                    .map_err(SourceError::from)?;
                Ok(AnyStream::WebSocket(Box::new(StreamFeed::new(
                    source,
                    sink,
                    "websocket",
                ))))
            }
            #[cfg(feature = "source-websocket")]
            SourceConfig::WebSocket {
                framing: Framing::Sequenced,
                channels,
                reconnect,
                idle_timeout,
            } => {
                let settings = websocket::sequenced(config.venue, channels, reconnect)?;
                let link =
                    source_websocket::WebSocketLink::new(settings).map_err(SourceError::from)?;
                let source =
                    SequencedSource::new(link, streams, sequenced(reconnect, *idle_timeout));
                Ok(AnyStream::WebSocketSequenced(Box::new(StreamFeed::new(
                    source,
                    sink,
                    "websocket",
                ))))
            }
            #[cfg(feature = "source-grpc")]
            SourceConfig::Grpc {
                endpoint,
                metadata_env,
                reconnect,
                idle_timeout,
            } => {
                let mut settings = source_grpc::GrpcConfig::new(endpoint.as_str());
                settings.metadata = secret_pairs(metadata_env)?;
                settings.connect_timeout = reconnect.connect_timeout;
                let link = source_grpc::GrpcLink::connect(settings).map_err(SourceError::from)?;
                let source =
                    SequencedSource::new(link, streams, sequenced(reconnect, *idle_timeout));
                Ok(AnyStream::Grpc(Box::new(StreamFeed::new(
                    source, sink, "grpc",
                ))))
            }
            #[cfg(feature = "source-grpc-listen")]
            SourceConfig::GrpcListen {
                bind,
                token_env,
                tls,
                reconnect,
                idle_timeout,
            } => {
                let mut settings = source_grpc::GrpcListenConfig::new(*bind);
                settings.token = token_env.as_deref().map(secret).transpose()?;
                settings.tls = tls.as_ref().map(listen_tls).transpose()?;
                let link =
                    source_grpc::GrpcAcceptLink::bind(settings).map_err(SourceError::from)?;
                let source =
                    SequencedSource::new(link, streams, sequenced(reconnect, *idle_timeout));
                Ok(AnyStream::GrpcListen(Box::new(StreamFeed::new(
                    source,
                    sink,
                    "grpc-listen",
                ))))
            }
            // a broker kind this build lacks; callers pass no other kind
            source => {
                let kind = source.kind();
                Err(match source.missing_feature() {
                    Some(feature) => ConfigError::SourceUnavailable { kind, feature },
                    None => ConfigError::UnsupportedSource {
                        venue: config.venue.name,
                        source_kind: kind,
                    },
                }
                .into())
            }
        }
    }

    /// A feed over `source`, a transport the host built.
    pub(crate) fn host<Src: StreamSource + 'static>(source: Src, sink: S) -> Self
    where
        S: 'static,
    {
        AnyStream::Host(Box::new(StreamFeed::new(source, sink, "host")))
    }

    fn feed(&mut self) -> &mut dyn Advance<S> {
        match self {
            #[cfg(feature = "source-websocket")]
            AnyStream::WebSocket(feed) => feed.as_mut(),
            #[cfg(feature = "source-websocket")]
            AnyStream::WebSocketSequenced(feed) => feed.as_mut(),
            #[cfg(feature = "source-grpc")]
            AnyStream::Grpc(feed) => feed.as_mut(),
            #[cfg(feature = "source-grpc-listen")]
            AnyStream::GrpcListen(feed) => feed.as_mut(),
            AnyStream::Host(feed) => feed.as_mut(),
        }
    }

    pub(crate) fn advance(
        &mut self,
        engine: &mut Engine,
        config: &DatafeedConfig,
        stop: &AtomicBool,
    ) -> Result<Progress, FeedError> {
        self.feed().advance(engine, config, stop)
    }

    pub(crate) fn sink(&self) -> &S {
        match self {
            #[cfg(feature = "source-websocket")]
            AnyStream::WebSocket(feed) => feed.sink(),
            #[cfg(feature = "source-websocket")]
            AnyStream::WebSocketSequenced(feed) => feed.sink(),
            #[cfg(feature = "source-grpc")]
            AnyStream::Grpc(feed) => feed.sink(),
            #[cfg(feature = "source-grpc-listen")]
            AnyStream::GrpcListen(feed) => feed.sink(),
            AnyStream::Host(feed) => feed.sink(),
        }
    }
}

#[cfg(feature = "source-websocket")]
mod websocket {
    use source_websocket::{
        ChannelConfig, ClientMessage, Connect, ConnectPlan, WebSocketConfig, WebSocketLinkConfig,
    };

    use super::secret_pairs;
    use crate::{
        ConfigError,
        config::{self, ReconnectConfig, WebSocketChannel},
        venue::VenueDescriptor,
    };

    /// Settings of an opaque feed: one channel per venue stream, channel `i`
    /// tagging its frames with stream `i`.
    pub(super) fn opaque(
        venue: &VenueDescriptor,
        channels: &[WebSocketChannel],
        reconnect: &ReconnectConfig,
    ) -> Result<WebSocketConfig, ConfigError> {
        if channels.len() != venue.streams.len() {
            return Err(ConfigError::StreamChannelMismatch {
                venue: venue.name,
                framing: "opaque",
                channels: channels.len(),
                expected: venue.streams.len(),
            });
        }
        let channels = channels
            .iter()
            .zip(venue.streams)
            .map(|(channel, &stream)| {
                Ok(ChannelConfig {
                    stream,
                    connect: Connect::Fixed(ConnectPlan {
                        url: channel.url.clone(),
                        headers: secret_pairs(&channel.header_env)?,
                        subscribe: channel
                            .subscribe
                            .iter()
                            .map(|message| subscribe_message(message, &channel.url))
                            .collect::<Result<_, _>>()?,
                    }),
                    keepalive: None,
                })
            })
            .collect::<Result<Vec<_>, ConfigError>>()?;
        let mut settings = WebSocketConfig::new(channels);
        settings.connect_timeout = reconnect.connect_timeout;
        settings.reconnect_attempts = reconnect.attempts;
        settings.backoff_initial = reconnect.backoff_initial;
        settings.backoff_max = reconnect.backoff_max;
        Ok(settings)
    }

    /// Settings of a feed in the polaris contract: one channel, whose messages
    /// each name their stream. Subscribe messages are not sent; the link sends
    /// the cursors instead.
    pub(super) fn sequenced(
        venue: &VenueDescriptor,
        channels: &[WebSocketChannel],
        reconnect: &ReconnectConfig,
    ) -> Result<WebSocketLinkConfig, ConfigError> {
        let [channel] = channels else {
            return Err(ConfigError::StreamChannelMismatch {
                venue: venue.name,
                framing: "sequenced",
                channels: channels.len(),
                expected: 1,
            });
        };
        let mut settings = WebSocketLinkConfig::new(channel.url.clone());
        settings.headers = secret_pairs(&channel.header_env)?;
        settings.connect_timeout = reconnect.connect_timeout;
        Ok(settings)
    }

    fn subscribe_message(
        message: &config::SubscribeMessage,
        url: &str,
    ) -> Result<ClientMessage, ConfigError> {
        Ok(match message {
            config::SubscribeMessage::Text(text) => ClientMessage::Text(text.clone()),
            config::SubscribeMessage::TextEnv(name) => ClientMessage::Text(super::secret(name)?),
            config::SubscribeMessage::BinaryHex(hex) => {
                let bytes = decode_hex(hex).ok_or_else(|| ConfigError::BinaryHexInvalid {
                    url: url.to_owned(),
                })?;
                ClientMessage::Binary(bytes.into())
            }
        })
    }

    /// Bytes of an even-length string of hex digits, either case.
    fn decode_hex(hex: &str) -> Option<Vec<u8>> {
        let nibble = |digit: u8| char::from(digit).to_digit(16);
        let (pairs, odd) = hex.as_bytes().as_chunks::<2>();
        if !odd.is_empty() {
            return None;
        }
        pairs
            .iter()
            .map(|&[high, low]| u8::try_from(nibble(high)? << 4 | nibble(low)?).ok())
            .collect()
    }

    #[cfg(test)]
    mod tests {
        use super::decode_hex;

        #[test]
        fn hex_decodes_either_case_and_refuses_odd_lengths_and_non_digits() {
            assert_eq!(decode_hex("00ff0A"), Some(vec![0x00, 0xff, 0x0a]));
            assert_eq!(decode_hex(""), Some(vec![]));
            assert_eq!(decode_hex("0"), None);
            assert_eq!(decode_hex("0g"), None);
            assert_eq!(decode_hex("+1"), None);
        }
    }
}

#[cfg(any(feature = "source-websocket", feature = "source-grpc"))]
fn sequenced(reconnect: &ReconnectConfig, idle_timeout: Duration) -> SequencedConfig {
    SequencedConfig {
        reconnect_attempts: reconnect.attempts,
        backoff_initial: reconnect.backoff_initial,
        backoff_max: reconnect.backoff_max,
        idle_timeout,
    }
}

/// The value of the secret `name`, read through `polaris_credentials::lookup`.
#[cfg(any(feature = "source-websocket", feature = "source-grpc"))]
fn secret(name: &str) -> Result<String, ConfigError> {
    Ok(polaris_credentials::lookup(name)?.expose().to_owned())
}

/// Header or metadata name to the value of the secret it names.
#[cfg(any(feature = "source-websocket", feature = "source-grpc"))]
pub(super) fn secret_pairs(
    names: &BTreeMap<String, String>,
) -> Result<Vec<(String, String)>, ConfigError> {
    names
        .iter()
        .map(|(key, name)| Ok((key.clone(), secret(name)?)))
        .collect()
}

#[cfg(feature = "source-grpc-listen")]
fn listen_tls(tls: &crate::config::ListenTlsConfig) -> Result<source_grpc::ListenTls, ConfigError> {
    let read = |path: &std::path::PathBuf| {
        std::fs::read(path).map_err(|source| ConfigError::Read {
            path: path.clone(),
            source,
        })
    };
    Ok(source_grpc::ListenTls {
        cert_pem: read(&tls.cert_path)?,
        key_pem: read(&tls.key_path)?,
    })
}

#[cfg(any(feature = "source-websocket", feature = "source-grpc"))]
impl<L: SequencedLink> StreamSource for SequencedSource<L> {
    fn take_reset(&mut self) -> bool {
        SequencedSource::take_reset(self)
    }

    fn drain_losses(&mut self, out: &mut Vec<Loss>) {
        let mut losses = Vec::new();
        SequencedSource::drain_losses(self, &mut losses);
        out.extend(losses.into_iter().map(|loss| Loss {
            stream: loss.stream,
            first_seq: loss.first_seq,
            count: loss.count,
        }));
    }

    fn failed_reconnects(&self) -> u64 {
        SequencedSource::failed_reconnects(self)
    }
}

// An opaque feed cannot replay, so each reconnect loses an unknown number of
// messages at the counter value the source skipped.
#[cfg(feature = "source-websocket")]
impl StreamSource for source_websocket::WebSocketSource {
    fn drain_losses(&mut self, out: &mut Vec<Loss>) {
        let mut reconnects = Vec::new();
        self.drain_reconnects(&mut reconnects);
        out.extend(reconnects.into_iter().map(|reconnect| Loss {
            stream: reconnect.stream,
            first_seq: reconnect.skipped_seq,
            count: None,
        }));
    }

    fn failed_reconnects(&self) -> u64 {
        source_websocket::WebSocketSource::failed_reconnects(self)
    }
}
