use futures::stream::SplitStream;
use http::Method;
use hyper_tungstenite::{tungstenite::Message, WebSocketStream};

use my_http_client::{http1::MyHttpRequest, MyHttpClientDisconnect};
use rust_extensions::{
    date_time::DateTimeAsMicroseconds,
    remote_endpoint::{self, RemoteEndpointOwned},
    Logger, StrOrString,
};

use std::{
    collections::HashMap,
    sync::{atomic::AtomicBool, Arc},
    time::Duration,
};

use crate::{
    http_client_connector::HttpClientConnector, https_client_connector::HttpsClientConnector,
    MaybeTlsWebSocketStream,
};

use crate::connect::*;

use super::{WsCallback, WsClientSettings, WsConnection};

pub struct WebSocketInner {
    pub reconnect_timeout: Duration,
    pub ping_interval: Duration,
    pub disconnect_timeout: Duration,
    pub send_timeout: Duration,
    // If the previous connection lived at least this long, the disconnect is treated as a
    // "healthy connection got dropped" (e.g. Binance fstream RST'ing long-lived sockets) and
    // the reconnect delay is skipped so we don't lose data for no reason.
    pub reconnect_delay_skip_threshold: Duration,
    pub working: AtomicBool,
    pub debug_model: AtomicBool,
    pub logger: Arc<dyn Logger + Send + Sync + 'static>,
    /// How an url's ssh tunnel is opened (`with-ssh`).
    #[cfg(feature = "with-ssh")]
    pub ssh: crate::ssh::SshTunnelSettings,
}

impl WebSocketInner {
    pub fn is_working(&self) -> bool {
        self.working.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn is_debug_mode(&self) -> bool {
        self.debug_model.load(std::sync::atomic::Ordering::Relaxed)
    }
}

pub struct WebSocketClient {
    pub inner: Arc<WebSocketInner>,
    name: Arc<StrOrString<'static>>,
    pub logger: Arc<dyn Logger + Send + Sync + 'static>,
    pub settings: Arc<dyn WsClientSettings + Send + Sync + 'static>,
}

impl WebSocketClient {
    pub fn new(
        name: Arc<StrOrString<'static>>,
        settings: Arc<dyn WsClientSettings + Send + Sync + 'static>,
        logger: Arc<dyn Logger + Send + Sync + 'static>,
    ) -> Self {
        Self {
            settings,
            logger: logger.clone(),
            name: name.into(),
            inner: WebSocketInner {
                logger,
                reconnect_timeout: Duration::from_secs(3),
                ping_interval: Duration::from_secs(3),
                disconnect_timeout: Duration::from_secs(9),
                send_timeout: Duration::from_secs(30),
                reconnect_delay_skip_threshold: Duration::from_secs(10),
                working: AtomicBool::new(true),
                debug_model: AtomicBool::new(false),
                #[cfg(feature = "with-ssh")]
                ssh: Default::default(),
            }
            .into(),
        }
    }

    pub fn set_debug_mode(self, debug: bool) -> Self {
        self.inner
            .debug_model
            .store(debug, std::sync::atomic::Ordering::Relaxed);
        self
    }

    fn inner_mut(&mut self) -> &mut WebSocketInner {
        Arc::get_mut(&mut self.inner)
            .expect("WebSocketClient::with_* timeouts must be configured before start()")
    }

    /// Overrides the wait time before each reconnection attempt (default: 3s).
    /// Must be called before `start()`.
    pub fn with_reconnect_timeout(mut self, timeout: Duration) -> Self {
        self.inner_mut().reconnect_timeout = timeout;
        self
    }

    /// Overrides how often the heartbeat message is sent (default: 3s).
    /// Must be called before `start()`.
    pub fn with_ping_interval(mut self, interval: Duration) -> Self {
        self.inner_mut().ping_interval = interval;
        self
    }

    /// Overrides the period after which a silent connection (no frames received,
    /// including pongs) is dropped and re-established (default: 9s).
    /// Must be called before `start()`.
    pub fn with_disconnect_timeout(mut self, timeout: Duration) -> Self {
        self.inner_mut().disconnect_timeout = timeout;
        self
    }

    /// Overrides the max time to wait for a send to complete (default: 30s).
    /// Must be called before `start()`.
    pub fn with_send_timeout(mut self, timeout: Duration) -> Self {
        self.inner_mut().send_timeout = timeout;
        self
    }

    /// Overrides how long a connection must have lived for its drop to be treated as a
    /// "healthy" disconnect — in that case the reconnect delay is skipped (default: 10s).
    /// Failed connection attempts always wait the reconnect delay regardless of this value.
    /// Must be called before `start()`.
    pub fn with_reconnect_delay_skip_threshold(mut self, threshold: Duration) -> Self {
        self.inner_mut().reconnect_delay_skip_threshold = threshold;
        self
    }

    /// The credentials an ssh tunnel (`ssh://user@host->...`) is opened with, in place of the
    /// keys of the running ssh agent: how to sign in, to the server and as the user each url
    /// names. Must be called before `start()`.
    #[cfg(feature = "with-ssh")]
    pub fn with_ssh_credentials(mut self, credentials: Arc<my_ssh::SshCredentials>) -> Self {
        self.inner_mut().ssh.credentials = Some(credentials);
        self
    }

    /// How the key the ssh server shows is checked (default: it has to be the one
    /// `~/.ssh/known_hosts` has for it). Must be called before `start()`.
    #[cfg(feature = "with-ssh")]
    pub fn with_ssh_host_key_check(mut self, check: my_ssh::SshHostKeyCheck) -> Self {
        self.inner_mut().ssh.host_key_check = check;
        self
    }

    /// How long connecting through an ssh tunnel may take, the ssh session, its channel and the
    /// websocket's upgrade together (default: 30s). Shorter, a client whose urls take turns
    /// (one for the local network, one from the internet) moves on sooner from the one that
    /// doesn't answer. Must be called before `start()`.
    #[cfg(feature = "with-ssh")]
    pub fn with_ssh_connect_timeout(mut self, timeout: Duration) -> Self {
        self.inner_mut().ssh.connect_timeout = timeout;
        self
    }

    pub fn start<TWsCallback: WsCallback + Send + Sync + 'static>(
        &self,
        ping_message: Option<Message>,
        callback: Arc<TWsCallback>,
    ) {
        tokio::spawn(connection_loop(
            self.name.clone(),
            self.inner.clone(),
            self.settings.clone(),
            callback,
            ping_message,
        ));
    }

    pub fn stop(&self) {
        self.inner
            .working
            .store(false, std::sync::atomic::Ordering::Relaxed);
    }
}

async fn connection_loop<TWsCallback: WsCallback + Send + Sync + 'static>(
    name: Arc<StrOrString<'static>>,
    inner: Arc<WebSocketInner>,
    settings: Arc<dyn WsClientSettings + Send + Sync + 'static>,
    ws_callback: Arc<TWsCallback>,
    ping_message: Option<Message>,
) {
    const PROCESS_NAME: &'static str = "WebSocketConnectionLoop";

    let mut connection_id = 0;

    let debug = inner.is_debug_mode();
    while inner.is_working() {
        let url = settings.get_url(name.as_str()).await;

        if url.is_none() {
            println!(
                "Websocket {} does not have settings url. Skipping connection",
                name.as_str()
            );
            tokio::time::sleep(Duration::from_secs(5)).await;
            continue;
        }

        let url = url.unwrap();
        let url_spawned = url.clone();

        let ws_callback_spawned = ws_callback.clone();
        let before_connect_result = tokio::spawn(async move {
            ws_callback_spawned
                .before_start_ws_connect(url_spawned)
                .await
        })
        .await;

        if let Err(err) = &before_connect_result {
            let mut ctx = HashMap::new();
            ctx.insert("url".to_string(), url.clone());
            ctx.insert("name".to_string(), name.as_str().to_string());

            inner.logger.write_fatal_error(
                PROCESS_NAME.to_string(),
                format!("{:?}", err),
                Some(ctx),
            );

            tokio::time::sleep(inner.reconnect_timeout).await;
            continue;
        }

        let before_connect_result = before_connect_result.unwrap();

        let mut ws_connection_apply_data = match before_connect_result {
            Ok(ws_connection_apply_data) => ws_connection_apply_data,
            Err(err) => {
                let mut ctx = HashMap::new();
                ctx.insert("url".to_string(), url.clone());
                ctx.insert("name".to_string(), name.as_str().to_string());

                inner.logger.write_fatal_error(
                    PROCESS_NAME.to_string(),
                    format!("Error: '{}'", err),
                    Some(ctx),
                );

                tokio::time::sleep(inner.reconnect_timeout).await;
                continue;
            }
        };

        let mut log_ctx = HashMap::new();
        log_ctx.insert("url".to_string(), url.clone());
        log_ctx.insert("name".to_string(), name.as_str().to_string());

        let route = match route_of(&url, &inner) {
            Ok(route) => route,
            Err(err) => {
                inner
                    .logger
                    .write_fatal_error(PROCESS_NAME.to_string(), err, Some(log_ctx));
                tokio::time::sleep(inner.reconnect_timeout).await;
                continue;
            }
        };

        println!("Ws remote endpoint is: {}", route.describe());

        let web_socket_key = generate_websocket_key();

        let mut request_builder = if let Some(url_builder) = ws_connection_apply_data.url.take() {
            println!("Build url: {}", url_builder.to_string());
            my_http_client::http1::MyHttpRequestBuilder::new(
                Method::GET,
                url_builder.get_path_and_query().as_str(),
            )
        } else {
            my_http_client::http1::MyHttpRequestBuilder::new(
                Method::GET,
                route.http_path_and_query(),
            )
        };

        if let Some(headers) = ws_connection_apply_data.headers.take() {
            for header in headers {
                if debug {
                    println!(
                        "Extra Header: {} = {}",
                        header.0.as_str(),
                        header.1.as_str()
                    );
                }
                request_builder =
                    request_builder.append_header(header.0.as_str(), header.1.as_str());
            }
        }

        let request_builder = request_builder
            .append_header("host", route.host())
            .append_header("upgrade", "websocket")
            .append_header("connection", "Upgrade")
            .append_header("sec-websocket-key", web_socket_key.as_str())
            .append_header("sec-websocket-version", "13");
        //request_builder.append_header(
        //    "sec-websocket-extensions",
        //    "permessage-deflate; client_max_window_bits",
        //);

        // A path or a header (the callback's, as a rule) that can't be put on the wire.
        let http_request = match request_builder.build() {
            Ok(http_request) => http_request,
            Err(err) => {
                inner.logger.write_fatal_error(
                    PROCESS_NAME.to_string(),
                    format!("Can not build the websocket's upgrade request: {}", err),
                    Some(log_ctx),
                );
                tokio::time::sleep(inner.reconnect_timeout).await;
                continue;
            }
        };

        if debug {
            println!("-------");
            println!("{:?}", std::str::from_utf8(http_request.headers.as_slice()));
            println!("-------");
        }

        connection_id += 1;

        let (ws_connection, read, disconnection, tunnel) =
            match connect(&inner, route, http_request, connection_id, debug).await {
                Ok(result) => result,
                Err(err) => {
                    inner
                        .logger
                        .write_fatal_error(PROCESS_NAME.to_string(), err, Some(log_ctx));
                    tokio::time::sleep(inner.reconnect_timeout).await;
                    continue;
                }
            };

        let connected_at = DateTimeAsMicroseconds::now();

        println!("Connected to ws {}", url);

        let ws_callback_spawned = ws_callback.clone();
        let ws_connection_spawned = ws_connection.clone();
        let on_connected_result = tokio::spawn(async move {
            ws_callback_spawned
                .on_connected(ws_connection_spawned)
                .await;
        })
        .await;

        if on_connected_result.is_err() {
            println!("Error on on_connected ws_event. Disconnecting...");
            ws_connection.disconnect().await;
            tokio::time::sleep(inner.reconnect_timeout).await;
            continue;
        }

        if let Some(ping_message) = ping_message.clone() {
            tokio::spawn(ping_loop(
                ws_connection.clone(),
                inner.clone(),
                ping_message.clone(),
                disconnection,
            ));
        }

        match read {
            MaybeTlsReadStream::NoTls(read) => {
                let _ = tokio::spawn(read_loop(
                    read,
                    ws_callback.clone(),
                    inner.clone(),
                    ws_connection.clone(),
                    log_ctx.clone(),
                ))
                .await;
            }
            MaybeTlsReadStream::Tls(read) => {
                let _ = tokio::spawn(read_loop(
                    read,
                    ws_callback.clone(),
                    inner.clone(),
                    ws_connection.clone(),
                    log_ctx.clone(),
                ))
                .await;
            }
            #[cfg(feature = "with-ssh")]
            MaybeTlsReadStream::Ssh(read) => {
                let _ = tokio::spawn(read_loop(
                    read,
                    ws_callback.clone(),
                    inner.clone(),
                    ws_connection.clone(),
                    log_ctx.clone(),
                ))
                .await;
            }
        }

        // The connection is over: so is its tunnel's ssh session.
        drop(tunnel);

        let lived = DateTimeAsMicroseconds::now()
            .duration_since(connected_at)
            .as_positive_or_zero();

        let ws_callback = ws_callback.clone();

        tokio::spawn(async move {
            ws_callback.on_disconnected(ws_connection).await;
        });

        // A long-lived connection that dropped is treated as a healthy disconnect (e.g. the
        // server RST'ing a long-lived socket) and is retried immediately. A short-lived one
        // means something went wrong, so back off before the next attempt.
        if lived < inner.reconnect_delay_skip_threshold {
            tokio::time::sleep(inner.reconnect_timeout).await;
        }
    }
}

/// Where a connection goes: straight to the url's host, or through an ssh tunnel.
enum Route {
    Direct {
        remote_endpoint: RemoteEndpointOwned,
        is_https: bool,
    },
    #[cfg(feature = "with-ssh")]
    Ssh(crate::ssh::SshTunnel),
}

impl Route {
    fn describe(&self) -> String {
        match self {
            Self::Direct {
                remote_endpoint, ..
            } => remote_endpoint.as_str().to_string(),
            #[cfg(feature = "with-ssh")]
            Self::Ssh(tunnel) => tunnel.describe(),
        }
    }

    /// The path of the websocket's request, when the callback gives no url of its own.
    fn http_path_and_query(&self) -> &str {
        match self {
            Self::Direct {
                remote_endpoint, ..
            } => remote_endpoint.get_http_path_and_query().unwrap_or("/"),
            #[cfg(feature = "with-ssh")]
            Self::Ssh(tunnel) => tunnel.http_path_and_query(),
        }
    }

    /// The `host` header of the websocket's request.
    fn host(&self) -> &str {
        match self {
            Self::Direct {
                remote_endpoint, ..
            } => remote_endpoint.get_host(),
            #[cfg(feature = "with-ssh")]
            Self::Ssh(tunnel) => tunnel.host_header(),
        }
    }
}

/// The route of `url`, or why it has none.
#[cfg_attr(not(feature = "with-ssh"), allow(unused_variables))]
fn route_of(url: &str, inner: &WebSocketInner) -> Result<Route, String> {
    if url.contains("->") {
        #[cfg(feature = "with-ssh")]
        return match crate::ssh::SshTunnel::try_parse(url, inner.ssh.credentials.as_ref()) {
            Some(result) => result.map(Route::Ssh),
            None => Err(format!(
                "Invalid url to establish websocket connection through an ssh tunnel: {}",
                url
            )),
        };

        #[cfg(not(feature = "with-ssh"))]
        return Err(format!(
            "Url {} goes through an ssh tunnel: that needs the `with-ssh` feature of my-web-socket-client",
            url
        ));
    }

    let remote_endpoint = RemoteEndpointOwned::try_parse(url.to_string()).map_err(|err| {
        format!(
            "Invalid url to establish websocket connection. Err: {:?}",
            err
        )
    })?;

    let Some(scheme) = remote_endpoint.get_scheme() else {
        return Err(
            "Invalid url to establish websocket connection. Scheme is missing".to_string(),
        );
    };

    let is_https = match scheme {
        remote_endpoint::Scheme::Http => false,
        remote_endpoint::Scheme::Https => true,

        remote_endpoint::Scheme::Ws => false,
        remote_endpoint::Scheme::Wss => true,
        remote_endpoint::Scheme::UnixSocket => {
            return Err(
                "Invalid url to establish websocket connection. Unix socket is not supported"
                    .to_string(),
            );
        }
    };

    Ok(Route::Direct {
        remote_endpoint,
        is_https,
    })
}

/// What has to live while a connection does: the ssh session of its tunnel, when it has one.
#[derive(Default)]
struct Tunnel {
    #[cfg(feature = "with-ssh")]
    _session: Option<crate::ssh::TunnelSession>,
}

/// The websocket connection along `route`: its sending side, its reading side, what drops it,
/// and its tunnel.
async fn connect(
    inner: &Arc<WebSocketInner>,
    route: Route,
    http_request: MyHttpRequest,
    connection_id: i64,
    debug: bool,
) -> Result<
    (
        Arc<WsConnection>,
        MaybeTlsReadStream,
        Arc<dyn MyHttpClientDisconnect + Send + Sync + 'static>,
        Tunnel,
    ),
    String,
> {
    match route {
        Route::Direct {
            remote_endpoint,
            is_https: true,
        } => {
            let (ws_connection, read, disconnection) = connect_to_remote_endpoint(
                inner,
                http_request,
                HttpsClientConnector {
                    remote_endpoint,
                    debug,
                    domain_name: None,
                },
                |stream| {
                    MaybeTlsWebSocketStream::new_tls(connection_id, stream, inner.send_timeout)
                },
            )
            .await?;
            Ok((
                ws_connection,
                MaybeTlsReadStream::Tls(read),
                disconnection,
                Tunnel::default(),
            ))
        }
        Route::Direct {
            remote_endpoint,
            is_https: false,
        } => {
            let (ws_connection, read, disconnection) = connect_to_remote_endpoint(
                inner,
                http_request,
                HttpClientConnector {
                    remote_endpoint,
                    debug,
                },
                |stream| {
                    MaybeTlsWebSocketStream::new_no_tls(connection_id, stream, inner.send_timeout)
                },
            )
            .await?;
            Ok((
                ws_connection,
                MaybeTlsReadStream::NoTls(read),
                disconnection,
                Tunnel::default(),
            ))
        }
        #[cfg(feature = "with-ssh")]
        Route::Ssh(tunnel) => {
            // Closed as it is dropped: when connecting fails, or once the connection is over.
            let session = tunnel.session(&inner.ssh.host_key_check);
            let timeout = inner.ssh.connect_timeout;
            let connecting = connect_to_remote_endpoint(
                inner,
                http_request,
                tunnel.connector(&session, timeout, debug),
                |stream| {
                    MaybeTlsWebSocketStream::new_ssh(connection_id, stream, inner.send_timeout)
                },
            );
            let Ok(connected) = tokio::time::timeout(timeout, connecting).await else {
                return Err(format!(
                    "Connecting through {} took longer than {:?}",
                    tunnel.describe(),
                    timeout
                ));
            };
            let (ws_connection, read, disconnection) = connected?;
            Ok((
                ws_connection,
                MaybeTlsReadStream::Ssh(read),
                disconnection,
                Tunnel {
                    _session: Some(session),
                },
            ))
        }
    }
}

async fn read_loop<
    TStream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + Sync + 'static,
    TWsCallback: WsCallback + Send + Sync + 'static,
>(
    mut read_stream: SplitStream<WebSocketStream<TStream>>,
    ws_callback: Arc<TWsCallback>,
    inner: Arc<WebSocketInner>,
    ws_connection: Arc<WsConnection>,
    log_ctx: HashMap<String, String>,
) {
    use futures::stream::StreamExt;
    while ws_connection.is_connected() {
        if !inner.is_working() {
            ws_connection.disconnect().await;
            break;
        }

        let result = tokio::time::timeout(inner.disconnect_timeout, read_stream.next()).await;
        if result.is_err() {
            println!("read_loop. Timeout. Disconnecting... Err");
            ws_connection.disconnect().await;
            break;
        }

        let result = result.unwrap();

        if result.is_none() {
            ws_connection.disconnect().await;
            break;
        }

        let result = result.unwrap();

        match result {
            Ok(msg) => {
                let ws_callback_spawned = ws_callback.clone();
                let ws_connection_spawned = ws_connection.clone();
                ws_connection.update_last_read_time(DateTimeAsMicroseconds::now());
                let result = tokio::spawn(async move {
                    ws_callback_spawned
                        .on_data(ws_connection_spawned.clone(), msg)
                        .await
                })
                .await;

                if result.is_err() {
                    inner.logger.write_fatal_error(
                        "WsSocketReadLoop".to_string(),
                        format!("Panic during handing data"),
                        Some(log_ctx),
                    );
                    ws_connection.disconnect().await;
                    break;
                }
            }
            Err(err) => {
                println!(
                    "Error reading loop. Can not get next message. Disconnecting... Err: {:?}",
                    err
                );
                ws_connection.disconnect().await;
            }
        }
    }

    println!("Exiting read loop");
}

async fn ping_loop(
    ws_connection: Arc<WsConnection>,
    inner: Arc<WebSocketInner>,
    ping_message: Message,
    disconnection: Arc<dyn MyHttpClientDisconnect + Send + Sync + 'static>,
) {
    while ws_connection.is_connected() {
        tokio::time::sleep(inner.ping_interval).await;

        let now = DateTimeAsMicroseconds::now();
        if now
            .duration_since(ws_connection.get_last_read_time())
            .as_positive_or_zero()
            > inner.disconnect_timeout
        {
            println!("Ping loop. Disconnecting. Timeout");
            break;
        }

        ws_connection.update_last_ping_sent(now);
        ws_connection.send_message(ping_message.clone()).await;
    }
    disconnection.disconnect();
    ws_connection.disconnect().await;
}

fn generate_websocket_key() -> String {
    use rand::RngExt;
    use rust_extensions::base64::IntoBase64;
    let mut rng = rand::rng();
    let mut key = [0u8; 16];
    rng.fill(&mut key);
    key.as_ref().into_base64()
}
