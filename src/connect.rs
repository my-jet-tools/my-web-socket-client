use std::sync::Arc;

use futures::stream::{SplitSink, SplitStream};
use http_body_util::BodyExt;
use hyper_tungstenite::{tungstenite::Message, WebSocketStream};
use my_http_client::{http1::*, MyHttpClientConnector, MyHttpClientDisconnect};
use my_tls::tokio_rustls::client::TlsStream;

use crate::{MaybeTlsWebSocketStream, WebSocketInner, WsConnection};

pub enum MaybeTlsReadStream {
    NoTls(SplitStream<WebSocketStream<tokio::net::TcpStream>>),
    Tls(SplitStream<WebSocketStream<TlsStream<tokio::net::TcpStream>>>),
    #[cfg(feature = "with-ssh")]
    Ssh(SplitStream<WebSocketStream<my_ssh::SshAsyncChannel>>),
}

pub async fn connect_to_remote_endpoint<
    TStream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + Sync + 'static,
    TConnector: MyHttpClientConnector<TStream> + Send + Sync + 'static,
>(
    inner: &Arc<WebSocketInner>,
    req: MyHttpRequest,
    connector: TConnector,
    create_stream: impl Fn(SplitSink<WebSocketStream<TStream>, Message>) -> MaybeTlsWebSocketStream,
) -> Result<
    (
        Arc<WsConnection>,
        SplitStream<WebSocketStream<TStream>>,
        Arc<dyn MyHttpClientDisconnect + Send + Sync + 'static>,
    ),
    String,
> {
    let my_http_client = my_http_client::http1::MyHttpClient::new(connector);

    let response = my_http_client.do_request(&req, inner.send_timeout).await;

    let response = match response {
        Ok(response) => response,
        Err(err) => {
            return Err(format!("{:?}", err));
        }
    };

    match response {
        MyHttpResponse::Response(response) => {
            let (parts, body) = response.into_parts();

            let body = body.collect().await.unwrap();
            let bytes = body.to_bytes();
            let bytes = bytes.to_vec();
            return Err(format!(
                "Expecting websocket upgrade response. But got response: {:?}. Body: {:?}",
                parts,
                String::from_utf8(bytes)
            ));
        }
        MyHttpResponse::WebSocketUpgrade {
            stream,
            response: _,
            disconnection,
            leftover,
        } => {
            // The server normally writes its first frame right behind the 101, so it
            // arrives in the same read() and comes back as `leftover`. It is already
            // off the socket - it has to be fed to the reader ahead of `stream`,
            // otherwise that first frame is lost.
            let web_socket = WebSocketStream::from_partially_read(
                stream,
                leftover,
                hyper_tungstenite::tungstenite::protocol::Role::Client,
                None,
            )
            .await;

            let (write, read) = futures::StreamExt::split(web_socket);

            let web_socket_stream = create_stream(write);

            let ws_connection = Arc::new(WsConnection::new(web_socket_stream));

            Ok((ws_connection, read, disconnection))
        }
    }
}
