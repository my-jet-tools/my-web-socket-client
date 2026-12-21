//! The websocket through an ssh tunnel, end to end: a throwaway `sshd` of this machine (its own
//! host key and `authorized_keys`, on a free port of 127.0.0.1), and behind it an echo
//! websocket on a unix socket and on a tcp port. Nothing of the user's `~/.ssh` is read.
//!
//! `cargo test --features with-ssh --test ssh_tunnel -- --ignored --nocapture`

#![cfg(feature = "with-ssh")]

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::{SinkExt, StreamExt};
use my_web_socket_client::hyper_tungstenite::tungstenite::handshake::derive_accept_key;
use my_web_socket_client::hyper_tungstenite::tungstenite::protocol::Role;
use my_web_socket_client::hyper_tungstenite::tungstenite::Message;
use my_web_socket_client::hyper_tungstenite::WebSocketStream;
use my_web_socket_client::my_ssh::{SshCredentials, SshHostKeyCheck};
use my_web_socket_client::{
    StartWsConnectionDataToApply, WebSocketClient, WsCallback, WsClientSettings, WsConnection,
};
use rust_extensions::{Logger, StrOrString};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;

/// A folder of the test's own, removed as the test ends. Short: a unix socket's path is.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("wsc-{}-{}", name, std::process::id()));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("making the test folder failed");
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Sshd(Child);

impl Drop for Sshd {
    fn drop(&mut self) {
        self.0.kill().expect("stopping the test sshd failed");
        self.0.wait().expect("waiting for the test sshd failed");
    }
}

fn keygen(path: &Path, passphrase: &str) {
    let status = Command::new("ssh-keygen")
        .args(["-q", "-t", "ed25519", "-C", "", "-N", passphrase, "-f"])
        .arg(path)
        .stdin(Stdio::null())
        .status()
        .expect("ssh-keygen failed to run");
    assert!(status.success(), "ssh-keygen failed");
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).expect("reading a test file failed")
}

fn free_port() -> u16 {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("binding a free port failed");
    listener.local_addr().expect("a bound address").port()
}

/// `sshd` of this machine, as the user, for the user's test key only.
fn start_sshd(dir: &Path, port: u16) -> Sshd {
    let config = dir.join("sshd_config");
    std::fs::write(
        &config,
        format!(
            "Port {port}\nListenAddress 127.0.0.1\nHostKey {d}/host_key\nAuthorizedKeysFile {d}/authorized_keys\nPidFile {d}/sshd.pid\nStrictModes no\nUsePAM no\nPasswordAuthentication no\nKbdInteractiveAuthentication no\nPubkeyAuthentication yes\nAllowTcpForwarding yes\nAllowStreamLocalForwarding yes\n",
            d = dir.display()
        ),
    )
    .expect("writing the sshd config failed");
    let child = Command::new("/usr/sbin/sshd")
        .args(["-D", "-e", "-f"])
        .arg(&config)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("sshd failed to start");
    let sshd = Sshd(child);
    let until = Instant::now() + Duration::from_secs(10);
    while std::net::TcpStream::connect(("127.0.0.1", port)).is_err() {
        assert!(Instant::now() < until, "the test sshd didn't listen");
        std::thread::sleep(Duration::from_millis(50));
    }
    sshd
}

/// An echo websocket on `stream`: it tells `requests` the upgrade request it got, then sends
/// back each message.
async fn serve_echo<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    requests: mpsc::UnboundedSender<String>,
) {
    let mut request = Vec::new();
    let mut buf = [0u8; 1024];
    while !request.windows(4).any(|w| w == b"\r\n\r\n") {
        let n = stream.read(&mut buf).await.expect("reading the request failed");
        if n == 0 {
            return;
        }
        request.extend_from_slice(&buf[..n]);
    }
    let request = String::from_utf8(request).expect("a request in utf-8");
    let key = request
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("sec-websocket-key")
                .then(|| value.trim().to_string())
        })
        .expect("a websocket key");
    requests.send(request).expect("the test listens");
    let response = format!(
        "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\r\n",
        derive_accept_key(key.as_bytes())
    );
    stream
        .write_all(response.as_bytes())
        .await
        .expect("answering the upgrade failed");
    let mut ws = WebSocketStream::from_raw_socket(stream, Role::Server, None).await;
    while let Some(Ok(message)) = ws.next().await {
        if (message.is_binary() || message.is_text()) && ws.send(message).await.is_err() {
            return;
        }
    }
}

struct Url(String);

#[async_trait::async_trait]
impl WsClientSettings for Url {
    async fn get_url(&self, _client_name: &str) -> Option<String> {
        Some(self.0.clone())
    }
}

/// Sends a frame as it connects, and tells the test what comes back.
struct Echoed {
    connected: mpsc::UnboundedSender<()>,
    data: mpsc::UnboundedSender<Vec<u8>>,
}

#[async_trait::async_trait]
impl WsCallback for Echoed {
    async fn before_start_ws_connect(
        &self,
        _url: String,
    ) -> Result<StartWsConnectionDataToApply, String> {
        Ok(StartWsConnectionDataToApply::default())
    }

    async fn on_connected(&self, ws_connection: Arc<WsConnection>) {
        let _ = self.connected.send(());
        ws_connection
            .send_message(Message::Binary(vec![1, 2, 3].into()))
            .await;
    }

    async fn on_disconnected(&self, _ws_connection: Arc<WsConnection>) {}

    async fn on_data(&self, _ws_connection: Arc<WsConnection>, data: Message) {
        if let Message::Binary(bytes) = data {
            let _ = self.data.send(bytes.to_vec());
        }
    }
}

struct Errors(mpsc::UnboundedSender<String>);

impl Logger for Errors {
    fn write_info(&self, _: String, _: String, _: Option<HashMap<String, String>>) {}
    fn write_warning(&self, _: String, _: String, _: Option<HashMap<String, String>>) {}
    fn write_error(&self, _: String, message: String, _: Option<HashMap<String, String>>) {
        let _ = self.0.send(message);
    }
    fn write_fatal_error(&self, _: String, message: String, _: Option<HashMap<String, String>>) {
        let _ = self.0.send(message);
    }
    fn write_debug_info(&self, _: String, _: String, _: Option<HashMap<String, String>>) {}
}

struct Setup {
    dir: TempDir,
    _sshd: Sshd,
    port: u16,
    credentials: Arc<SshCredentials>,
    known_hosts: PathBuf,
}

/// The test sshd, a key of the user's with a passphrase that it takes, and a known_hosts file
/// with its host key.
fn setup(name: &str) -> Setup {
    let dir = TempDir::new(name);
    keygen(&dir.0.join("host_key"), "");
    keygen(&dir.0.join("user_key"), "secret");
    std::fs::copy(dir.0.join("user_key.pub"), dir.0.join("authorized_keys"))
        .expect("copying the key failed");
    let port = free_port();
    let sshd = start_sshd(&dir.0, port);
    let known_hosts = dir.0.join("known_hosts");
    std::fs::write(
        &known_hosts,
        format!("[127.0.0.1]:{port} {}", read(&dir.0.join("host_key.pub"))),
    )
    .expect("writing known_hosts failed");
    let user = std::env::var("USER").expect("the user running the test");
    let credentials = Arc::new(SshCredentials::PrivateKey {
        ssh_remote_host: "127.0.0.1".to_string(),
        ssh_remote_port: port,
        ssh_user_name: user,
        private_key: read(&dir.0.join("user_key")),
        passphrase: Some("secret".to_string()),
    });
    Setup {
        dir,
        _sshd: sshd,
        port,
        credentials,
        known_hosts,
    }
}

struct Running {
    client: WebSocketClient,
    connected: mpsc::UnboundedReceiver<()>,
    data: mpsc::UnboundedReceiver<Vec<u8>>,
    errors: mpsc::UnboundedReceiver<String>,
}

fn start(url: String, credentials: &Arc<SshCredentials>, check: SshHostKeyCheck) -> Running {
    let (connected_tx, connected) = mpsc::unbounded_channel();
    let (data_tx, data) = mpsc::unbounded_channel();
    let (errors_tx, errors) = mpsc::unbounded_channel();
    let client = WebSocketClient::new(
        Arc::new(StrOrString::create_as_str("ssh-tunnel-test")),
        Arc::new(Url(url)),
        Arc::new(Errors(errors_tx)),
    )
    .with_reconnect_timeout(Duration::from_millis(200))
    .with_ssh_credentials(credentials.clone())
    .with_ssh_host_key_check(check);
    client.start(
        None,
        Arc::new(Echoed {
            connected: connected_tx,
            data: data_tx,
        }),
    );
    Running {
        client,
        connected,
        data,
        errors,
    }
}

const WAIT: Duration = Duration::from_secs(20);

#[tokio::test]
#[ignore = "starts an sshd on this machine"]
async fn a_websocket_on_a_unix_socket_behind_the_ssh_server() {
    let s = setup("unix");
    let socket = s.dir.0.join("ws.sock");
    let listener = tokio::net::UnixListener::bind(&socket).expect("binding the socket failed");
    let (requests_tx, mut requests) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.expect("accepting failed");
            tokio::spawn(serve_echo(stream, requests_tx.clone()));
        }
    });

    let url = format!(
        "ssh://{}@127.0.0.1:{}->{}",
        s.credentials.get_user_name(),
        s.port,
        socket.display()
    );
    let mut r = start(
        url,
        &s.credentials,
        SshHostKeyCheck::KnownHostsAt(s.known_hosts.clone()),
    );

    let request = tokio::time::timeout(WAIT, requests.recv())
        .await
        .expect("no upgrade request came")
        .expect("a request");
    assert!(request.starts_with("GET / HTTP/1.1\r\n"), "{request}");
    assert!(request.to_lowercase().contains("host: localhost"), "{request}");
    let echoed = tokio::time::timeout(WAIT, r.data.recv())
        .await
        .expect("nothing came back")
        .expect("a frame");
    assert_eq!(echoed, vec![1, 2, 3]);
    r.client.stop();
}

#[tokio::test]
#[ignore = "starts an sshd on this machine"]
async fn a_websocket_on_a_tcp_port_behind_the_ssh_server() {
    let s = setup("tcp");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("binding a port failed");
    let ws_port = listener.local_addr().expect("a bound address").port();
    let (requests_tx, mut requests) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let (stream, _) = listener.accept().await.expect("accepting failed");
            tokio::spawn(serve_echo(stream, requests_tx.clone()));
        }
    });

    let url = format!(
        "ssh://{}@127.0.0.1:{}->ws://127.0.0.1:{}/stream?a=1",
        s.credentials.get_user_name(),
        s.port,
        ws_port
    );
    let mut r = start(
        url,
        &s.credentials,
        SshHostKeyCheck::KnownHostsAt(s.known_hosts.clone()),
    );

    let request = tokio::time::timeout(WAIT, requests.recv())
        .await
        .expect("no upgrade request came")
        .expect("a request");
    assert!(
        request.starts_with("GET /stream?a=1 HTTP/1.1\r\n"),
        "{request}"
    );
    assert!(request.to_lowercase().contains("host: 127.0.0.1"), "{request}");
    let echoed = tokio::time::timeout(WAIT, r.data.recv())
        .await
        .expect("nothing came back")
        .expect("a frame");
    assert_eq!(echoed, vec![1, 2, 3]);
    r.client.stop();
}

#[tokio::test]
#[ignore = "starts an sshd on this machine"]
async fn a_server_whose_key_known_hosts_does_not_have_is_not_connected_to() {
    let s = setup("refused");
    let socket = s.dir.0.join("ws.sock");
    let listener = tokio::net::UnixListener::bind(&socket).expect("binding the socket failed");
    tokio::spawn(async move {
        let (requests_tx, _requests) = mpsc::unbounded_channel();
        loop {
            let (stream, _) = listener.accept().await.expect("accepting failed");
            tokio::spawn(serve_echo(stream, requests_tx.clone()));
        }
    });
    // known_hosts has another key for the server.
    keygen(&s.dir.0.join("other_key"), "");
    let other = s.dir.0.join("other_known_hosts");
    std::fs::write(
        &other,
        format!("[127.0.0.1]:{} {}", s.port, read(&s.dir.0.join("other_key.pub"))),
    )
    .expect("writing known_hosts failed");

    let url = format!(
        "ssh://{}@127.0.0.1:{}->{}",
        s.credentials.get_user_name(),
        s.port,
        socket.display()
    );
    let mut r = start(url, &s.credentials, SshHostKeyCheck::KnownHostsAt(other));

    let error = tokio::time::timeout(WAIT, r.errors.recv())
        .await
        .expect("no error came")
        .expect("an error");
    assert!(error.contains("ssh channel"), "{error}");
    assert!(
        tokio::time::timeout(Duration::from_secs(2), r.connected.recv())
            .await
            .is_err(),
        "it connected"
    );
    r.client.stop();
}

/// A server that takes the connection and never says a word (an ssh server speaks first) is
/// given up on in the connect timeout, and connected to again: no sshd needed.
#[tokio::test]
async fn a_server_that_does_not_answer_is_given_up_on_in_the_connect_timeout() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("binding a port failed");
    let port = listener.local_addr().expect("a bound address").port();
    let (accepted_tx, mut accepted) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut held = Vec::new();
        loop {
            let (stream, _) = listener.accept().await.expect("accepting failed");
            held.push(stream);
            let _ = accepted_tx.send(());
        }
    });
    let credentials = Arc::new(SshCredentials::UserNameAndPassword {
        ssh_remote_host: "127.0.0.1".to_string(),
        ssh_remote_port: port,
        ssh_user_name: "me".to_string(),
        password: "unused".to_string(),
    });
    let (connected_tx, _connected) = mpsc::unbounded_channel();
    let (data_tx, _data) = mpsc::unbounded_channel();
    let (errors_tx, mut errors) = mpsc::unbounded_channel();
    let client = WebSocketClient::new(
        Arc::new(StrOrString::create_as_str("ssh-tunnel-silent")),
        Arc::new(Url(format!("ssh://me@127.0.0.1:{port}->/nowhere.sock"))),
        Arc::new(Errors(errors_tx)),
    )
    .with_reconnect_timeout(Duration::from_millis(100))
    .with_ssh_credentials(credentials)
    .with_ssh_host_key_check(SshHostKeyCheck::AcceptAny)
    .with_ssh_connect_timeout(Duration::from_millis(500));
    let started = Instant::now();
    client.start(
        None,
        Arc::new(Echoed {
            connected: connected_tx,
            data: data_tx,
        }),
    );

    let error = tokio::time::timeout(Duration::from_secs(5), errors.recv())
        .await
        .expect("no error came")
        .expect("an error");
    assert!(error.contains("took longer than 500ms"), "{error}");
    assert!(started.elapsed() < Duration::from_secs(3), "{:?}", started.elapsed());
    for _ in 0..2 {
        tokio::time::timeout(Duration::from_secs(5), accepted.recv())
            .await
            .expect("it didn't connect again")
            .expect("the listener runs");
    }
    client.stop();
}
