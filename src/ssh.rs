//! Connecting through an ssh tunnel (`with-ssh`): the websocket runs inside a channel of an
//! ssh session, as FlUrl's requests do with its `with-ssh`.
//!
//! The url names the ssh server, then `->`, then what to connect to from there:
//!
//! - `ssh://user@host:22->ws://127.0.0.1:8080/ws` — a host and port the ssh server connects
//!   to (a `direct-tcpip` channel);
//! - `ssh://user@host:22->/var/run/app.sock`, `->~/app.sock` or `->unix:/var/run/app.sock` — a
//!   unix socket on the ssh server (a `direct-streamlocal` channel, which sshd allows unless
//!   `AllowStreamLocalForwarding` says no). `~` is the home of the ssh user there.
//!
//! No local port is opened: the channel is the connection. With no credentials given, the
//! session is opened with the keys of the running ssh agent (`$SSH_AUTH_SOCK`);
//! [`crate::WebSocketClient::with_ssh_credentials`] gives it others.
//!
//! The key the ssh server shows has to be the one `~/.ssh/known_hosts` has for it, as with
//! OpenSSH's `StrictHostKeyChecking yes`: whoever could stand between the client and the server
//! would otherwise get all that is sent. [`crate::WebSocketClient::with_ssh_host_key_check`]
//! says otherwise. `wss://` behind a tunnel is not supported: the ssh session encrypts the
//! channel already.

use std::{sync::Arc, time::Duration};

use my_http_client::{MyHttpClientConnector, MyHttpClientError};
use my_ssh::{SshAsyncChannel, SshCredentials, SshHostKeyCheck, SshSession};
use rust_extensions::remote_endpoint::*;
use tokio::io::{ReadHalf, WriteHalf};

/// How long connecting through a tunnel may take, unless the client says otherwise.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

/// The port of a `ws://` target behind the tunnel that names none.
const WS_DEFAULT_PORT: u16 = 80;

/// How a client's ssh tunnels are opened.
#[derive(Clone)]
pub struct SshTunnelSettings {
    /// In place of the ssh agent's keys, for the user and server the url names.
    pub credentials: Option<Arc<SshCredentials>>,
    pub host_key_check: SshHostKeyCheck,
    /// How long connecting through the tunnel may take, all of it: the ssh session (the tcp
    /// connection, the handshake, signing in), its channel and the websocket's upgrade. A server
    /// that doesn't answer in it is given up on and the next attempt made, so an address of a
    /// network one isn't on doesn't hold the client up for as long as the system's tcp connect
    /// would wait.
    pub connect_timeout: Duration,
}

impl Default for SshTunnelSettings {
    fn default() -> Self {
        Self {
            credentials: None,
            host_key_check: SshHostKeyCheck::KnownHosts,
            connect_timeout: DEFAULT_CONNECT_TIMEOUT,
        }
    }
}

/// An url's ssh tunnel: the ssh server and its credentials, and the target behind it.
pub struct SshTunnel {
    pub credentials: Arc<SshCredentials>,
    pub target: RemoteEndpointOwned,
    /// `target` is the path of a unix socket on the ssh server.
    pub is_unix_socket: bool,
}

impl SshTunnel {
    /// The tunnel of `url`: `None` for an url with no `->`, an error for one whose parts don't
    /// read. `credentials` replace the ssh agent's, when given: how to sign in, to the server and
    /// as the user the url names, whichever theirs are.
    pub fn try_parse(
        url: &str,
        credentials: Option<&Arc<SshCredentials>>,
    ) -> Option<Result<Self, String>> {
        let parsed = match RemoteEndpointHostString::try_parse(url) {
            Ok(parsed) => parsed,
            Err(err) if url.contains("->") => {
                return Some(Err(format!("Invalid url '{url}': {err}")));
            }
            Err(_) => return None,
        };
        let RemoteEndpointHostString::ViaSsh {
            ssh_remote_host,
            remote_host_behind_ssh,
        } = parsed
        else {
            return None;
        };
        Some(Self::from_parts(
            url,
            &ssh_remote_host,
            &remote_host_behind_ssh,
            credentials,
        ))
    }

    fn from_parts(
        url: &str,
        ssh: &SshRemoteEndpoint<'_>,
        target: &RemoteEndpoint<'_>,
        credentials: Option<&Arc<SshCredentials>>,
    ) -> Result<Self, String> {
        if ssh.get_host().trim().is_empty() {
            return Err(format!("Invalid url '{url}': it names no ssh host"));
        }
        let is_unix_socket = match target.get_scheme() {
            Some(scheme) => scheme.is_unix_socket(),
            None => target.as_str().starts_with(['/', '~']),
        };
        if !is_unix_socket {
            if let Some(scheme) = target.get_scheme() {
                if !scheme.is_ws() && !scheme.is_http() {
                    return Err(format!(
                        "Invalid url '{url}': behind an ssh tunnel only ws:// (or a unix socket) is supported"
                    ));
                }
            }
        }
        // The url names the server and the user; credentials given say only how to sign in.
        let (host, port) = ssh.get_host_port();
        let (ssh_remote_host, ssh_remote_port, ssh_user_name) =
            (host.to_string(), port, ssh.get_user().to_string());
        let credentials = Arc::new(match credentials.map(AsRef::as_ref) {
            None | Some(SshCredentials::SshAgent { .. }) => SshCredentials::SshAgent {
                ssh_remote_host,
                ssh_remote_port,
                ssh_user_name,
            },
            Some(SshCredentials::UserNameAndPassword { password, .. }) => {
                SshCredentials::UserNameAndPassword {
                    ssh_remote_host,
                    ssh_remote_port,
                    ssh_user_name,
                    password: password.clone(),
                }
            }
            Some(SshCredentials::PrivateKey {
                private_key,
                passphrase,
                ..
            }) => SshCredentials::PrivateKey {
                ssh_remote_host,
                ssh_remote_port,
                ssh_user_name,
                private_key: private_key.clone(),
                passphrase: passphrase.clone(),
            },
        });
        Ok(Self {
            credentials,
            target: target.to_owned(),
            is_unix_socket,
        })
    }

    /// The path of the websocket's request: the target's, `/` for a unix socket.
    pub fn http_path_and_query(&self) -> &str {
        if self.is_unix_socket {
            return "/";
        }
        self.target.get_http_path_and_query().unwrap_or("/")
    }

    /// The `host` header of the websocket's request.
    pub fn host_header(&self) -> &str {
        if self.is_unix_socket {
            return "localhost";
        }
        self.target.get_host()
    }

    /// The tunnel's ssh session, its server's key checked as `host_key_check` says. It connects
    /// when its first channel is opened.
    pub fn session(&self, host_key_check: &SshHostKeyCheck) -> TunnelSession {
        TunnelSession(Arc::new(SshSession::new_with_host_key_check(
            self.credentials.clone(),
            host_key_check.clone(),
        )))
    }

    /// The connector that opens the tunnel's channel to its target, in `session`, in
    /// `open_timeout` at most.
    pub fn connector(
        &self,
        session: &TunnelSession,
        open_timeout: Duration,
        debug: bool,
    ) -> SshClientConnector {
        SshClientConnector {
            ssh_session: session.0.clone(),
            target: self.target.clone(),
            is_unix_socket: self.is_unix_socket,
            open_timeout,
            debug,
        }
    }

    /// `ssh:user@host:port->target`, for a log line.
    pub fn describe(&self) -> String {
        let (host, port) = self.credentials.get_host_port();
        format!(
            "ssh:{}@{}:{}->{}",
            self.credentials.get_user_name(),
            host,
            port,
            self.target.as_str()
        )
    }
}

/// The ssh session of a websocket's tunnel: it is closed when this is dropped, as the
/// connection it carries is over.
pub struct TunnelSession(pub Arc<SshSession>);

impl Drop for TunnelSession {
    fn drop(&mut self) {
        let session = self.0.clone();
        // Outside a runtime (it is shutting down) the session goes as its last handle does.
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                session
                    .disconnect("The websocket inside it is over")
                    .await;
            });
        }
    }
}

/// The websocket's connection inside an ssh session: a channel to the tunnel's target.
pub struct SshClientConnector {
    pub ssh_session: Arc<SshSession>,
    pub target: RemoteEndpointOwned,
    pub is_unix_socket: bool,
    /// How long opening the channel may take.
    pub open_timeout: Duration,
    pub debug: bool,
}

#[async_trait::async_trait]
impl MyHttpClientConnector<SshAsyncChannel> for SshClientConnector {
    async fn connect(&self) -> Result<SshAsyncChannel, MyHttpClientError> {
        let channel = if self.is_unix_socket {
            self.ssh_session
                .open_remote_unix_stream(self.target.get_host(), self.open_timeout)
                .await
        } else {
            self.ssh_session
                .open_remote_tcp_stream(
                    self.target.get_host(),
                    self.target.get_port().unwrap_or(WS_DEFAULT_PORT),
                    self.open_timeout,
                )
                .await
        };
        channel.map_err(|err| {
            MyHttpClientError::CanNotConnectToRemoteHost(format!(
                "Can not open an ssh channel to {}. Err: {:?}",
                self.target.as_str(),
                err
            ))
        })
    }

    fn get_remote_endpoint(&self) -> RemoteEndpoint<'_> {
        self.target.to_ref()
    }

    fn is_debug(&self) -> bool {
        self.debug
    }

    fn reunite(read: ReadHalf<SshAsyncChannel>, write: WriteHalf<SshAsyncChannel>) -> SshAsyncChannel {
        read.unsplit(write)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tunnel(url: &str) -> SshTunnel {
        SshTunnel::try_parse(url, None)
            .expect("an ssh url")
            .expect("one that reads")
    }

    #[test]
    fn an_url_with_no_tunnel_is_not_one() {
        assert!(SshTunnel::try_parse("ws://localhost:8080/ws", None).is_none());
        assert!(SshTunnel::try_parse("wss://example.com/stream", None).is_none());
    }

    #[test]
    fn a_host_and_port_behind_the_ssh_server() {
        let t = tunnel("ssh://me@server:2222->ws://127.0.0.1:7000/ws?a=1");
        assert!(!t.is_unix_socket);
        assert_eq!(t.target.get_host(), "127.0.0.1");
        assert_eq!(t.target.get_port(), Some(7000));
        assert_eq!(t.http_path_and_query(), "/ws?a=1");
        assert_eq!(t.host_header(), "127.0.0.1");
        assert_eq!(t.credentials.get_user_name(), "me");
        assert_eq!(t.credentials.get_host_port(), ("server", 2222));
        assert!(matches!(*t.credentials, SshCredentials::SshAgent { .. }));
        assert_eq!(t.describe(), "ssh:me@server:2222->ws://127.0.0.1:7000/ws?a=1");
    }

    #[test]
    fn a_unix_socket_on_the_ssh_server() {
        for url in [
            "ssh://me@server->/var/run/app.sock",
            "ssh://me@server:22->unix:/var/run/app.sock",
            "ssh://me@server:22->unix:///var/run/app.sock",
        ] {
            let t = tunnel(url);
            assert!(t.is_unix_socket, "{url}");
            assert_eq!(t.target.get_host(), "/var/run/app.sock", "{url}");
            assert_eq!(t.http_path_and_query(), "/");
            assert_eq!(t.host_header(), "localhost");
        }
        let home = tunnel("ssh://me@server->~/.app/app.sock");
        assert!(home.is_unix_socket);
        assert_eq!(home.target.get_host(), "~/.app/app.sock");
        assert_eq!(home.credentials.get_host_port(), ("server", 22));
    }

    #[test]
    fn credentials_given_replace_the_agents_for_the_server_the_url_names() {
        let given = Arc::new(SshCredentials::UserNameAndPassword {
            ssh_remote_host: "server".into(),
            ssh_remote_port: 22,
            ssh_user_name: "me".into(),
            password: "secret".into(),
        });
        let t = SshTunnel::try_parse("ssh://me@server->/run/app.sock", Some(&given))
            .unwrap()
            .unwrap();
        assert!(matches!(
            t.credentials.as_ref(),
            SshCredentials::UserNameAndPassword { password, .. } if password == "secret"
        ));
        // One set of credentials for every server an url names: a client whose urls take turns.
        let key = Arc::new(SshCredentials::PrivateKey {
            ssh_remote_host: "server".into(),
            ssh_remote_port: 22,
            ssh_user_name: "me".into(),
            private_key: "KEY".into(),
            passphrase: Some("words".into()),
        });
        let t = SshTunnel::try_parse("ssh://you@home.example:2222->/run/app.sock", Some(&key))
            .unwrap()
            .unwrap();
        assert_eq!(t.credentials.get_host_port(), ("home.example", 2222));
        assert_eq!(t.credentials.get_user_name(), "you");
        assert!(matches!(
            t.credentials.as_ref(),
            SshCredentials::PrivateKey { private_key, passphrase: Some(p), .. }
                if private_key == "KEY" && p == "words"
        ));
    }

    #[test]
    fn the_server_key_is_checked_against_known_hosts_unless_told_otherwise() {
        assert!(matches!(
            SshTunnelSettings::default().host_key_check,
            SshHostKeyCheck::KnownHosts
        ));
        assert!(SshTunnelSettings::default().credentials.is_none());
        assert_eq!(
            SshTunnelSettings::default().connect_timeout,
            Duration::from_secs(30)
        );
    }

    #[test]
    fn a_tunnel_that_does_not_read_says_why() {
        let Some(Err(why)) = SshTunnel::try_parse("ssh://me@server:22x->ws://127.0.0.1:7000", None)
        else {
            panic!("refused");
        };
        assert!(why.contains("Invalid url"), "{why}");
        let Some(Err(why)) = SshTunnel::try_parse("ssh://me@->ws://127.0.0.1:7000", None) else {
            panic!("refused");
        };
        assert!(why.contains("no ssh host"), "{why}");
        let Some(Err(why)) = SshTunnel::try_parse("ssh://me@server->wss://example.com/ws", None)
        else {
            panic!("refused");
        };
        assert!(why.contains("only ws://"), "{why}");
    }
}
