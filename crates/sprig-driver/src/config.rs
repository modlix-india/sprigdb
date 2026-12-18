//! How to reach and log in to a SprigDB native listener.

use std::path::PathBuf;
use std::time::Duration;

use sprig_proto_native::frame::Compression;

/// TLS to the listener.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Tls {
    /// TLS from the first byte, with ALPN `sprig/1`: the listener's default
    /// (`listener.native.tls = required`).
    Required {
        /// The name the server's certificate must carry; the host by default.
        server_name: Option<String>,
        /// More CAs (PEM) to trust, beside the platform's.
        ca_file: Option<PathBuf>,
        /// A client certificate and its key (PEM), for `EXTERNAL` logins and
        /// accounts created `REQUIRE X509`.
        client_cert: Option<(PathBuf, PathBuf)>,
    },
    /// Plain TCP, for a listener with `listener.native.tls = off`.
    Off,
}

impl Default for Tls {
    fn default() -> Self {
        Self::Required {
            server_name: None,
            ca_file: None,
            client_cert: None,
        }
    }
}

/// Who logs in.
#[derive(Clone, PartialEq, Eq)]
pub enum Login {
    /// SCRAM-SHA-256: the account's password, which never crosses the wire.
    /// `user` is `tenant.user`, or `user` when the server name names the
    /// tenant.
    Password {
        /// The login name.
        user: String,
        /// The password.
        password: String,
    },
    /// An API key or an identity provider's token (`BEARER`), offered over
    /// TLS or from a loopback address.
    Token {
        /// The tenant (`tenant` or `tenant.user`); empty when the token or the
        /// server name names it.
        login: String,
        /// The key or token.
        token: String,
    },
    /// The TLS client certificate (`EXTERNAL`): `login` names the account,
    /// or is empty for the certificate's common name.
    Certificate {
        /// The login name, or empty.
        login: String,
    },
}

impl std::fmt::Debug for Login {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Password { user, .. } => f
                .debug_struct("Password")
                .field("user", user)
                .finish_non_exhaustive(),
            Self::Token { login, .. } => f
                .debug_struct("Token")
                .field("login", login)
                .finish_non_exhaustive(),
            Self::Certificate { login } => {
                f.debug_struct("Certificate").field("login", login).finish()
            }
        }
    }
}

/// A connection's settings.
#[derive(Debug, Clone)]
pub struct Config {
    /// `host:port` of the native listener (port 54726 by default), or
    /// several separated by commas (seed addresses): a connection logs in
    /// through the first that answers, in order. A DNS name that resolves
    /// to several addresses is tried address by address.
    pub addr: String,
    /// TLS; required by default.
    pub tls: Tls,
    /// The login.
    pub login: Login,
    /// Body codecs to offer, in order; the server picks the first it allows.
    pub compression: Vec<Compression>,
    /// The application's name: the connection attribute `application`,
    /// which `performance_schema.session_connect_attrs` lists with the
    /// driver's name and version.
    pub application: Option<String>,
    /// How long connecting and logging in may take.
    pub connect_timeout: Duration,
    /// More connection attributes, sent in `Hello` beside `application`
    /// (`sprig_read_from = follower` makes the connection's sessions read
    /// from copies, as on 3306).
    pub attributes: Vec<(String, String)>,
    /// How long a socket may stay silent while a request waits for its
    /// answer: after half of it the driver sends a `Ping` (the server
    /// answers one even while a statement runs), and after all of it the
    /// socket is closed as unanswered, so a frozen or cut-off node fails the
    /// waiting requests instead of leaving them to the kernel's TCP timeout.
    /// A socket with nothing waiting sends nothing. `Duration::ZERO` turns
    /// the check off. 2 s by default.
    pub liveness_timeout: Duration,
}

/// The native listener's default port.
pub const DEFAULT_PORT: u16 = 54726;

/// [`Config::liveness_timeout`]'s default.
pub const DEFAULT_LIVENESS_TIMEOUT: Duration = Duration::from_secs(2);

impl Config {
    /// A connection to `addr` (`host` or `host:port`, or several separated
    /// by commas) logging in with `login`, with TLS required, lz4 then zstd
    /// offered, a 10 s connect timeout and a 2 s liveness timeout.
    #[must_use]
    pub fn new(addr: &str, login: Login) -> Self {
        let addr = addr
            .split(',')
            .map(str::trim)
            .filter(|a| !a.is_empty())
            .map(with_port)
            .collect::<Vec<_>>()
            .join(",");
        Self {
            addr,
            tls: Tls::default(),
            login,
            compression: vec![Compression::Lz4, Compression::Zstd],
            application: None,
            connect_timeout: Duration::from_secs(10),
            attributes: Vec::new(),
            liveness_timeout: DEFAULT_LIVENESS_TIMEOUT,
        }
    }

    /// The seed addresses `addr` names, in order.
    #[must_use]
    pub fn seeds(&self) -> Vec<String> {
        self.addr
            .split(',')
            .map(str::trim)
            .filter(|a| !a.is_empty())
            .map(with_port)
            .collect()
    }
}

/// `addr` with the default port when it names none.
fn with_port(addr: &str) -> String {
    if addr
        .rsplit_once(':')
        .is_some_and(|(_, p)| p.parse::<u16>().is_ok())
        && !addr.ends_with(']')
    {
        addr.to_owned()
    } else {
        format!("{addr}:{DEFAULT_PORT}")
    }
}

/// The host part of `addr` (one `host:port`), without brackets.
pub(crate) fn host_of(addr: &str) -> &str {
    let h = addr.rsplit_once(':').map_or(addr, |(h, _)| h);
    h.trim_start_matches('[').trim_end_matches(']')
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pw() -> Login {
        Login::Password {
            user: "acme.ann".into(),
            password: "secret".into(),
        }
    }

    #[test]
    fn the_port_defaults_to_54726() {
        assert_eq!(
            Config::new("db.example.com", pw()).addr,
            "db.example.com:54726"
        );
        assert_eq!(
            Config::new("db.example.com:6000", pw()).addr,
            "db.example.com:6000"
        );
        assert_eq!(host_of(&Config::new("[::1]:6000", pw()).addr), "::1");
        assert_eq!(host_of(&Config::new("10.0.0.1", pw()).addr), "10.0.0.1");
    }

    #[test]
    fn several_seed_addresses_each_get_the_default_port() {
        let c = Config::new("a.example.com, b.example.com:6000,,[::1]", pw());
        assert_eq!(c.addr, "a.example.com:54726,b.example.com:6000,[::1]:54726");
        assert_eq!(
            c.seeds(),
            ["a.example.com:54726", "b.example.com:6000", "[::1]:54726"]
        );
        assert_eq!(Config::new("db", pw()).seeds(), ["db:54726"]);
    }

    #[test]
    fn the_password_stays_out_of_debug() {
        let s = format!("{:?}", pw());
        assert!(s.contains("acme.ann") && !s.contains("secret"), "{s}");
    }
}
