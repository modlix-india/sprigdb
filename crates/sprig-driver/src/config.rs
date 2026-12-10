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
    /// `host:port` of the native listener (port 54726 by default).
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
}

/// The native listener's default port.
pub const DEFAULT_PORT: u16 = 54726;

impl Config {
    /// A connection to `addr` (`host` or `host:port`) logging in with
    /// `login`, with TLS required, lz4 then zstd offered, and a 10 s
    /// connect timeout.
    #[must_use]
    pub fn new(addr: &str, login: Login) -> Self {
        let addr = if addr
            .rsplit_once(':')
            .is_some_and(|(_, p)| p.parse::<u16>().is_ok())
            && !addr.ends_with(']')
        {
            addr.to_owned()
        } else {
            format!("{addr}:{DEFAULT_PORT}")
        };
        Self {
            addr,
            tls: Tls::default(),
            login,
            compression: vec![Compression::Lz4, Compression::Zstd],
            application: None,
            connect_timeout: Duration::from_secs(10),
        }
    }

    /// The host part of `addr`, without brackets.
    pub(crate) fn host(&self) -> &str {
        let h = self
            .addr
            .rsplit_once(':')
            .map_or(self.addr.as_str(), |(h, _)| h);
        h.trim_start_matches('[').trim_end_matches(']')
    }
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
        assert_eq!(Config::new("[::1]:6000", pw()).host(), "::1");
        assert_eq!(Config::new("10.0.0.1", pw()).host(), "10.0.0.1");
    }

    #[test]
    fn the_password_stays_out_of_debug() {
        let s = format!("{:?}", pw());
        assert!(s.contains("acme.ann") && !s.contains("secret"), "{s}");
    }
}
