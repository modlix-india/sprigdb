//! Logins on the native listener: the same accounts, verifiers and checks
//! as every other port.
//!
//! ```text
//! SCRAM-SHA-256  AuthStart{login, client-first} -> AuthChallenge{server-first}
//!                AuthResponse{client-final}     -> AuthOk{server-final} | Error
//!                the account's stored SCRAM-SHA-256 verifier (a decoy for an
//!                unknown account, so the exchange fails only at the proof);
//!                allowed without TLS: the password never crosses the wire
//! BEARER         AuthStart{login = tenant[.user], token} -> AuthOk | Error
//!                an API key or an issuer's token, checked as on 8080/8443;
//!                offered over TLS or from a loopback address only
//! EXTERNAL       AuthStart{login (or the certificate's CN)} -> AuthOk | Error
//!                a verified client certificate, for an account that asks
//!                for one (REQUIRE X509, SUBJECT, ISSUER)
//! ```
//!
//! Every login runs the login service's policy order: host patterns, account
//! states and lock-outs, failed-login throttling, `REQUIRE SSL/X509`, and
//! residency (SCRAM and EXTERNAL can't be handed to another DC: 39301,
//! 39302).

use std::net::SocketAddr;
use std::sync::Arc;

use async_trait::async_trait;
use sprig_auth::mysql::{LoginRequest, MysqlLogin};
use sprig_auth::{LoginService, ScramKind};
use sprig_common::{Result, SprigError};
use sprig_proto_mongo::scram::Credential;
use sprig_proto_mysql::Persona;
use sprig_proto_mysql::auth::{AuthPath, AuthVerdict, LoginFlow, Outcome};

use crate::frontend::TlsInfo;
use crate::http::auth::{HttpAuthenticator, HttpCredentials};
use crate::session::Principal;

/// SCRAM-SHA-256.
pub const SCRAM_SHA_256: &str = "SCRAM-SHA-256";
/// An API key or an issuer's token.
pub const BEARER: &str = "BEARER";
/// The TLS client certificate.
pub const EXTERNAL: &str = "EXTERNAL";

/// What a login knows about its connection.
#[derive(Debug, Clone)]
pub struct ConnFacts {
    /// The client address, after the PROXY header.
    pub peer: SocketAddr,
    /// TLS of the connection, if any.
    pub tls: Option<TlsInfo>,
}

impl ConnFacts {
    /// The login mechanisms offered on this connection.
    #[must_use]
    pub fn mechanisms(&self) -> Vec<&'static str> {
        let mut m = vec![SCRAM_SHA_256];
        if self.tls.is_some() || self.peer.ip().is_loopback() {
            m.push(BEARER);
        }
        if self.tls.as_ref().is_some_and(|t| t.client_cert) {
            m.push(EXTERNAL);
        }
        m
    }

    fn request(&self, login: &str) -> LoginRequest {
        LoginRequest {
            persona: Persona::MySql84,
            login_name: login.as_bytes().to_vec(),
            sni: self.tls.as_ref().and_then(|t| t.sni.clone()),
            client_ip: self.peer.ip(),
            tls: self.tls.is_some(),
            client_cert: self.tls.as_ref().is_some_and(|t| t.client_cert),
            client_dn: self.tls.as_ref().and_then(|t| t.client_dn.clone()),
            can_handle_expired_password: false,
        }
    }
}

/// A SCRAM login between its first and last message.
#[async_trait]
pub trait ScramLogin: Send {
    /// The verifier the exchange runs against (a decoy when the account
    /// can't log in this way).
    fn credential(&self) -> Credential;

    /// The login's decision, `verified` saying whether the client's proof
    /// matched.
    ///
    /// # Errors
    /// The refusal: 1045 and the policy's other errors.
    async fn finish(self: Box<Self>, verified: bool) -> Result<Principal>;
}

/// Decides who logs in on the native listener.
#[async_trait]
pub trait NativeAuth: Send + Sync + 'static {
    /// Starts a SCRAM-SHA-256 login of `login` (`tenant.user`, or `user`
    /// when the server name names the tenant).
    async fn scram(&self, c: &ConnFacts, login: &str) -> Box<dyn ScramLogin>;

    /// A BEARER login: `token` for `tenant` (`None`: the token or the
    /// server name names it).
    ///
    /// # Errors
    /// 1045 for a bad token, and the policy's other errors.
    async fn bearer(&self, c: &ConnFacts, tenant: Option<&str>, token: &str) -> Result<Principal>;

    /// An EXTERNAL login of `login` with the connection's verified client
    /// certificate.
    ///
    /// # Errors
    /// 1045 unless the account asks for a certificate that the connection's
    /// satisfies, and the policy's other errors.
    async fn external(&self, c: &ConnFacts, login: &str) -> Result<Principal>;

    /// The tenant (its id) the login name `login` names, for the hand-off
    /// to the node serving it; `None` when unknown (the login decides).
    async fn tenant_of(&self, _c: &ConnFacts, _login: &str) -> Option<u64> {
        None
    }
}

/// 1045, as a refused login answers on 3306.
pub(super) fn access_denied(login: &str) -> SprigError {
    SprigError::standard(1045, *b"28000", format!("Access denied for user '{login}'"))
}

fn refused(p: &sprig_proto_mysql::ErrPacket) -> SprigError {
    SprigError::standard(p.code, p.sqlstate, p.message.clone())
}

/// The last common name of a certificate subject (`/O=Acme/CN=acme.alice`).
pub(super) fn common_name(subject: &str) -> Option<String> {
    subject
        .split('/')
        .rev()
        .find_map(|p| p.strip_prefix("CN="))
        .filter(|cn| !cn.is_empty())
        .map(str::to_owned)
}

/// [`NativeAuth`] over the gateway's login service (SCRAM, EXTERNAL) and
/// the HTTP authentication (BEARER).
pub struct GatewayAuth {
    svc: Arc<LoginService>,
    http: Arc<dyn HttpAuthenticator>,
    decoy_secret: [u8; 32],
}

impl std::fmt::Debug for GatewayAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatewayAuth").finish_non_exhaustive()
    }
}

impl GatewayAuth {
    /// Logins checked by `svc`; bearer tokens by `http`.
    #[must_use]
    pub fn new(svc: Arc<LoginService>, http: Arc<dyn HttpAuthenticator>) -> Self {
        let mut decoy_secret = [0u8; 32];
        let _ = getrandom::fill(&mut decoy_secret);
        Self {
            svc,
            http,
            decoy_secret,
        }
    }

    fn decoy(&self, c: &ConnFacts, login: &str) -> Credential {
        let seed = format!(
            "{}/{login}",
            c.tls.as_ref().and_then(|t| t.sni.as_deref()).unwrap_or("")
        );
        Credential::decoy(
            &self.decoy_secret,
            &seed,
            sprig_auth::scram::DEFAULT_SCRAM_ITERATIONS,
        )
    }
}

/// A SCRAM login refused before the exchange (residency); the exchange
/// still runs against a decoy.
struct Refused {
    decoy: Credential,
    error: SprigError,
}

#[async_trait]
impl ScramLogin for Refused {
    fn credential(&self) -> Credential {
        self.decoy.clone()
    }

    async fn finish(self: Box<Self>, _verified: bool) -> Result<Principal> {
        Err(self.error)
    }
}

/// A SCRAM login the login service decides.
struct Pending {
    login: MysqlLogin,
    credential: Credential,
    real: bool,
    admitted: bool,
    name: String,
}

#[async_trait]
impl ScramLogin for Pending {
    fn credential(&self) -> Credential {
        self.credential.clone()
    }

    async fn finish(self: Box<Self>, verified: bool) -> Result<Principal> {
        let Pending {
            mut login,
            real,
            admitted,
            name,
            ..
        } = *self;
        let outcome = if verified && real && admitted {
            Outcome::Verified
        } else {
            Outcome::WrongCredentials
        };
        login.proof_presented();
        decide(&mut login, outcome, &name).await
    }
}

async fn decide(login: &mut MysqlLogin, outcome: Outcome, name: &str) -> Result<Principal> {
    match login.decide(outcome, AuthPath::Full).await {
        AuthVerdict::Accept => match login.principal() {
            Some(p) if p.tenant.is_some() => Ok(p.clone()),
            _ => Err(access_denied(name)),
        },
        AuthVerdict::Refuse(p) => Err(refused(&p)),
    }
}

#[async_trait]
impl NativeAuth for GatewayAuth {
    async fn scram(&self, c: &ConnFacts, login: &str) -> Box<dyn ScramLogin> {
        let admitted = self.svc.admit(c.peer.ip()).is_ok();
        let req = c.request(login);
        if let Some(error) = self.svc.local_only(&req, SCRAM_SHA_256).await {
            return Box::new(Refused {
                decoy: self.decoy(c, login),
                error,
            });
        }
        let started = self.svc.start_native(req).await;
        let real = started
            .scram_credential(ScramKind::Sha256)
            .filter(|_| admitted)
            .map(|(v, sec)| Credential {
                salt: v.salt().to_vec(),
                iterations: v.iterations(),
                stored_key: v.stored_key().to_vec(),
                server_key: v.server_key().to_vec(),
                secondary: sec.map(|s| (s.stored_key().to_vec(), s.server_key().to_vec())),
            });
        Box::new(Pending {
            credential: real.clone().unwrap_or_else(|| self.decoy(c, login)),
            real: real.is_some(),
            login: started,
            admitted,
            name: login.to_owned(),
        })
    }

    async fn bearer(&self, c: &ConnFacts, tenant: Option<&str>, token: &str) -> Result<Principal> {
        let creds = HttpCredentials {
            authorization: Some(format!("Bearer {token}")),
            tenant_header: tenant.map(str::to_owned),
            host: None,
            sni: c.tls.as_ref().and_then(|t| t.sni.clone()),
            client_ip: c.peer.ip(),
            tls: c.tls.is_some(),
            client_cert: c.tls.as_ref().is_some_and(|t| t.client_cert),
            client_dn: c.tls.as_ref().and_then(|t| t.client_dn.clone()),
        };
        self.http.authenticate(&creds).await
    }

    async fn external(&self, c: &ConnFacts, login: &str) -> Result<Principal> {
        self.svc.admit(c.peer.ip())?;
        let req = c.request(login);
        if let Some(e) = self.svc.local_only(&req, EXTERNAL).await {
            return Err(e);
        }
        let mut started = self.svc.start_native(req).await;
        let outcome = if started.certificate_account() {
            Outcome::Verified
        } else {
            Outcome::WrongCredentials
        };
        decide(&mut started, outcome, login).await
    }

    async fn tenant_of(&self, c: &ConnFacts, login: &str) -> Option<u64> {
        let sni = c.tls.as_ref().and_then(|t| t.sni.as_deref());
        self.svc
            .tenant_of(
                login,
                sni,
                sprig_auth::mysql::max_user_len(Persona::MySql84),
            )
            .await
            .map(|t| t.0)
    }
}
