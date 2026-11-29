//! SE774: a namespace on the storage engine never gets MariaDB's compound
//! statement (`BEGIN NOT ATOMIC ... END`), which the engine can't parse.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use sprig_kv::{SqlError, SqlRunner};
use sprig_proto_redis::{Command, Frame};

use super::{Auth, Login, Session};
use crate::env::{Config, Env};

/// Records every statement; answers no rows and one affected row.
struct Recorder {
    on_engine: bool,
    seen: Arc<Mutex<Vec<String>>>,
}

#[async_trait]
impl SqlRunner for Recorder {
    async fn query(&mut self, sql: &str) -> Result<Vec<sprig_kv::sql::Row>, SqlError> {
        self.seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(sql.to_owned());
        Ok(Vec::new())
    }

    async fn exec(&mut self, sql: &str) -> Result<u64, SqlError> {
        self.seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(sql.to_owned());
        Ok(1)
    }

    fn engine_placed(&self, _database: &str) -> bool {
        self.on_engine
    }
}

struct NoAuth;

#[async_trait]
impl Auth for NoAuth {
    async fn login(&self, _u: Option<&[u8]>, _p: &[u8]) -> Result<Login, Frame> {
        Err(Frame::err("no"))
    }
}

/// The statements one `HSET` sends on a namespace placed as `on_engine` says.
async fn hset_statements(on_engine: bool) -> Vec<String> {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let login = Login {
        sql: Box::new(Recorder {
            on_engine,
            seen: Arc::clone(&seen),
        }),
        scope: "t1".into(),
        user: "u".into(),
    };
    let env = Arc::new(Env::new(Config::default(), "test"));
    let mut s = Session::with_login(
        env,
        Arc::new(NoAuth),
        login,
        sprig_kv::Namespace::redis("ops", 0),
    );
    let cmd = [
        Bytes::from_static(b"HSET"),
        Bytes::from_static(b"h"),
        Bytes::from_static(b"f"),
        Bytes::from_static(b"v"),
    ];
    let _ = s.handle(Command::from_parts(cmd.iter())).await;
    s.close().await;
    seen.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone()
}

#[tokio::test]
async fn a_namespace_on_the_engine_gets_no_compound_statement() {
    let compound = |v: &[String]| v.iter().any(|q| q.contains("BEGIN NOT ATOMIC"));
    // Before SE774 the engine case sent the guarded batch too (39960).
    let engine = hset_statements(true).await;
    assert!(!engine.is_empty(), "the statement path ran");
    assert!(!compound(&engine), "{engine:?}");
    // A MariaDB-placed namespace keeps its one-packet batch.
    let maria = hset_statements(false).await;
    assert!(compound(&maria), "{maria:?}");
}
