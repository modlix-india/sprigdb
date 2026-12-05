//! The Admin API's views of a tenant's spaces and of its sinks' dead
//! letters (`sprigctl space list|show`, `sprigctl sink dead-letters`), over
//! the tenant's catalog records (P3 slice 22; they read the MariaDB catalog
//! schema before).
//!
//! ```text
//! GET  /admin/v1/tenants/{name}/spaces                                  spaces, shares (and dropped ones not
//!                                                                       yet cleaned up), inheritable objects
//! GET  /admin/v1/tenants/{name}/sinks/{sink}/dead-letters?limit=        oldest first
//! POST /admin/v1/tenants/{name}/sinks/{sink}/dead-letters:replay   {"ids": [..], "all": bool}
//! POST /admin/v1/tenants/{name}/sinks/{sink}/dead-letters:discard  {"ids": [..], "all": bool}
//! ```
//!
//! `{sink}` is `db.sink` or a sink name unique in the tenant. A replay marks
//! the dead letters `replaying`: the sink's task delivers them again with
//! their original idempotency keys. A change names `ids`, or `all` for
//! every dead letter still `dead`.

use std::collections::{BTreeMap, HashMap};

use serde::Deserialize;
use serde_json::{Value, json};
use sprig_catalog::store::ObjectState;
use sprig_catalog::store::rec::CoreRecords;
use sprig_common::ids::DbId;
use sprig_common::{Result, SprigCode, SprigError};
use sprig_inherit::model::ShareTarget;
use sprig_inherit::store::ObjectNames;
use sprig_inherit::{InheritStore, ROOT_SPACE, SpaceId};
use sprig_sinks::model::SinkId;
use sprig_sinks::store::SinksStore;

use super::AdminService;

/// The longest page of dead letters.
const MAX_DEAD: u32 = 1000;

/// A sink dead-letter change's body.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SinkDeadChange {
    /// The dead letters to change.
    #[serde(default)]
    pub ids: Vec<u64>,
    /// Every dead letter still `dead` (`ids` must then be empty).
    #[serde(default)]
    pub all: bool,
}

/// `GET .../dead-letters`' query.
#[derive(Debug, Default, Deserialize)]
pub struct SinkDeadQuery {
    /// At most this many (100).
    pub limit: Option<String>,
}

impl AdminService {
    /// `sprigctl space list|show`: the tenant's spaces (the root first,
    /// then by id), its shares and its inheritable objects.
    ///
    /// # Errors
    /// An unknown tenant; the catalog records'.
    pub async fn spaces(&self, tenant: &str) -> Result<Value> {
        let (records, t) = self.logic_tenant(tenant).await?;
        let mut tx = records.begin(t).await?;
        let read = async {
            let ids = InheritStore::object_ids(&mut *tx).await?;
            let rows = CoreRecords::objects_by_ids(&mut *tx, &ids).await?;
            let names: ObjectNames = rows
                .into_iter()
                .filter(|o| o.state != ObjectState::Dropped)
                .map(|o| (o.object_id, (o.db_id, o.name)))
                .collect();
            let st = InheritStore::load(&mut *tx, &names).await?;
            let mut dbs: HashMap<DbId, String> = HashMap::new();
            for (db, _) in names.values() {
                if !dbs.contains_key(db)
                    && let Some(d) = CoreRecords::database(&mut *tx, *db).await?
                {
                    dbs.insert(*db, d.name);
                }
            }
            Ok::<_, SprigError>((st, names, dbs))
        }
        .await;
        let _ = tx.rollback().await;
        let (st, names, dbs) = read?;
        let space_name = |id: SpaceId| {
            st.space(id, tenant)
                .map_or_else(|| id.to_string(), |s| s.name)
        };
        let object_name = |id| {
            names.get(&id).map_or_else(
                || id.to_string(),
                |(db, table)| format!("{}.{table}", dbs.get(db).map_or("?", String::as_str)),
            )
        };
        let mut spaces: BTreeMap<u64, Value> = BTreeMap::new();
        if let Some(root) = st.space(ROOT_SPACE, tenant) {
            spaces.insert(
                root.id.0,
                json!({"space_id": root.id.0, "name": root.name, "parent": null,
                       "parent_name": null, "depth": root.depth}),
            );
        }
        for s in st.spaces() {
            spaces.insert(
                s.id.0,
                json!({"space_id": s.id.0, "name": s.name, "parent": s.parent.map(|p| p.0),
                       "parent_name": s.parent.map(space_name), "depth": s.depth}),
            );
        }
        let shares: Vec<Value> = st
            .shares()
            .map(|s| {
                json!({
                    "share": s.name, "share_id": s.id, "object": object_name(s.object_id),
                    "from": space_name(s.from),
                    "to": match s.to {
                        ShareTarget::Space(t) => space_name(t),
                        ShareTarget::Tenant(t) => format!("tenant {t}"),
                        ShareTarget::AllChildren => "ALL CHILDREN".into(),
                    },
                    "filter": s.filter, "take": s.take, "columns": s.columns,
                    "reshare": s.reshare, "mode": s.mode.as_str(), "version": s.version,
                })
            })
            .collect();
        // Dropped shares whose cleanup in the children isn't recorded done
        // yet (`dropping` rows; a gateway sweeps them, SE1883).
        let dropping: Vec<Value> = st
            .dropping()
            .map(|s| json!({"share": s.name, "share_id": s.id, "object": object_name(s.object_id)}))
            .collect();
        let objects: Vec<Value> = st
            .objects()
            .map(|o| {
                json!({"object_id": o.object_id.0, "object": object_name(o.object_id),
                       "key": o.key, "columns": o.columns, "version": o.version})
            })
            .collect();
        Ok(json!({
            "tenant": tenant,
            "spaces": spaces.into_values().collect::<Vec<_>>(),
            "shares": shares,
            "dropping": dropping,
            "objects": objects,
        }))
    }

    /// The store and the id of sink `sink` (`db.sink`, or a name unique in
    /// the tenant).
    async fn sink_of(&self, tenant: &str, sink: &str) -> Result<(SinksStore, SinkId)> {
        let (records, t) = self.logic_tenant(tenant).await?;
        let store = SinksStore::new(records.clone(), t);
        let (db, name) = match sink.rsplit_once('.') {
            Some((d, n)) => (Some(d), n),
            None => (None, sink),
        };
        let not_found = || SprigError::new(SprigCode::SinkNotFound, format!("no sink {sink}"));
        let mut ids = store.ids_named(name).await?;
        if let Some(db) = db
            && !ids.is_empty()
        {
            let mut tx = records.begin(t).await?;
            let mut kept = Vec::new();
            for id in ids {
                let Some(def) = store.sink(id).await? else {
                    continue;
                };
                let d = CoreRecords::database(&mut *tx, DbId(def.db_id)).await;
                if d?.is_some_and(|d| d.name.eq_ignore_ascii_case(db)) {
                    kept.push(id);
                }
            }
            let _ = tx.rollback().await;
            ids = kept;
        }
        match ids.as_slice() {
            [id] => Ok((store, *id)),
            [] => Err(not_found()),
            _ => Err(super::invalid(format!(
                "several sinks are named {name}: name it as db.sink"
            ))),
        }
    }

    /// `sprigctl sink dead-letters list`: oldest first.
    ///
    /// # Errors
    /// 39210 for an unknown sink; an unknown tenant; the catalog records'.
    pub async fn sink_dead_letters(&self, tenant: &str, sink: &str, limit: u32) -> Result<Value> {
        let (store, id) = self.sink_of(tenant, sink).await?;
        let rows = store.dead_letters(id, limit.clamp(1, MAX_DEAD)).await?;
        Ok(Value::Array(
            rows.into_iter()
                .map(|r| {
                    json!({"id": r.id, "key": r.idem_key, "reason": r.reason, "class": r.class,
                           "attempts": r.attempts, "state": r.state, "at": r.created_at})
                })
                .collect(),
        ))
    }

    /// `sprigctl sink dead-letters replay|discard`: marks dead letters
    /// `replaying` (the sink's task delivers them again) or `discarded`.
    ///
    /// # Errors
    /// 39792 for a change naming neither ids nor `all`, or both; 39200 for
    /// an unknown sink; an unknown tenant; the catalog records'.
    pub async fn sink_dead_change(
        &self,
        tenant: &str,
        sink: &str,
        replay: bool,
        c: &SinkDeadChange,
    ) -> Result<Value> {
        if c.ids.is_empty() != c.all {
            return Err(super::invalid(
                "name the dead letters' ids, or all".to_owned(),
            ));
        }
        let (store, id) = self.sink_of(tenant, sink).await?;
        let state = if replay { "replaying" } else { "discarded" };
        let n = store.mark_dead(id, &c.ids, state).await?;
        Ok(json!({"marked": n, "state": state}))
    }
}
