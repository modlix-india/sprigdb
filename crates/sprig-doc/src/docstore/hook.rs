//! The write hook: code the front end binds to a collection's writes
//! (SprigDB's `CREATE VALIDATION v ON <collection>`), checked by the store
//! on every document it is about to insert or replace.
//!
//! ```text
//! insert_doc / replace_doc of collection c, new document d (old o):
//!   1 the hook's validations of c, on d (and o): the first refusal is the
//!     write's error (121 with the validation's message, or the code's own
//!     error), and the write doesn't happen
//!   2 the collection's own validator (crate::validate)
//!   3 row-level security's WITH CHECK (guard::check)
//!   4 the document, its index entries
//! ```
//!
//! Every writer meets it, since every document write goes through these
//! two functions: `insert`, `update` (with upserts and replacements),
//! `findAndModify`, the write commands of `bulkWrite`, `$merge` and `$out`
//! from the MongoDB port, and SQL's `INSERT`, `REPLACE` and `UPDATE` of a
//! collection read as a table. Deletes aren't checked.
//! `bypassDocumentValidation` doesn't skip it: it bypasses only the
//! collection's own validator.

use std::fmt::Debug;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use bson::Document;
use sprig_proto_mongo::errors::MongoError;

use super::{Coll, DocStore};

/// What a hook's check returns.
pub type Checked<'a> = Pin<Box<dyn Future<Output = Result<(), MongoError>> + Send + 'a>>;

/// The node's write hook.
pub trait WriteHook: Send + Sync + Debug {
    /// Checks document `new` about to be written to `c`: an update or a
    /// replacement of `old`, or an insert (`old` is `None`).
    ///
    /// # Errors
    /// The refusal (121 with the validation's message), or the code's own
    /// error.
    fn check<'a>(
        &'a self,
        c: &'a Coll,
        old: Option<&'a Document>,
        new: &'a Document,
    ) -> Checked<'a>;
}

impl DocStore {
    /// Installs the node's write hook (once; later calls are ignored).
    pub fn set_write_hook(&self, h: Arc<dyn WriteHook>) {
        let _ = self.hook.set(h);
    }

    /// Runs the write hook on `new` (see the module docs).
    pub(super) async fn hook_check(
        &self,
        c: &Coll,
        old: Option<&Document>,
        new: &Document,
    ) -> Result<(), MongoError> {
        match self.hook.get() {
            Some(h) => h.check(c, old, new).await,
            None => Ok(()),
        }
    }
}
