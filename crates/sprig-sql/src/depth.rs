//! How deep a statement's expression trees can be, read from its text
//! before anything parses it.
//!
//! The SQL parser builds operator chains (`1 + 1 + ...`, `a OR b OR ...`,
//! `UNION` chains) in a loop, so its recursion limit doesn't bound them: a
//! chain of n operators is a tree n levels deep. The walkers after it (the
//! privilege check, name resolution, the planner, the expression compiler,
//! dropping the tree) recurse once per level, and a release build's worker
//! stack (8 MiB then, 32 MiB now) overflowed at a few thousand levels,
//! aborting the gateway.
//!
//! [`check`] bounds that depth from the tokens: per level of parentheses it
//! counts the operators since the last separator (`,`, or a clause keyword
//! such as `FROM`, `WHERE`, `VALUES`), and the sum over the open levels,
//! plus the levels themselves, is an upper bound of any tree's depth. String
//! literals, quoted names and comments are skipped (executable comments,
//! `/*! ... */`, are read as code). Long lists stay cheap: their items are
//! separated by commas.

/// Most operators a statement's chains may stack along one path.
pub const MAX_CHAIN: usize = 2000;

/// Keywords that end an expression (a new list item or clause begins).
const SEPARATORS: &[&str] = &[
    "SELECT",
    "FROM",
    "WHERE",
    "GROUP",
    "HAVING",
    "ORDER",
    "LIMIT",
    "OFFSET",
    "VALUES",
    "VALUE",
    "SET",
    "ON",
    "USING",
    "JOIN",
    "WHEN",
    "THEN",
    "ELSE",
    "END",
    "CASE",
    "RETURNING",
    "INTO",
    "AS",
    "BY",
    "WINDOW",
    "PARTITION",
    "DO",
    "UPDATE",
    "DELETE",
    "INSERT",
    "REPLACE",
    "CALL",
    "WITH",
    "RETURN",
    "DECLARE",
    "BEGIN",
    "IF",
    "ELSEIF",
    "WHILE",
    "REPEAT",
    "UNTIL",
    "LOOP",
];

/// Keywords that join whole conditions: the loosest operators.
const LOGICAL: &[&str] = &["AND", "OR", "XOR"];

/// Keywords that join queries: a chain across clauses (`... FROM t UNION
/// SELECT ...`), ended only by `,`, `;` or the level's `)`.
const SET_OPS: &[&str] = &["UNION", "EXCEPT", "INTERSECT", "MINUS"];

/// Other keywords that are operators.
const OPERATORS: &[&str] = &[
    "NOT", "DIV", "MOD", "IS", "LIKE", "RLIKE", "REGEXP", "BETWEEN", "IN", "COLLATE", "ESCAPE",
    "SOUNDS",
];

/// What one level of parentheses has seen since its last separator.
#[derive(Default, Clone, Copy)]
struct Level {
    /// `UNION`/`EXCEPT`/`INTERSECT` links.
    sets: usize,
    /// `AND`/`OR`/`XOR` links: one chain.
    logical: usize,
    /// Other operators in the current term (between logical links).
    term: usize,
    /// The deepest parenthesized group closed in the current term: a
    /// chain's first operand sits as deep as the whole chain below it.
    atom: usize,
    /// The deepest finished term of the chain (operators + its group).
    term_max: usize,
    /// The deepest this level was before its last separator (a function's
    /// earlier arguments, a list's earlier items).
    seen: usize,
}

impl Level {
    /// A bound of this level's tree depth since its last separator.
    fn depth(self) -> usize {
        self.sets + self.logical + (self.term + self.atom).max(self.term_max)
    }

    /// The deepest anything at this level went.
    fn deepest(self) -> usize {
        self.depth().max(self.seen)
    }
}

/// The scan's state: the open levels and the sum of their depths.
struct Scan {
    levels: Vec<Level>,
    total: usize,
}

impl Scan {
    fn change(&mut self, f: impl FnOnce(&mut Level)) -> Result<(), usize> {
        let Some(l) = self.levels.last_mut() else {
            return Ok(());
        };
        let before = l.depth();
        f(l);
        self.total = self.total - before + l.depth();
        let depth = self.total + self.levels.len();
        if depth > MAX_CHAIN {
            Err(depth)
        } else {
            Ok(())
        }
    }

    fn open(&mut self) -> Result<(), usize> {
        self.levels.push(Level::default());
        let depth = self.total + self.levels.len();
        if depth > MAX_CHAIN {
            Err(depth)
        } else {
            Ok(())
        }
    }

    fn close(&mut self) -> Result<(), usize> {
        if self.levels.len() < 2 {
            return Ok(());
        }
        let Some(l) = self.levels.pop() else {
            return Ok(());
        };
        self.total -= l.depth();
        let group = l.deepest() + 1;
        self.change(|p| p.atom = p.atom.max(group))
    }

    /// A new list item (`,`, `;`): nothing carries over.
    fn separate(&mut self) {
        let _ = self.change(|l| {
            *l = Level {
                seen: l.deepest(),
                ..Level::default()
            };
        });
    }

    /// A new clause: a set operation's chain carries over.
    fn clause(&mut self) {
        let _ = self.change(|l| {
            *l = Level {
                seen: l.deepest(),
                sets: l.sets,
                ..Level::default()
            };
        });
    }

    fn set_op(&mut self) -> Result<(), usize> {
        self.change(|l| {
            *l = Level {
                seen: l.deepest(),
                sets: l.sets + 1,
                ..Level::default()
            };
        })
    }

    fn logical(&mut self) -> Result<(), usize> {
        self.change(|l| {
            l.logical += 1;
            l.term_max = l.term_max.max(l.term + l.atom);
            l.term = 0;
            l.atom = 0;
        })
    }

    fn operator(&mut self) -> Result<(), usize> {
        self.change(|l| l.term += 1)
    }
}

/// The index after a quoted string, name or comment starting at `i`, or
/// `None` when `b[i]` doesn't start one (executable comments, `/*!`, are
/// code: only their opening is skipped).
fn skip(b: &[u8], mut i: usize) -> Option<usize> {
    let c = b[i];
    match c {
        b'\'' | b'"' | b'`' => {
            i += 1;
            while i < b.len() {
                if (b[i] == b'\\' && c != b'`') || (b[i] == c && b.get(i + 1) == Some(&c)) {
                    i += 2;
                } else if b[i] == c {
                    break;
                } else {
                    i += 1;
                }
            }
            Some(i + 1)
        }
        b'#' => Some(
            b[i..]
                .iter()
                .position(|&x| x == b'\n')
                .map_or(b.len(), |p| i + p),
        ),
        b'-' if b.get(i + 1) == Some(&b'-') => Some(
            b[i..]
                .iter()
                .position(|&x| x == b'\n')
                .map_or(b.len(), |p| i + p),
        ),
        b'/' if b.get(i + 1) == Some(&b'*') => {
            if matches!(b.get(i + 2), Some(b'!' | b'M')) {
                i += 2;
                while i < b.len() && (b[i] == b'!' || b[i] == b'M' || b[i].is_ascii_digit()) {
                    i += 1;
                }
                return Some(i);
            }
            i += 2;
            while i + 1 < b.len() && !(b[i] == b'*' && b[i + 1] == b'/') {
                i += 1;
            }
            Some(i + 2)
        }
        _ => None,
    }
}

/// Checks that `sql`'s operator chains stay within [`MAX_CHAIN`].
///
/// # Errors
/// The depth found, past the limit.
#[allow(clippy::many_single_char_names)]
pub fn check(sql: &[u8]) -> Result<(), usize> {
    let b = sql;
    let mut s = Scan {
        levels: vec![Level::default()],
        total: 0,
    };
    let mut i = 0;
    while i < b.len() {
        if let Some(next) = skip(b, i) {
            i = next;
            continue;
        }
        match b[i] {
            b'(' => s.open()?,
            b')' => s.close()?,
            b',' | b';' => s.separate(),
            b'+' | b'-' | b'*' | b'/' | b'%' | b'=' | b'<' | b'>' | b'!' | b'&' | b'|' | b'^'
            | b'~' => {
                // One operator however many symbol characters (`<=>`, `||`).
                while i + 1 < b.len()
                    && matches!(
                        b[i + 1],
                        b'=' | b'<' | b'>' | b'!' | b'&' | b'|' | b':' | b'~'
                    )
                {
                    i += 1;
                }
                // `&&` and `||` are AND and OR on MySQL's ports.
                if b[i] == b'&' || b[i] == b'|' && i > 0 && b[i - 1] == b'|' {
                    s.logical()?;
                } else {
                    s.operator()?;
                }
            }
            x if x.is_ascii_alphabetic() || x == b'_' => {
                let start = i;
                while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_' || b[i] == b'$')
                {
                    i += 1;
                }
                let w = &b[start..i];
                let is = |list: &[&str]| list.iter().any(|k| w.eq_ignore_ascii_case(k.as_bytes()));
                if is(LOGICAL) {
                    s.logical()?;
                } else if is(SET_OPS) {
                    s.set_op()?;
                } else if is(OPERATORS) {
                    s.operator()?;
                } else if is(SEPARATORS) {
                    s.clause();
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn depth_of(s: &str) -> Option<usize> {
        check(s.as_bytes()).err()
    }

    #[test]
    fn chains_are_bounded_and_lists_are_not() {
        let chain = |n: usize, op: &str| format!("SELECT 1{}", format!(" {op} 1").repeat(n));
        assert_eq!(depth_of(&chain(1500, "+")), None);
        assert!(depth_of(&chain(MAX_CHAIN, "+")).is_some());
        assert!(depth_of(&chain(5_000, "OR")).is_some());
        // An OR chain of comparisons is as deep as the chain, not twice.
        let ors = |n: usize| format!("SELECT 1 FROM t WHERE id = 1{}", " OR id = 1".repeat(n));
        assert_eq!(depth_of(&ors(1900)), None);
        assert!(depth_of(&ors(MAX_CHAIN)).is_some());
        assert!(
            depth_of(&format!(
                "SELECT 1 FROM t{}",
                " UNION SELECT 1".repeat(5_000)
            ))
            .is_some()
        );
        // Parentheses add to the chains around them.
        let nested = format!("SELECT {}1{}", "(1 + ".repeat(1200), ")".repeat(1200));
        assert!(depth_of(&nested).is_some());
        // A chain after a deep group is as deep as both (left-deep).
        let after = |k: usize| {
            (0..k).fold("1".to_owned(), |acc, _| {
                format!("({acc}){}", " + 1".repeat(800))
            })
        };
        assert_eq!(depth_of(&format!("SELECT {}", after(2))), None);
        assert!(depth_of(&format!("SELECT {}", after(3))).is_some());
        let args = format!("SELECT f({}1{}, 2)", "(".repeat(1990), ")".repeat(1990));
        assert!(depth_of(&format!("SELECT ({args}) + 1{}", " + 1".repeat(100))).is_some());
        // Lists, separate clauses and many rows are fine.
        let list = format!("SELECT 1 FROM t WHERE id IN ({}1)", "1, ".repeat(100_000));
        assert_eq!(depth_of(&list), None);
        let rows = format!(
            "INSERT INTO t VALUES {}(1 + 1, 2)",
            "(1 + 1, 2), ".repeat(50_000)
        );
        assert_eq!(depth_of(&rows), None);
        let cols = format!("SELECT {}1 FROM t", "a + b, ".repeat(20_000));
        assert_eq!(depth_of(&cols), None);
        // Strings and comments don't count; executable comments do.
        let s = format!("SELECT '{}' AS x", "+".repeat(100_000));
        assert_eq!(depth_of(&s), None);
        let c = format!("SELECT 1 /* {} */", "+".repeat(100_000));
        assert_eq!(depth_of(&c), None);
        let e = format!("SELECT 1 /*!50000 {} 1 */", "+ 1".repeat(5_000));
        assert!(depth_of(&e).is_some());
        let d = format!("SELECT \"{}\"", "a\\\"+".repeat(10_000));
        assert_eq!(depth_of(&d), None);
    }
}
