//! The engine parses with sqlparser, which runs every `/*! ... */` body and
//! always takes `\` as an escape; the name layer reads the text as the
//! session does (its persona, version and `sql_mode`). Random statements of
//! executable comments at many versions, quotes and escapes: the words the
//! session reads must be exactly the words sqlparser reads in
//! `engine_text`'s output, so no check of the name layer can be skipped by
//! the engine.

#![allow(clippy::unwrap_used, clippy::cast_possible_truncation)]

use sprig_sql::lex::versioned::{EngineTextError, engine_text};
use sprig_sql::lex::{LexOptions, TokenKind, ident_value, lex};
use sqlparser::dialect::MySqlDialect;
use sqlparser::tokenizer::{Token, Tokenizer};

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn pick<'a>(&mut self, xs: &[&'a str]) -> &'a str {
        xs[(self.next() % xs.len() as u64) as usize]
    }
}

const WORDS: &[&str] = &[
    "a",
    "b",
    "_sprig_h",
    "c1",
    "`q w`",
    "`_sprig_x`",
    "SET",
    "FROM",
];
const STRINGS: &[&str] = &[
    "'s'",
    r"'x\''",
    r"'y\\'",
    r"'z\'",
    "'o''p'",
    "\"dq\"",
    r#""d\"q""#,
    "\"_sprig_d\"",
];
const MARKERS: &[&str] = &[
    "/*!",
    "/*!40101",
    "/*!50000",
    "/*!50700",
    "/*!80000",
    "/*!80408",
    "/*!90000",
    "/*!99999",
    "/*!100100",
    "/*!110803",
    "/*!999999",
    "/*M!",
    "/*M!100100",
    "/*M!999999",
    "/*M!50700",
];

/// Plain comments, line comments and look-alikes: a marker inside a plain
/// comment is part of that comment, `--` needs a space to start one.
const COMMENTS: &[&str] = &[
    "/* plain _sprig_c */",
    "/* p /*!80000 _sprig_g */",
    "# hc _sprig_e\n",
    "-- dc _sprig_f\n",
    "--x",
    "/*+ BKA(t) */",
];

fn fragment(r: &mut Rng, depth: u8) -> String {
    match r.next() % 6 {
        0 | 1 => r.pick(WORDS).to_owned(),
        2 => r.pick(STRINGS).to_owned(),
        3 if depth == 0 => {
            let body: Vec<String> = (0..=r.next() % 3).map(|_| fragment(r, 1)).collect();
            format!("{} {} */", r.pick(MARKERS), body.join(" , "))
        }
        4 => r.pick(COMMENTS).to_owned(),
        _ => ",".to_owned(),
    }
}

/// The words (keywords and identifiers, unquoted) the session reads.
fn session_words(src: &str, opts: LexOptions) -> Option<Vec<String>> {
    let toks = lex(src.as_bytes(), &opts).ok()?;
    if toks.iter().any(|t| t.kind == TokenKind::Unterminated) {
        return None;
    }
    Some(
        toks.iter()
            .filter(|t| t.kind.is_ident_like())
            .map(|t| String::from_utf8_lossy(&ident_value(t.bytes(src.as_bytes()))).into_owned())
            .collect(),
    )
}

/// The words sqlparser reads in `text`.
fn parser_words(text: &str) -> Option<Vec<String>> {
    let toks = Tokenizer::new(&MySqlDialect {}, text).tokenize().ok()?;
    Some(
        toks.into_iter()
            .filter_map(|t| match t {
                Token::Word(w) => Some(w.value),
                _ => None,
            })
            .collect(),
    )
}

#[test]
fn the_engine_reads_the_words_the_session_reads() {
    let personas = [
        LexOptions::mysql84(),
        LexOptions::mysql84().version(80408),
        LexOptions::mariadb(),
        LexOptions::mariadb().version(100_611),
    ];
    let mut r = Rng(0x5eed_1234_abcd_9876);
    let (mut checked, mut leaks_raw, mut refused) = (0usize, 0usize, 0usize);
    for _ in 0..4000 {
        let n = 2 + r.next() % 6;
        let src = format!(
            "SELECT {}",
            (0..n)
                .map(|_| fragment(&mut r, 0))
                .collect::<Vec<_>>()
                .join(" ")
        );
        for base in &personas {
            for (ansi, nobs) in [(false, false), (false, true), (true, false), (true, true)] {
                let mut opts = *base;
                opts.ansi_quotes = ansi;
                opts.no_backslash_escapes = nobs;
                let Some(want) = session_words(&src, opts) else {
                    assert_eq!(
                        engine_text(src.as_bytes(), &opts),
                        Err(EngineTextError::Unterminated),
                        "{src}"
                    );
                    continue;
                };
                let text = match engine_text(src.as_bytes(), &opts) {
                    Ok(t) => String::from_utf8(t).unwrap(),
                    // Refused: nothing for the engine to misread.
                    Err(EngineTextError::Backslash) if nobs => {
                        refused += 1;
                        continue;
                    }
                    Err(e) => panic!("{src}: {e:?}"),
                };
                let got = parser_words(&text);
                assert_eq!(
                    got.as_ref(),
                    Some(&want),
                    "{src}\n  as {:?} {} ansi={ansi} nbe={nobs}\n  engine text: {text}",
                    opts.persona,
                    opts.version
                );
                checked += 1;
                // The text as it was would often have read otherwise.
                if parser_words(&src).as_ref() != Some(&want) {
                    leaks_raw += 1;
                }
            }
        }
    }
    assert!(checked > 20_000, "{checked}");
    // Some strings under NO_BACKSLASH_ESCAPES held a backslash.
    assert!(refused > 100, "{refused}");
    // The raw text disagrees with the session in many of them: the test
    // exercises what it is meant to.
    assert!(leaks_raw > 100, "{leaks_raw}");
}
