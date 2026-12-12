//! The MySQL dialect with the date and time forms both servers accept and
//! `sqlparser`'s MySQL dialect doesn't:
//!
//! - compound interval units: `INTERVAL '1:30' HOUR_MINUTE`,
//!   `EXTRACT(DAY_SECOND FROM d)`, `YEAR_MONTH`, `SECOND_MICROSECOND`, ...
//!   (an [`ast::DateTimeField::Custom`] holding the unit's name);
//! - the `INTERVAL(n, n1, n2, ...)` function, which is a call, not an
//!   interval.
//!
//! - MySQL's operator precedence where `sqlparser`'s differs (SE1176):
//!   `||` is `OR`, at `OR`'s precedence; `^` binds tighter than `*`; the
//!   unary `-`, `+` and `~` bind tighter than every binary operator;
//! - `XOR` between `AND` and `OR` (sqlparser puts it above `=`), and the
//!   `BINARY x` cast as tight as a unary operator (sqlparser reads a whole
//!   expression after it, so `h LIKE BINARY 'a%' AND ...` lost the `AND`;
//!   SE1389);
//! - `PIPES_AS_CONCAT`'s `||`: the gateway's engine text spells it `|/`
//!   (`sprig_sql::lex::versioned::engine_text_with`), which this dialect
//!   reads as `CONCAT(a, b)` between `^` and the unary operators, as both
//!   servers do under that mode.
//!
//! - `GET_FORMAT(DATE | TIME | DATETIME | TIMESTAMP, f)`: a call whose
//!   first argument is the type's name as a string (the parser read the
//!   type as a column); `0b101`, a bit literal (the parser read it as a
//!   name; `0B101` is a name on both servers too) (SE2093);
//! - what both servers refuse and the parser took (SE2090): `==` (a syntax
//!   error where it stands), `PROCEDURE` and `INTO` as an alias.
//!
//! Everything else is [`MySqlDialect`]'s: the dialect reports itself as
//! that dialect, so the parser's MySQL rules all still apply.

use sqlparser::ast::{self, Expr};
use sqlparser::dialect::{Dialect, MySqlDialect};
use sqlparser::keywords::Keyword;
use sqlparser::parser::{Parser, ParserError};
use sqlparser::tokenizer::Token;

/// `^`'s precedence: above `*` (MySQL's order).
const CARET: u8 = 42;
/// `PIPES_AS_CONCAT`'s `||`: above `^`, below the unary operators.
const CONCAT: u8 = 43;
/// The operand of a unary `-`, `+` or `~`: above every binary operator.
const UNARY: u8 = 44;
/// `XOR`: below `AND` (10), above `OR` (5).
const XOR: u8 = 7;

/// `CONCAT(left, right)`: what `PIPES_AS_CONCAT`'s `||` means.
fn concat(left: Expr, right: Expr) -> Expr {
    call("concat", vec![left, right])
}

/// [`MySqlDialect`] with MySQL's compound interval units and `INTERVAL()`.
#[derive(Debug, Default, Clone, Copy)]
pub struct SprigMySql;

const M: MySqlDialect = MySqlDialect {};

/// The units an `INTERVAL` or `EXTRACT` may name that `sqlparser` has no
/// keyword for.
const COMPOUND: &[&str] = &[
    "SECOND_MICROSECOND",
    "MINUTE_MICROSECOND",
    "MINUTE_SECOND",
    "HOUR_MICROSECOND",
    "HOUR_SECOND",
    "HOUR_MINUTE",
    "DAY_MICROSECOND",
    "DAY_SECOND",
    "DAY_MINUTE",
    "DAY_HOUR",
    "YEAR_MONTH",
];

/// Whether a hexadecimal literal was written `X'..'` (or `x'..'`), not
/// `0x..`: both parse to the same value, and only its span tells them
/// apart (`X'31'` is three characters longer than its digits, `0x31`
/// two). MariaDB reads `X'..'` as a plain binary string and `0x..` as a
/// number beside numbers; MySQL reads both as `0x..` (SE1208). A value
/// without a span (one built, not parsed) counts as `0x..`, as every hex
/// literal did before.
#[must_use]
pub fn hex_quoted(v: &ast::ValueWithSpan) -> bool {
    let ast::Value::HexStringLiteral(digits) = &v.value else {
        return false;
    };
    let (start, end) = (v.span.start, v.span.end);
    let chars = u64::try_from(digits.chars().count()).unwrap_or(u64::MAX);
    start.line != 0
        && start.line == end.line
        && end.column.checked_sub(start.column) == chars.checked_add(3)
}

/// Whether `w` is one of the compound units.
#[must_use]
pub fn compound_unit(w: &str) -> bool {
    COMPOUND.iter().any(|c| c.eq_ignore_ascii_case(w))
}

fn interval(parser: &mut Parser<'_>) -> Result<Expr, ParserError> {
    let value = parser.parse_expr()?;
    let field = match &parser.peek_token_ref().token {
        Token::Word(w) if w.quote_style.is_none() && compound_unit(&w.value) => {
            let name = w.value.to_ascii_uppercase();
            parser.advance_token();
            ast::DateTimeField::Custom(ast::Ident::new(name))
        }
        // `INTERVAL(n, n1, ...)`: a call.
        _ if matches!(value, Expr::Tuple(_)) => {
            let Expr::Tuple(items) = value else {
                unreachable!("matched above")
            };
            return Ok(call("INTERVAL", items));
        }
        _ => parser.parse_date_time_field()?,
    };
    Ok(Expr::Interval(ast::Interval {
        value: Box::new(value),
        leading_field: Some(field),
        leading_precision: None,
        last_field: None,
        fractional_seconds_precision: None,
    }))
}

/// `EXPLAIN EXTENDED <statement>` (MariaDB's, and what the MySQL port
/// sends for a plain `EXPLAIN`): the plain `EXPLAIN` with `verbose` set,
/// which asks for the `filtered` column. `None` (nothing consumed)
/// otherwise.
fn explain_extended(parser: &mut Parser<'_>) -> Option<Result<ast::Statement, ParserError>> {
    let word = |t: &Token, w: &str| matches!(t, Token::Word(x) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case(w));
    if !word(&parser.peek_nth_token(0).token, "EXPLAIN")
        || !word(&parser.peek_nth_token(1).token, "EXTENDED")
    {
        return None;
    }
    parser.advance_token();
    parser.advance_token();
    Some(
        parser
            .parse_statement()
            .map(|statement| ast::Statement::Explain {
                describe_alias: ast::DescribeAlias::Explain,
                analyze: false,
                verbose: true,
                query_plan: false,
                estimate: false,
                statement: Box::new(statement),
                format: None,
                options: None,
            }),
    )
}

/// A plain call of `name` with `args`.
fn call(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Function(ast::Function {
        name: ast::ObjectName::from(vec![ast::Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: ast::FunctionArguments::None,
        args: ast::FunctionArguments::List(ast::FunctionArgumentList {
            duplicate_treatment: None,
            args: args
                .into_iter()
                .map(|e| ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)))
                .collect(),
            clauses: Vec::new(),
        }),
        filter: None,
        null_treatment: None,
        over: None,
        within_group: Vec::new(),
    })
}

/// `NEXT VALUE FOR name` / `PREVIOUS VALUE FOR name` at the parser's
/// place, as a call of `NEXTVAL` / `LASTVAL`; `None` (nothing consumed)
/// otherwise.
fn value_for(parser: &mut Parser<'_>) -> Option<Result<Expr, ParserError>> {
    let word = |t: &sqlparser::tokenizer::Token, w: &str| matches!(t, sqlparser::tokenizer::Token::Word(x) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case(w));
    let first_tok = parser.peek_nth_token(0);
    let start = first_tok.span.start;
    let first = first_tok.token;
    let func = if word(&first, "NEXT") {
        "NEXTVAL"
    } else if word(&first, "PREVIOUS") {
        "LASTVAL"
    } else {
        return None;
    };
    if !word(&parser.peek_nth_token(1).token, "VALUE")
        || !word(&parser.peek_nth_token(2).token, "FOR")
    {
        return None;
    }
    for _ in 0..3 {
        parser.advance_token();
    }
    Some(parser.parse_object_name(false).map(|name| {
        let parts: Vec<ast::Ident> = name
            .0
            .into_iter()
            .filter_map(|p| match p {
                ast::ObjectNamePart::Identifier(i) => Some(i),
                ast::ObjectNamePart::Function(_) => None,
            })
            .collect();
        let end = parts.last().map_or(start, |i| i.span.end);
        let arg = if parts.len() == 1 {
            Expr::Identifier(
                parts
                    .into_iter()
                    .next()
                    .unwrap_or_else(|| ast::Ident::new("")),
            )
        } else {
            Expr::CompoundIdentifier(parts)
        };
        let mut f = call(func, vec![arg]);
        // The call covers the words as written (its column's name).
        if let Expr::Function(x) = &mut f
            && let Some(ast::ObjectNamePart::Identifier(i)) = x.name.0.first_mut()
        {
            i.span = sqlparser::tokenizer::Span::new(start, end);
        }
        f
    }))
}

/// `TRIM(BOTH | LEADING | TRAILING FROM s)` (no string to remove: spaces,
/// as both servers read it) at the parser's place, as a call of `TRIM`,
/// `LTRIM` or `RTRIM` covering the words as written (its column's name);
/// `None` (nothing consumed) otherwise. The parser takes only the form
/// with a string before `FROM`.
fn trim_from(parser: &mut Parser<'_>) -> Option<Result<Expr, ParserError>> {
    let word = |t: &Token, w: &str| matches!(t, Token::Word(x) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case(w));
    let first = parser.peek_nth_token(0);
    if !word(&first.token, "TRIM") || parser.peek_nth_token(1).token != Token::LParen {
        return None;
    }
    let side = parser.peek_nth_token(2).token;
    let func = if word(&side, "BOTH") {
        "TRIM"
    } else if word(&side, "LEADING") {
        "LTRIM"
    } else if word(&side, "TRAILING") {
        "RTRIM"
    } else {
        return None;
    };
    if !word(&parser.peek_nth_token(3).token, "FROM") {
        return None;
    }
    let start = first.span.start;
    for _ in 0..4 {
        parser.advance_token();
    }
    let arg = match parser.parse_expr() {
        Ok(e) => e,
        Err(e) => return Some(Err(e)),
    };
    let close = parser.peek_token();
    if let Err(e) = parser.expect_token(&Token::RParen) {
        return Some(Err(e));
    }
    let mut f = call(func, vec![arg]);
    if let Expr::Function(x) = &mut f
        && let Some(ast::ObjectNamePart::Identifier(i)) = x.name.0.first_mut()
    {
        i.span = sqlparser::tokenizer::Span::new(start, close.span.end);
    }
    Some(Ok(f))
}

/// `CHAR(n, ... USING cs)` at the parser's place (the parser takes only
/// `CHAR(n, ...)`): `CONVERT(CHAR(n, ...) USING cs)`, the same string (the
/// bytes of the codes, read in `cs`), as both servers give it (SE1345).
/// `None` (nothing consumed) otherwise.
fn char_using(parser: &mut Parser<'_>) -> Option<Result<Expr, ParserError>> {
    let word = |t: &Token, w: &str| matches!(t, Token::Word(x) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case(w));
    if !word(&parser.peek_nth_token(0).token, "CHAR")
        || parser.peek_nth_token(1).token != Token::LParen
    {
        return None;
    }
    // A `USING` before the call's closing parenthesis, at its depth.
    let mut depth = 0usize;
    let mut k = 1;
    let mut using = false;
    loop {
        match parser.peek_nth_token(k).token {
            Token::LParen => depth += 1,
            Token::RParen => {
                depth -= 1;
                if depth == 0 {
                    break;
                }
            }
            Token::EOF => return None,
            ref t if depth == 1 && word(t, "USING") => using = true,
            _ => {}
        }
        k += 1;
    }
    if !using {
        return None;
    }
    parser.advance_token();
    parser.advance_token();
    let mut args = Vec::new();
    loop {
        match parser.parse_expr() {
            Ok(e) => args.push(e),
            Err(e) => return Some(Err(e)),
        }
        if !parser.consume_token(&Token::Comma) {
            break;
        }
    }
    if !parser.parse_keyword(Keyword::USING) {
        return Some(Err(ParserError::ParserError("expected USING".into())));
    }
    let cs = match parser.parse_identifier() {
        Ok(i) => i,
        Err(e) => return Some(Err(e)),
    };
    if let Err(e) = parser.expect_token(&Token::RParen) {
        return Some(Err(e));
    }
    let inner = call("CHAR", args);
    // `ascii` is UTF-8's first 128 codes: the engine's strings hold it as
    // `utf8mb4` (its `CONVERT ... USING` takes the UTF-8 sets only).
    let cs = if cs.value.eq_ignore_ascii_case("ascii") {
        ast::Ident::new("utf8mb4")
    } else {
        cs
    };
    let text = format!("CONVERT({inner} USING {cs})");
    Some(
        Parser::new(&SprigMySql)
            .try_with_sql(&text)
            .and_then(|mut p| p.parse_expr()),
    )
}

/// `CAST(x AS CHAR [(n)] {CHARACTER SET | CHARSET} cs)` and `CONVERT(x,
/// CHAR [(n)] ... cs)` at the parser's place (the parser takes no
/// character set in a cast): `CONVERT(x USING cs)`, `LEFT(CONVERT(x USING
/// cs), n)` with a length (SE1861). `None` (nothing consumed) otherwise.
fn cast_charset(parser: &mut Parser<'_>) -> Option<Result<Expr, ParserError>> {
    let word = |t: &Token, w: &str| matches!(t, Token::Word(x) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case(w));
    let first = parser.peek_nth_token(0).token;
    let convert = word(&first, "CONVERT");
    if !(word(&first, "CAST") || convert) || parser.peek_nth_token(1).token != Token::LParen {
        return None;
    }
    // At the call's depth: `AS` (`,` for CONVERT), a character type, maybe
    // a length, then `CHARACTER SET` or `CHARSET` and a name, then `)`.
    let mut depth = 0usize;
    let mut k = 1;
    let mut found = false;
    loop {
        let t = parser.peek_nth_token(k).token;
        match t {
            Token::LParen => depth += 1,
            Token::RParen => {
                depth -= 1;
                if depth == 0 {
                    break;
                }
            }
            Token::EOF => return None,
            ref t
                if depth == 1
                    && (if convert {
                        *t == Token::Comma
                    } else {
                        word(t, "AS")
                    }) =>
            {
                let mut j = k + 1;
                let ty = parser.peek_nth_token(j).token;
                if !(word(&ty, "CHAR") || word(&ty, "CHARACTER") || word(&ty, "VARCHAR")) {
                    return None;
                }
                j += 1;
                if parser.peek_nth_token(j).token == Token::LParen {
                    j += 3;
                }
                let a = parser.peek_nth_token(j).token;
                found = word(&a, "CHARSET")
                    || (word(&a, "CHARACTER") && word(&parser.peek_nth_token(j + 1).token, "SET"));
                if !found {
                    return None;
                }
            }
            _ => {}
        }
        k += 1;
    }
    if !found {
        return None;
    }
    parser.advance_token();
    parser.advance_token();
    let expr = match parser.parse_expr() {
        Ok(e) => e,
        Err(e) => return Some(Err(e)),
    };
    if convert {
        if let Err(e) = parser.expect_token(&Token::Comma) {
            return Some(Err(e));
        }
    } else if !parser.parse_keyword(Keyword::AS) {
        return Some(Err(ParserError::ParserError("expected AS".into())));
    }
    parser.advance_token();
    let mut len = None;
    if parser.consume_token(&Token::LParen) {
        match parser.parse_literal_uint() {
            Ok(n) => len = Some(n),
            Err(e) => return Some(Err(e)),
        }
        if let Err(e) = parser.expect_token(&Token::RParen) {
            return Some(Err(e));
        }
    }
    if !parser.parse_keyword(Keyword::CHARSET)
        && !parser.parse_keywords(&[Keyword::CHARACTER, Keyword::SET])
    {
        return Some(Err(ParserError::ParserError(
            "expected CHARACTER SET".into(),
        )));
    }
    let cs = match parser.parse_identifier() {
        Ok(i) => i,
        Err(e) => return Some(Err(e)),
    };
    if let Err(e) = parser.expect_token(&Token::RParen) {
        return Some(Err(e));
    }
    let conv = Expr::Convert {
        is_try: false,
        expr: Box::new(expr),
        data_type: None,
        charset: Some(ast::ObjectName::from(vec![cs])),
        target_before_value: false,
        styles: Vec::new(),
    };
    Some(Ok(match len {
        None => conv,
        Some(n) => call(
            "LEFT",
            vec![conv, Expr::value(ast::Value::Number(n.to_string(), false))],
        ),
    }))
}

/// `GET_FORMAT(DATE | TIME | DATETIME | TIMESTAMP, f)` at the parser's
/// place: a call of `GET_FORMAT` with the type's name as a string, covering
/// the words as written (its column's name). `None` (nothing consumed)
/// otherwise.
fn get_format(parser: &mut Parser<'_>) -> Option<Result<Expr, ParserError>> {
    let word = |t: &Token, w: &str| matches!(t, Token::Word(x) if x.quote_style.is_none() && x.value.eq_ignore_ascii_case(w));
    let first = parser.peek_nth_token(0);
    if !word(&first.token, "GET_FORMAT") || parser.peek_nth_token(1).token != Token::LParen {
        return None;
    }
    // Anything but a type and a comma is both servers' syntax error there.
    parser.advance_token();
    parser.advance_token();
    let Some(kind) = ["DATE", "TIME", "DATETIME", "TIMESTAMP"]
        .into_iter()
        .find(|k| word(&parser.peek_token_ref().token, k))
    else {
        return Some(Err(refused_here(
            parser,
            "DATE, TIME, DATETIME or TIMESTAMP",
        )));
    };
    parser.advance_token();
    if parser.peek_token_ref().token != Token::Comma {
        return Some(Err(refused_here(parser, ",")));
    }
    parser.advance_token();
    let arg = match parser.parse_expr() {
        Ok(e) => e,
        Err(e) => return Some(Err(e)),
    };
    let close = parser.peek_token();
    if let Err(e) = parser.expect_token(&Token::RParen) {
        return Some(Err(e));
    }
    let kind = Expr::value(ast::Value::SingleQuotedString(kind.to_owned()));
    let mut f = call("GET_FORMAT", vec![kind, arg]);
    if let Expr::Function(x) = &mut f
        && let Some(ast::ObjectNamePart::Identifier(i)) = x.name.0.first_mut()
    {
        i.span = sqlparser::tokenizer::Span::new(first.span.start, close.span.end);
    }
    Some(Ok(f))
}

/// `0b101` at the parser's place (a lower-case `b` and binary digits): the
/// bit literal `b'101'`, which the parser read as a name. `None` (nothing
/// consumed) otherwise.
fn bit_literal(parser: &mut Parser<'_>) -> Option<Expr> {
    let t = parser.peek_token();
    let Token::Word(w) = &t.token else {
        return None;
    };
    let bits = w.value.strip_prefix("0b")?;
    if w.quote_style.is_some() || bits.is_empty() || !bits.bytes().all(|b| b == b'0' || b == b'1') {
        return None;
    }
    parser.advance_token();
    Some(Expr::Value(
        ast::Value::SingleQuotedByteStringLiteral(bits.to_owned()).with_span(t.span),
    ))
}

/// A syntax error where the parser stands, worded as the parser words its
/// own (the gateway reads the place from "Line: .., Column: ..").
fn refused_here(parser: &Parser<'_>, wanted: &str) -> ParserError {
    let t = parser.peek_token_ref();
    ParserError::ParserError(format!(
        "Expected: {wanted}, found: {} at Line: {}, Column: {}",
        t.token, t.span.start.line, t.span.start.column
    ))
}

/// Words both servers never take as an alias that the parser would.
fn never_an_alias(kw: Keyword) -> bool {
    matches!(kw, Keyword::PROCEDURE | Keyword::INTO)
}

impl Dialect for SprigMySql {
    fn dialect(&self) -> std::any::TypeId {
        std::any::TypeId::of::<MySqlDialect>()
    }

    fn parse_prefix(&self, parser: &mut Parser<'_>) -> Option<Result<Expr, ParserError>> {
        // MySQL's unary operators bind tighter than any binary one.
        let op = match parser.peek_token_ref().token {
            Token::Minus => Some(ast::UnaryOperator::Minus),
            Token::Plus => Some(ast::UnaryOperator::Plus),
            Token::Tilde => Some(ast::UnaryOperator::BitwiseNot),
            _ => None,
        };
        if let Some(op) = op {
            parser.advance_token();
            return Some(parser.parse_subexpr(UNARY).map(|e| Expr::UnaryOp {
                op,
                expr: Box::new(e),
            }));
        }
        if parser.peek_keyword(Keyword::INTERVAL) {
            parser.advance_token();
            return Some(interval(parser));
        }
        // `BINARY x`: a cast of the operand alone.
        if parser.peek_keyword(Keyword::BINARY) {
            parser.advance_token();
            return Some(parser.parse_subexpr(UNARY).map(|e| Expr::Cast {
                kind: ast::CastKind::Cast,
                expr: Box::new(e),
                data_type: ast::DataType::Binary(None),
                format: None,
            }));
        }
        // MariaDB's `NEXT VALUE FOR s` and `PREVIOUS VALUE FOR s`: calls of
        // `NEXTVAL(s)` and `LASTVAL(s)`.
        if let Some(f) = value_for(parser) {
            return Some(f);
        }
        if let Some(f) = trim_from(parser) {
            return Some(f);
        }
        if let Some(f) = char_using(parser) {
            return Some(f);
        }
        if let Some(f) = cast_charset(parser) {
            return Some(f);
        }
        if let Some(f) = get_format(parser) {
            return Some(f);
        }
        bit_literal(parser).map(Ok)
    }

    fn allow_extract_custom(&self) -> bool {
        true
    }

    fn is_identifier_start(&self, ch: char) -> bool {
        M.is_identifier_start(ch)
    }
    fn is_identifier_part(&self, ch: char) -> bool {
        M.is_identifier_part(ch)
    }
    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        M.is_delimited_identifier_start(ch)
    }
    fn identifier_quote_style(&self, identifier: &str) -> Option<char> {
        M.identifier_quote_style(identifier)
    }
    fn supports_string_literal_backslash_escape(&self) -> bool {
        M.supports_string_literal_backslash_escape()
    }
    fn supports_string_literal_concatenation(&self) -> bool {
        M.supports_string_literal_concatenation()
    }
    fn ignores_wildcard_escapes(&self) -> bool {
        M.ignores_wildcard_escapes()
    }
    fn supports_numeric_prefix(&self) -> bool {
        M.supports_numeric_prefix()
    }
    fn supports_bitwise_shift_operators(&self) -> bool {
        M.supports_bitwise_shift_operators()
    }
    fn supports_multiline_comment_hints(&self) -> bool {
        M.supports_multiline_comment_hints()
    }
    fn parse_infix(
        &self,
        parser: &mut Parser<'_>,
        expr: &Expr,
        precedence: u8,
    ) -> Option<Result<Expr, ParserError>> {
        match parser.peek_token_ref().token {
            // `||` outside `PIPES_AS_CONCAT`: `OR`.
            Token::StringConcat => {
                parser.advance_token();
                let p = self.prec_value(sqlparser::dialect::Precedence::Or);
                Some(parser.parse_subexpr(p).map(|right| Expr::BinaryOp {
                    left: Box::new(expr.clone()),
                    op: ast::BinaryOperator::Or,
                    right: Box::new(right),
                }))
            }
            // `PIPES_AS_CONCAT`'s `||`, as the engine text spells it.
            Token::PGSquareRoot => {
                parser.advance_token();
                Some(
                    parser
                        .parse_subexpr(CONCAT)
                        .map(|right| concat(expr.clone(), right)),
                )
            }
            _ => M.parse_infix(parser, expr, precedence),
        }
    }

    fn get_next_precedence(&self, parser: &Parser<'_>) -> Option<Result<u8, ParserError>> {
        match parser.peek_token_ref().token {
            Token::StringConcat => Some(Ok(self.prec_value(sqlparser::dialect::Precedence::Or))),
            Token::PGSquareRoot => Some(Ok(CONCAT)),
            Token::Caret => Some(Ok(CARET)),
            Token::Word(ref w) if w.keyword == Keyword::XOR => Some(Ok(XOR)),
            // `a == 1`: both servers' syntax error, there.
            Token::DoubleEq => Some(Err(refused_here(parser, "an expression"))),
            _ => M.get_next_precedence(parser),
        }
    }
    fn parse_statement(
        &self,
        parser: &mut Parser<'_>,
    ) -> Option<Result<ast::Statement, ParserError>> {
        if let Some(r) = explain_extended(parser) {
            return Some(r);
        }
        M.parse_statement(parser)
    }
    fn require_interval_qualifier(&self) -> bool {
        M.require_interval_qualifier()
    }
    fn supports_limit_comma(&self) -> bool {
        M.supports_limit_comma()
    }
    fn supports_create_table_select(&self) -> bool {
        M.supports_create_table_select()
    }
    fn supports_insert_set(&self) -> bool {
        M.supports_insert_set()
    }
    fn supports_user_host_grantee(&self) -> bool {
        M.supports_user_host_grantee()
    }
    fn is_table_factor_alias(&self, explicit: bool, kw: &Keyword, parser: &mut Parser<'_>) -> bool {
        !never_an_alias(*kw) && M.is_table_factor_alias(explicit, kw, parser)
    }
    fn is_select_item_alias(&self, explicit: bool, kw: &Keyword, parser: &mut Parser<'_>) -> bool {
        !never_an_alias(*kw) && (explicit || self.is_column_alias(kw, parser))
    }
    fn supports_table_hints(&self) -> bool {
        M.supports_table_hints()
    }
    fn requires_single_line_comment_whitespace(&self) -> bool {
        M.requires_single_line_comment_whitespace()
    }
    fn supports_match_against(&self) -> bool {
        M.supports_match_against()
    }
    fn supports_select_modifiers(&self) -> bool {
        M.supports_select_modifiers()
    }
    fn supports_set_names(&self) -> bool {
        M.supports_set_names()
    }
    fn supports_comma_separated_set_assignments(&self) -> bool {
        M.supports_comma_separated_set_assignments()
    }
    fn supports_update_order_by(&self) -> bool {
        M.supports_update_order_by()
    }
    fn supports_data_type_signed_suffix(&self) -> bool {
        M.supports_data_type_signed_suffix()
    }
    fn supports_cross_join_constraint(&self) -> bool {
        M.supports_cross_join_constraint()
    }
    fn supports_double_ampersand_operator(&self) -> bool {
        M.supports_double_ampersand_operator()
    }
    fn supports_binary_kw_as_cast(&self) -> bool {
        M.supports_binary_kw_as_cast()
    }
    fn supports_comment_optimizer_hint(&self) -> bool {
        M.supports_comment_optimizer_hint()
    }
    fn supports_constraint_keyword_without_name(&self) -> bool {
        M.supports_constraint_keyword_without_name()
    }
    fn supports_key_column_option(&self) -> bool {
        M.supports_key_column_option()
    }
    fn supports_group_by_with_modifier(&self) -> bool {
        M.supports_group_by_with_modifier()
    }
    fn supports_left_associative_joins_without_parens(&self) -> bool {
        M.supports_left_associative_joins_without_parens()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn one(sql: &str) -> String {
        Parser::parse_sql(&SprigMySql, sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .pop()
            .map(|s| s.to_string())
            .unwrap_or_default()
    }

    #[test]
    fn hex_literals_know_how_they_were_written() {
        let sql = "SELECT X'31', 0x31, x'0007', 0x7, (X'3439'), 1";
        let mut s = Parser::parse_sql(&SprigMySql, sql).unwrap();
        let ast::Statement::Query(q) = s.pop().unwrap() else {
            panic!("{sql}")
        };
        let ast::SetExpr::Select(sel) = *q.body else {
            panic!("{sql}")
        };
        let quoted: Vec<bool> = sel
            .projection
            .iter()
            .map(|item| match item {
                ast::SelectItem::UnnamedExpr(Expr::Value(v)) => hex_quoted(v),
                ast::SelectItem::UnnamedExpr(Expr::Nested(e)) => match &**e {
                    Expr::Value(v) => hex_quoted(v),
                    _ => false,
                },
                _ => false,
            })
            .collect();
        assert_eq!(quoted, [true, false, true, false, true, false]);
        // A literal built without a span counts as `0x..`.
        let built = ast::Value::HexStringLiteral("31".into()).with_empty_span();
        assert!(!hex_quoted(&built));
    }

    /// `TRIM(BOTH | LEADING | TRAILING FROM s)`, which Hibernate writes
    /// (SE1294): spaces trimmed, as `TRIM`, `LTRIM`, `RTRIM`.
    #[test]
    fn trim_from_without_a_string_parses() {
        assert_eq!(
            one("SELECT trim(BOTH from c.n) FROM t"),
            "SELECT TRIM(c.n) FROM t"
        );
        assert_eq!(
            one("SELECT TRIM(LEADING FROM ' x ')"),
            "SELECT LTRIM(' x ')"
        );
        assert_eq!(
            one("SELECT trim(trailing from concat(a, 'b')) FROM t"),
            "SELECT RTRIM(concat(a, 'b')) FROM t"
        );
        // The form with a string is the parser's own.
        assert_eq!(
            one("SELECT TRIM(BOTH 'x' FROM 'xax')"),
            "SELECT TRIM(BOTH 'x' FROM 'xax')"
        );
    }

    /// `CHAR(n USING cs)`, which Hibernate writes for its cycle marks
    /// (SE1345).
    #[test]
    fn char_using_parses_as_a_conversion() {
        assert_eq!(
            one("SELECT char(65 using ascii)"),
            "SELECT CONVERT(CHAR(65) USING utf8mb4)"
        );
        assert_eq!(
            one("SELECT CHAR(77, 121 USING utf8mb4) FROM t"),
            "SELECT CONVERT(CHAR(77, 121) USING utf8mb4) FROM t"
        );
        assert_eq!(one("SELECT CHAR(65, 66)"), "SELECT CHAR(65, 66)");
    }

    #[test]
    fn compound_units_and_the_interval_call_parse() {
        assert!(one("SELECT d + INTERVAL '1:30' HOUR_MINUTE FROM t").contains("HOUR_MINUTE"));
        assert!(one("SELECT EXTRACT(YEAR_MONTH FROM d) FROM t").contains("YEAR_MONTH"));
        assert!(one("SELECT DATE_ADD(d, INTERVAL 1 + 1 DAY) FROM t").contains("INTERVAL"));
        assert!(one("SELECT INTERVAL(23, 1, 15, 17, 30)").contains("INTERVAL(23"));
        assert!(one("SELECT INTERVAL (1) DAY + d FROM t").contains("DAY"));
        // MySQL's own rules still apply.
        assert!(one("SELECT 7 DIV 2").contains("DIV"));
        assert!(one("SELECT a FROM t LIMIT 1, 2").contains("LIMIT"));
    }

    /// MySQL's precedence (SE1176): `||` is `OR` at `OR`'s level; `^` above
    /// `*`; unary operators above both; `PIPES_AS_CONCAT`'s `||` (the
    /// engine text's `|/`) between `^` and the unary operators.
    #[test]
    fn mysql_operator_precedence() {
        assert_eq!(one("SELECT 1 || 0 AND 0"), "SELECT 1 OR 0 AND 0");
        assert_eq!(one("SELECT 1 + 1 || 0"), "SELECT 1 + 1 OR 0");
        assert_eq!(one("SELECT 2 * 3 ^ 1"), "SELECT 2 * 3 ^ 1");
        let tree = |sql: &str| {
            let Some(ast::Statement::Query(q)) = Parser::parse_sql(&SprigMySql, sql).unwrap().pop()
            else {
                panic!("{sql}");
            };
            let ast::SetExpr::Select(s) = *q.body else {
                panic!("{sql}");
            };
            let ast::SelectItem::UnnamedExpr(e) = &s.projection[0] else {
                panic!("{sql}");
            };
            format!("{e:?}")
        };
        // `2 * (3 ^ 1)`: the multiplication is outermost.
        assert!(tree("SELECT 2 * 3 ^ 1").contains("op: Multiply"));
        assert!(
            tree("SELECT 2 * 3 ^ 1").find("Multiply") < tree("SELECT 2 * 3 ^ 1").find("BitwiseXor")
        );
        // `(-2) ^ 3`.
        assert!(tree("SELECT -2 ^ 3").starts_with("BinaryOp"));
        // `(1 + 1) OR 0`.
        assert!(tree("SELECT 1 + 1 || 0").contains("op: Or"));
        assert!(tree("SELECT 1 + 1 || 0").starts_with("BinaryOp { left: BinaryOp"));
        // PIPES_AS_CONCAT: `2 * (3 || 4)`, `(-1) || 2`, `2 ^ (3 || 4)`, a
        // chain from the left.
        assert_eq!(one("SELECT 'a' |/ 'b'"), "SELECT concat('a', 'b')");
        assert_eq!(one("SELECT 2 * 3 |/ 4"), "SELECT 2 * concat(3, 4)");
        assert_eq!(one("SELECT -1 |/ 2"), "SELECT concat(-1, 2)");
        assert_eq!(one("SELECT 2 ^ 3 |/ 4"), "SELECT 2 ^ concat(3, 4)");
        assert_eq!(one("SELECT 1 |/ 2 |/ 3"), "SELECT concat(concat(1, 2), 3)");
        // `XOR` below `=` and `AND`, above `OR` (SE1389): `(a > 1) XOR (b < 3)`,
        // `((a AND b) XOR c) OR d`.
        let t = tree("SELECT a > 1 XOR b < 3");
        assert!(t.contains("op: Xor, right: BinaryOp"), "{t}");
        let t = tree("SELECT a AND b XOR c OR d");
        assert!(
            t.starts_with("BinaryOp { left: BinaryOp { left: BinaryOp { left: Identifier"),
            "{t}"
        );
        assert!(t.find("op: And") < t.find("op: Xor") && t.find("op: Xor") < t.find("op: Or"));
        // `BINARY x` casts `x` alone.
        let t = tree("SELECT h LIKE BINARY 'a%' AND h LIKE BINARY '%b'");
        assert!(t.starts_with("BinaryOp { left: Like"), "{t}");
        assert!(t.contains("op: And"), "{t}");
        assert_eq!(
            one("SELECT BINARY 'a' = 'A'"),
            "SELECT CAST('a' AS BINARY) = 'A'"
        );
    }

    /// `GET_FORMAT`'s type argument and `0b..` bit literals (SE2093).
    #[test]
    fn get_format_and_bit_literals_parse() {
        assert_eq!(
            one("SELECT GET_FORMAT(DATE, 'USA'), get_format(datetime, f) FROM t"),
            "SELECT GET_FORMAT('DATE', 'USA'), GET_FORMAT('DATETIME', f) FROM t"
        );
        assert_eq!(one("SELECT 0b101, 0b1 + 1"), "SELECT B'101', B'1' + 1");
        // Names on both servers: `0B1`, `0b2`, `0b`, and a quoted `0b1`.
        assert_eq!(
            one("SELECT 0B1, 0b2, 0b, `0b1` FROM t"),
            "SELECT 0B1, 0b2, 0b, `0b1` FROM t"
        );
        // Any other first argument, or no second one: a syntax error there.
        for (sql, col) in [
            ("SELECT GET_FORMAT(FOO, 'EUR')", 19),
            ("SELECT GET_FORMAT(DATE)", 23),
        ] {
            let e = Parser::parse_sql(&SprigMySql, sql).unwrap_err().to_string();
            assert!(e.contains(&format!("Column: {col}")), "{sql}: {e}");
        }
    }

    /// What both servers refuse and the parser took (SE2090).
    #[test]
    fn double_equals_and_reserved_aliases_are_refused() {
        let err = |sql: &str| {
            Parser::parse_sql(&SprigMySql, sql)
                .err()
                .unwrap_or_else(|| panic!("{sql}: parsed"))
                .to_string()
        };
        assert!(err("SELECT * FROM t WHERE a == 1").contains("Column: 25"));
        for sql in [
            "SELECT * FROM t PROCEDURE",
            "SELECT a FROM t INTO",
            "SELECT a FROM t AS PROCEDURE",
            "SELECT a PROCEDURE FROM t",
            "SELECT 1 AS into",
        ] {
            err(sql);
        }
        // Still names when quoted, and other aliases as before.
        assert_eq!(
            one("SELECT a `procedure` FROM t AS `into`"),
            "SELECT a AS `procedure` FROM t AS `into`"
        );
        assert_eq!(one("SELECT a b FROM t c"), "SELECT a AS b FROM t c");
    }

    #[test]
    fn explain_extended_is_a_verbose_explain() {
        let v =
            Parser::parse_sql(&SprigMySql, "EXPLAIN EXTENDED SELECT a FROM t WHERE b = 1").unwrap();
        assert!(matches!(
            &v[..],
            [ast::Statement::Explain { verbose: true, analyze: false, statement, .. }]
                if matches!(**statement, ast::Statement::Query(_))
        ));
        assert!(matches!(
            &Parser::parse_sql(&SprigMySql, "EXPLAIN SELECT 1").unwrap()[..],
            [ast::Statement::Explain { verbose: false, .. }]
        ));
    }
}
