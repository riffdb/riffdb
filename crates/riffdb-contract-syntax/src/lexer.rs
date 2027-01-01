//! Bounded lexical analysis for contract grammar version 4.

use logos::{Lexer, Logos};

use crate::ast::{Span, Spanned};
use crate::diagnostic::{SyntaxDiagnostic, SyntaxDiagnosticCode, SyntaxDiagnostics};
use crate::limits::{MAX_IDENTIFIER_BYTES, MAX_NESTING_DEPTH, MAX_SOURCE_BYTES, MAX_TOKENS};

/// A token paired with its half-open UTF-8 byte span.
pub(crate) type SpannedToken = Spanned<Token>;

/// Reserved syntax which is deliberately absent from grammar version 4.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) enum DeferredKeyword {
    Module,
    Import,
    Include,
    Query,
    StateMachine,
    Capability,
    Approval,
    Default,
}

/// The complete external token set for contract grammar version 4.
#[derive(Clone, Debug, Eq, Hash, Logos, PartialEq)]
#[allow(clippy::enum_variant_names)] // `fencing_token` is the accepted external keyword.
#[logos(error = LexingError)]
#[logos(skip r"[ \t\r\n\x0C]+")]
#[logos(skip(r"//[^\r\n]*", allow_greedy = true))]
pub(crate) enum Token {
    #[token("contract")]
    Contract,
    #[token("version")]
    Version,
    #[token("entity")]
    Entity,
    #[token("key")]
    Key,
    #[token("field")]
    Field,
    #[token("invariant")]
    Invariant,
    #[token("index")]
    Index,
    #[token("cover")]
    Cover,
    #[token("presence")]
    Presence,
    #[token("text_key")]
    TextKey,
    #[token("binary_utf8_v1")]
    BinaryUtf8V1,
    #[token("unicode_fold_v1")]
    UnicodeFoldV1,
    #[token("unique")]
    Unique,
    #[token("reference")]
    Reference,
    #[token("vector_field")]
    VectorField,
    #[token("text_index")]
    TextIndex,
    #[token("pattern_index")]
    LongPattern,
    #[token("delete_policy")]
    DeletePolicy,
    #[token("no_inbound")]
    NoInbound,
    #[token("restrict")]
    Restrict,
    #[token("cascade")]
    Cascade,
    #[token("relationship")]
    Relationship,
    #[token("using")]
    Using,
    #[token("maximum")]
    Maximum,
    #[token("event")]
    Event,
    #[token("enum")]
    Enum,
    #[token("aggregate")]
    Aggregate,
    #[token("root")]
    Root,
    #[token("child")]
    Child,
    #[token("partition_by")]
    PartitionBy,
    #[token("policy_anchor")]
    PolicyAnchor,
    #[token("conflict_key")]
    ConflictKey,
    #[token("projection")]
    Projection,
    #[token("columnar_projection")]
    ColumnarProjection,
    #[token("source")]
    Source,
    #[token("where")]
    Where,
    #[token("measure")]
    Measure,
    #[token("count")]
    Count,
    #[token("sum")]
    Sum,
    #[token("frontier")]
    Frontier,
    #[token("transactionally_ordered")]
    TransactionallyOrdered,
    #[token("command")]
    Command,
    #[token("bulk")]
    Bulk,
    #[token("reimport")]
    Reimport,
    #[token("reconstitute")]
    Reconstitute,
    #[token("for")]
    For,
    #[token("workflow")]
    Workflow,
    #[token("state")]
    State,
    #[token("initial")]
    Initial,
    #[token("transition")]
    Transition,
    #[token("from")]
    From,
    #[token("to")]
    To,
    #[token("lease")]
    Lease,
    #[token("claim")]
    Claim,
    #[token("renew")]
    Renew,
    #[token("release")]
    Release,
    #[token("expire")]
    Expire,
    #[token("fence")]
    Fence,
    #[token("owner")]
    Owner,
    #[token("expires_at")]
    ExpiresAt,
    #[token("fencing_token")]
    FencingToken,
    #[token("attempts")]
    Attempts,
    #[token("duration_seconds")]
    DurationSeconds,
    #[token("service")]
    Service,
    #[token("uuid_v7")]
    UuidV7,
    #[token("transaction_time")]
    TransactionTime,
    #[token("on")]
    On,
    #[token("revision")]
    Revision,
    #[token("stale")]
    Stale,
    #[token("illegal")]
    Illegal,
    #[token("unavailable")]
    Unavailable,
    #[token("invalid")]
    Invalid,
    #[token("exhausted")]
    Exhausted,
    #[token("expired")]
    Expired,
    #[token("active")]
    Active,
    #[token("input")]
    Input,
    #[token("aggregate_bytes")]
    AggregateBytes,
    #[token("idempotency_key")]
    IdempotencyKey,
    #[token("read")]
    Read,
    #[token("mutate")]
    Mutate,
    #[token("create")]
    Create,
    #[token("init_or_mutate")]
    InitOrMutate,
    #[token("observe_or_initialize")]
    ObserveOrInitialize,
    #[token("decide")]
    Decide,
    #[token("apply")]
    Apply,
    #[token("no_effect")]
    NoEffect,
    #[token("reject")]
    Reject,
    #[token("initialize")]
    Initialize,
    #[token("as")]
    As,
    #[token("else")]
    Else,
    #[token("require")]
    Require,
    #[token("set")]
    Set,
    #[token("overwrite")]
    Overwrite,
    #[token("checked_by")]
    CheckedBy,
    #[token("embed")]
    Embed,
    #[token("emit")]
    Emit,
    #[token("return")]
    Return,
    #[token("reveals")]
    Reveals,
    #[token("principal")]
    Principal,
    #[token("fact")]
    Fact,
    #[token("row")]
    Row,
    #[token("policy")]
    Policy,
    #[token("allow")]
    Allow,
    #[token("when")]
    When,
    #[token("update")]
    Update,
    #[token("delete")]
    Delete,
    #[token("in")]
    In,
    #[token("is")]
    Is,
    #[token("not")]
    Not,
    #[token("exists")]
    Exists,
    #[token("coalesce")]
    Coalesce,
    #[token("apply_patch")]
    ApplyPatch,
    #[token("role")]
    Role,
    #[token("saga")]
    Saga,
    #[token("execution_role")]
    ExecutionRole,
    #[token("step")]
    Step,
    #[token("compensate")]
    Compensate,

    #[token("bool")]
    Bool,
    #[token("i64")]
    I64,
    #[token("u64")]
    U64,
    #[token("timestamp")]
    Timestamp,
    #[token("date")]
    Date,
    #[token("uuid")]
    Uuid,
    #[token("decimal")]
    Decimal,
    #[token("money")]
    Money,
    #[token("string")]
    String,
    #[token("bytes")]
    Bytes,
    #[token("vector")]
    Vector,
    #[token("optional")]
    Optional,
    #[token("list")]
    List,

    #[token("true")]
    True,
    #[token("false")]
    False,
    #[token("null")]
    Null,

    #[token("{")]
    LeftBrace,
    #[token("}")]
    RightBrace,
    #[token("(")]
    LeftParen,
    #[token(")")]
    RightParen,
    #[token("<=")]
    LessEqual,
    #[token(">=")]
    GreaterEqual,
    #[token("->")]
    Arrow,
    #[token("=>")]
    FatArrow,
    #[token("==")]
    EqualEqual,
    #[token("!=")]
    BangEqual,
    #[token("&&")]
    AndAnd,
    #[token("||")]
    OrOr,
    #[token("??")]
    QuestionQuestion,
    #[token("<")]
    Less,
    #[token(">")]
    Greater,
    #[token(",")]
    Comma,
    #[token(":")]
    Colon,
    #[token(".")]
    Dot,
    #[token("=")]
    Equal,
    #[token("!")]
    Bang,
    #[token("-")]
    Minus,
    #[token("*")]
    Star,
    #[token("/")]
    Slash,
    #[token("+")]
    Plus,

    #[regex(r"[0-9]+\.\.[0-9]+", owned_range)]
    UIntRange((String, String)),
    #[regex(r"[0-9]+\.[0-9]+", owned_slice)]
    FixedDecimalLiteral(String),
    #[regex(r"[0-9]+", owned_slice)]
    UIntLiteral(String),
    #[token("\"", scan_json_string)]
    StringLiteral(String),
    #[regex(r"[A-Za-z_][A-Za-z0-9_]*", bounded_identifier)]
    Identifier(String),

    #[token("module", |_| DeferredKeyword::Module)]
    #[token("import", |_| DeferredKeyword::Import)]
    #[token("include", |_| DeferredKeyword::Include)]
    #[token("query", |_| DeferredKeyword::Query)]
    #[token("state_machine", |_| DeferredKeyword::StateMachine)]
    #[token("capability", |_| DeferredKeyword::Capability)]
    #[token("approval", |_| DeferredKeyword::Approval)]
    #[token("default", |_| DeferredKeyword::Default)]
    Deferred(DeferredKeyword),

    #[token("/*", consume_block_comment)]
    UnsupportedBlockComment,

    // These patterns consume malformed numeric spellings as one lexical error
    // instead of leaking fragments into parser diagnostics.
    #[regex(r"[0-9]+\.")]
    #[regex(r"\.[0-9]+")]
    #[regex(r"[0-9]+(?:\.[0-9]+)?[A-Za-z_][A-Za-z0-9_]*")]
    InvalidNumericLiteral,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum LexingError {
    #[default]
    Invalid,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Delimiter {
    Brace,
    Paren,
    TypeArgument,
}

/// Lexes one source document and applies all lexer-owned safety bounds.
///
/// Lexical failures are fail-fast. Parser diagnostics may aggregate later, but
/// malformed literal text and Logos errors never become public diagnostic text.
pub(crate) fn lex(source: &str) -> Result<Vec<SpannedToken>, SyntaxDiagnostics> {
    if source.len() > MAX_SOURCE_BYTES {
        return Err(single_diagnostic(
            SyntaxDiagnosticCode::SourceLimit,
            bounded_source_span(source),
        ));
    }

    let mut lexer = Token::lexer(source);
    let mut tokens = Vec::new();
    let mut delimiters = Vec::with_capacity(MAX_NESTING_DEPTH);
    let mut unary_depth = 0_usize;

    while let Some(result) = lexer.next() {
        let logos_span = lexer.span();
        let span = Span::new(logos_span.start, logos_span.end)
            .ok_or_else(|| single_diagnostic(SyntaxDiagnosticCode::SourceLimit, Span::ZERO))?;
        let token = match result {
            Ok(token) => token,
            Err(LexingError::Invalid) => {
                return Err(single_diagnostic(SyntaxDiagnosticCode::InvalidToken, span));
            }
        };

        if matches!(token, Token::Deferred(_) | Token::UnsupportedBlockComment) {
            return Err(single_diagnostic(
                SyntaxDiagnosticCode::UnsupportedSyntax,
                span,
            ));
        }
        if matches!(token, Token::InvalidNumericLiteral) {
            return Err(single_diagnostic(SyntaxDiagnosticCode::InvalidToken, span));
        }
        if tokens.len() == MAX_TOKENS {
            return Err(single_diagnostic(SyntaxDiagnosticCode::NodeLimit, span));
        }

        if matches!(token, Token::Bang | Token::Minus) {
            unary_depth += 1;
            if unary_depth > MAX_NESTING_DEPTH {
                return Err(single_diagnostic(SyntaxDiagnosticCode::NestingLimit, span));
            }
        } else {
            unary_depth = 0;
        }
        update_nesting(&token, tokens.last(), span, &mut delimiters)?;
        tokens.push(Spanned::new(token, span));
    }

    Ok(tokens)
}

fn update_nesting(
    token: &Token,
    previous: Option<&SpannedToken>,
    span: Span,
    delimiters: &mut Vec<Delimiter>,
) -> Result<(), SyntaxDiagnostics> {
    let opening = match token {
        Token::LeftBrace => Some(Delimiter::Brace),
        Token::LeftParen => Some(Delimiter::Paren),
        Token::Less if previous.is_some_and(|previous| opens_type_arguments(&previous.value)) => {
            Some(Delimiter::TypeArgument)
        }
        _ => None,
    };

    if let Some(delimiter) = opening {
        if delimiters.len() == MAX_NESTING_DEPTH {
            return Err(single_diagnostic(SyntaxDiagnosticCode::NestingLimit, span));
        }
        delimiters.push(delimiter);
        return Ok(());
    }

    let closing = match token {
        Token::RightBrace => Some(Delimiter::Brace),
        Token::RightParen => Some(Delimiter::Paren),
        Token::Greater if delimiters.last() == Some(&Delimiter::TypeArgument) => {
            Some(Delimiter::TypeArgument)
        }
        _ => None,
    };
    if closing.is_some_and(|delimiter| delimiters.last() == Some(&delimiter)) {
        delimiters.pop();
    }
    Ok(())
}

const fn opens_type_arguments(token: &Token) -> bool {
    matches!(
        token,
        Token::Decimal
            | Token::Money
            | Token::String
            | Token::Bytes
            | Token::Vector
            | Token::Optional
            | Token::List
    )
}

fn single_diagnostic(code: SyntaxDiagnosticCode, span: Span) -> SyntaxDiagnostics {
    SyntaxDiagnostics::single(SyntaxDiagnostic::new(code, span))
}

fn bounded_source_span(source: &str) -> Span {
    let end = source.len().min(MAX_SOURCE_BYTES);
    Span::new(0, end).unwrap_or(Span::ZERO)
}

fn owned_slice(lexer: &mut Lexer<'_, Token>) -> String {
    lexer.slice().to_owned()
}

fn owned_range(lexer: &mut Lexer<'_, Token>) -> (String, String) {
    let (minimum, maximum) = lexer
        .slice()
        .split_once("..")
        .expect("range token always contains one delimiter");
    (minimum.to_owned(), maximum.to_owned())
}

fn bounded_identifier(lexer: &mut Lexer<'_, Token>) -> Result<String, LexingError> {
    if lexer.slice().len() > MAX_IDENTIFIER_BYTES {
        return Err(LexingError::Invalid);
    }
    Ok(lexer.slice().to_owned())
}

fn consume_block_comment(lexer: &mut Lexer<'_, Token>) {
    let remainder = lexer.remainder();
    let bytes_to_consume = remainder
        .find("*/")
        .map_or(remainder.len(), |offset| offset + 2);
    lexer.bump(bytes_to_consume);
}

fn scan_json_string(lexer: &mut Lexer<'_, Token>) -> Result<String, LexingError> {
    let remainder = lexer.remainder().as_bytes();
    let mut offset = 0;
    let mut valid = true;

    while offset < remainder.len() {
        match remainder[offset] {
            b'"' => {
                lexer.bump(offset + 1);
                return if valid {
                    Ok(lexer.slice().to_owned())
                } else {
                    Err(LexingError::Invalid)
                };
            }
            b'\\' => {
                let Some(escaped) = remainder.get(offset + 1).copied() else {
                    lexer.bump(remainder.len());
                    return Err(LexingError::Invalid);
                };
                match escaped {
                    b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => {
                        offset += 2;
                    }
                    b'u' => {
                        let hex_end = offset.saturating_add(6);
                        if hex_end <= remainder.len()
                            && remainder[offset + 2..hex_end]
                                .iter()
                                .all(u8::is_ascii_hexdigit)
                        {
                            offset = hex_end;
                        } else {
                            valid = false;
                            offset = (offset + 2).min(remainder.len());
                        }
                    }
                    _ => {
                        valid = false;
                        offset += 2;
                    }
                }
            }
            byte if byte <= 0x1f => {
                valid = false;
                offset += 1;
            }
            _ => offset += 1,
        }
    }

    lexer.bump(remainder.len());
    Err(LexingError::Invalid)
}

#[cfg(test)]
mod tests;

impl Token {
    pub(crate) fn diagnostic_category(&self) -> &'static str {
        match self {
            Self::Contract => "contract",
            Self::Version => "version",
            Self::Entity => "entity",
            Self::Key => "key",
            Self::Field => "field",
            Self::Invariant => "invariant",
            Self::Index => "index",
            Self::Cover => "cover",
            Self::Presence => "presence",
            Self::TextKey => "text_key",
            Self::BinaryUtf8V1 => "binary_utf8_v1",
            Self::UnicodeFoldV1 => "unicode_fold_v1",
            Self::Unique => "unique",
            Self::Reference => "reference",
            Self::VectorField => "vector_field",
            Self::TextIndex => "text_index",
            Self::LongPattern => "pattern_index",
            Self::DeletePolicy => "delete_policy",
            Self::NoInbound => "no_inbound",
            Self::Restrict => "restrict",
            Self::Cascade => "cascade",
            Self::Relationship => "relationship",
            Self::Using => "using",
            Self::Maximum => "maximum",
            Self::Event => "event",
            Self::Enum => "enum",
            Self::Aggregate => "aggregate",
            Self::Root => "root",
            Self::Child => "child",
            Self::PartitionBy => "partition_by",
            Self::PolicyAnchor => "policy_anchor",
            Self::ConflictKey => "conflict_key",
            Self::Projection => "projection",
            Self::ColumnarProjection => "columnar_projection",
            Self::Source => "source",
            Self::Where => "where",
            Self::Measure => "measure",
            Self::Count => "count",
            Self::Sum => "sum",
            Self::Frontier => "frontier",
            Self::TransactionallyOrdered => "transactionally_ordered",
            Self::Command => "command",
            Self::Bulk => "bulk",
            Self::Reimport => "reimport",
            Self::Reconstitute => "reconstitute",
            Self::For => "for",
            Self::Workflow => "workflow",
            Self::State => "state",
            Self::Initial => "initial",
            Self::Transition => "transition",
            Self::From => "from",
            Self::To => "to",
            Self::Lease => "lease",
            Self::Claim => "claim",
            Self::Renew => "renew",
            Self::Release => "release",
            Self::Expire => "expire",
            Self::Fence => "fence",
            Self::Owner => "owner",
            Self::ExpiresAt => "expires_at",
            Self::FencingToken => "fencing_token",
            Self::Attempts => "attempts",
            Self::DurationSeconds => "duration_seconds",
            Self::Service => "service",
            Self::UuidV7 => "uuid_v7",
            Self::TransactionTime => "transaction_time",
            Self::On => "on",
            Self::Revision => "revision",
            Self::Stale => "stale",
            Self::Illegal => "illegal",
            Self::Unavailable => "unavailable",
            Self::Invalid => "invalid",
            Self::Exhausted => "exhausted",
            Self::Expired => "expired",
            Self::Active => "active",
            Self::Input => "input",
            Self::AggregateBytes => "aggregate_bytes",
            Self::IdempotencyKey => "idempotency_key",
            Self::Read => "read",
            Self::Mutate => "mutate",
            Self::Create => "create",
            Self::InitOrMutate => "init_or_mutate",
            Self::ObserveOrInitialize => "observe_or_initialize",
            Self::Decide => "decide",
            Self::Apply => "apply",
            Self::NoEffect => "no_effect",
            Self::Reject => "reject",
            Self::Initialize => "initialize",
            Self::As => "as",
            Self::Else => "else",
            Self::Require => "require",
            Self::Set => "set",
            Self::Overwrite => "overwrite",
            Self::CheckedBy => "checked_by",
            Self::Embed => "embed",
            Self::Emit => "emit",
            Self::Return => "return",
            Self::Reveals => "reveals",
            Self::Principal => "principal",
            Self::Fact => "fact",
            Self::Row => "row",
            Self::Policy => "policy",
            Self::Allow => "allow",
            Self::When => "when",
            Self::Update => "update",
            Self::Delete => "delete",
            Self::In => "in",
            Self::Is => "is",
            Self::Not => "not",
            Self::Exists => "exists",
            Self::Coalesce => "coalesce",
            Self::ApplyPatch => "apply_patch",
            Self::Role => "role",
            Self::Saga => "saga",
            Self::ExecutionRole => "execution_role",
            Self::Step => "step",
            Self::Compensate => "compensate",
            Self::Bool => "bool",
            Self::I64 => "i64",
            Self::U64 => "u64",
            Self::Timestamp => "timestamp",
            Self::Date => "date",
            Self::Uuid => "uuid",
            Self::Decimal => "decimal",
            Self::Money => "money",
            Self::String => "string",
            Self::Bytes => "bytes",
            Self::Vector => "vector",
            Self::Optional => "optional",
            Self::List => "list",
            Self::True => "true",
            Self::False => "false",
            Self::Null => "null",
            Self::LeftBrace => "{",
            Self::RightBrace => "}",
            Self::LeftParen => "(",
            Self::RightParen => ")",
            Self::LessEqual => "<=",
            Self::GreaterEqual => ">=",
            Self::Arrow => "->",
            Self::FatArrow => "=>",
            Self::EqualEqual => "==",
            Self::BangEqual => "!=",
            Self::AndAnd => "&&",
            Self::OrOr => "||",
            Self::QuestionQuestion => "??",
            Self::Less => "<",
            Self::Greater => ">",
            Self::Comma => ",",
            Self::Colon => ":",
            Self::Dot => ".",
            Self::Equal => "=",
            Self::Bang => "!",
            Self::Minus => "-",
            Self::Star => "*",
            Self::Slash => "/",
            Self::Plus => "+",
            Self::UIntRange(..) => "integer range",
            Self::FixedDecimalLiteral(..) => "decimal literal",
            Self::UIntLiteral(..) => "integer literal",
            Self::StringLiteral(..) => "string literal",
            Self::Identifier(..) => "identifier",
            Self::Deferred(..) => "deferred keyword",
            Self::UnsupportedBlockComment => "block comment",
            Self::InvalidNumericLiteral => "invalid numeric literal",
        }
    }
}
