//! ADR-0174 long-value exact wildcard semantics.

use sha2::{Digest, Sha256};

/// Maximum authoritative UTF-8 source bytes admitted by `long_pattern_v1`.
pub const MAX_LONG_PATTERN_SOURCE_BYTES_V1: usize = 8_000;
/// Frozen maximum expansion of an 8,000-byte source under `unicode_fold_v1`.
pub const MAX_LONG_PATTERN_MATCHED_BYTES_V1: usize = 144_000;
/// Maximum submitted pattern bytes.
pub const MAX_LONG_PATTERN_QUERY_BYTES_V1: usize = 8_000;
/// Maximum wildcard atoms after profile transformation.
pub const MAX_LONG_PATTERN_ATOMS_V1: usize = 144_000;
/// Maximum compiler-declared provider rows in one partition.
pub const MAX_LONG_PATTERN_ROWS_PER_PARTITION_V1: u32 = 65_535;

/// Complete independent resource bounds shared by contracts, providers and query plans.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LongPatternBoundsV1 {
    source_bytes: u32,
    matched_bytes: u32,
    rows: u32,
    total_matched_bytes: u64,
    distinct_grams: u32,
    postings: u64,
    postings_bytes: u64,
    grams_per_row: u32,
    pattern_bytes: u32,
    wildcard_atoms: u32,
    literal_runs: u32,
    candidates: u32,
    verification_bytes: u64,
    results: u32,
}

impl LongPatternBoundsV1 {
    /// Constructs one fully checked bound set.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        source_bytes: u32,
        matched_bytes: u32,
        rows: u32,
        total_matched_bytes: u64,
        distinct_grams: u32,
        postings: u64,
        postings_bytes: u64,
        grams_per_row: u32,
        pattern_bytes: u32,
        wildcard_atoms: u32,
        literal_runs: u32,
        candidates: u32,
        verification_bytes: u64,
        results: u32,
    ) -> Result<Self, LongPatternBoundsErrorV1> {
        let bounds = Self {
            source_bytes,
            matched_bytes,
            rows,
            total_matched_bytes,
            distinct_grams,
            postings,
            postings_bytes,
            grams_per_row,
            pattern_bytes,
            wildcard_atoms,
            literal_runs,
            candidates,
            verification_bytes,
            results,
        };
        if source_bytes == 0
            || source_bytes as usize > MAX_LONG_PATTERN_SOURCE_BYTES_V1
            || matched_bytes == 0
            || matched_bytes as usize > MAX_LONG_PATTERN_MATCHED_BYTES_V1
            || rows == 0
            || rows > MAX_LONG_PATTERN_ROWS_PER_PARTITION_V1
            || total_matched_bytes == 0
            || distinct_grams == 0
            || postings == 0
            || postings_bytes == 0
            || grams_per_row == 0
            || pattern_bytes == 0
            || pattern_bytes as usize > MAX_LONG_PATTERN_QUERY_BYTES_V1
            || wildcard_atoms == 0
            || wildcard_atoms as usize > MAX_LONG_PATTERN_ATOMS_V1
            || literal_runs == 0
            || candidates == 0
            || candidates > rows
            || verification_bytes == 0
            || results == 0
            || results > candidates
        {
            return Err(LongPatternBoundsErrorV1);
        }
        Ok(bounds)
    }
    /// Maximum source bytes.
    #[must_use]
    pub const fn source_bytes(self) -> u32 {
        self.source_bytes
    }
    /// Maximum matched bytes per row.
    #[must_use]
    pub const fn matched_bytes(self) -> u32 {
        self.matched_bytes
    }
    /// Maximum rows per partition.
    #[must_use]
    pub const fn rows(self) -> u32 {
        self.rows
    }
    /// Maximum total retained matched bytes.
    #[must_use]
    pub const fn total_matched_bytes(self) -> u64 {
        self.total_matched_bytes
    }
    /// Maximum distinct grams.
    #[must_use]
    pub const fn distinct_grams(self) -> u32 {
        self.distinct_grams
    }
    /// Maximum posting entries.
    #[must_use]
    pub const fn postings(self) -> u64 {
        self.postings
    }
    /// Maximum encoded posting bytes.
    #[must_use]
    pub const fn postings_bytes(self) -> u64 {
        self.postings_bytes
    }
    /// Maximum grams retained per row.
    #[must_use]
    pub const fn grams_per_row(self) -> u32 {
        self.grams_per_row
    }
    /// Maximum submitted pattern bytes.
    #[must_use]
    pub const fn pattern_bytes(self) -> u32 {
        self.pattern_bytes
    }
    /// Maximum transformed wildcard atoms.
    #[must_use]
    pub const fn wildcard_atoms(self) -> u32 {
        self.wildcard_atoms
    }
    /// Maximum literal runs in one wildcard pattern.
    #[must_use]
    pub const fn literal_runs(self) -> u32 {
        self.literal_runs
    }
    /// Maximum candidates verified by one query.
    #[must_use]
    pub const fn candidates(self) -> u32 {
        self.candidates
    }
    /// Maximum matched bytes verified by one query.
    #[must_use]
    pub const fn verification_bytes(self) -> u64 {
        self.verification_bytes
    }
    /// Maximum released results.
    #[must_use]
    pub const fn results(self) -> u32 {
        self.results
    }
}

/// A bound set was zero, inconsistent, or above a fixed ceiling.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct LongPatternBoundsErrorV1;

/// Frozen matching profile.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[repr(u8)]
pub enum LongPatternProfileV1 {
    /// Compare canonical UTF-8 directly.
    BinaryUtf8V1 = 1,
    /// Apply the frozen Unicode fold before comparison.
    UnicodeFoldV1 = 2,
}

impl LongPatternProfileV1 {
    /// Decodes a stable profile discriminant.
    #[must_use]
    pub const fn from_discriminant(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::BinaryUtf8V1),
            2 => Some(Self::UnicodeFoldV1),
            _ => None,
        }
    }

    /// Produces the exact retained matched form.
    #[must_use]
    pub fn matched_form(self, value: &str) -> String {
        match self {
            Self::BinaryUtf8V1 => value.to_owned(),
            Self::UnicodeFoldV1 => crate::unicode_fold_v1(value),
        }
    }
}

/// Closed public operator inventory.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[repr(u8)]
pub enum LongPatternOperatorV1 {
    /// Whole-value equality under the declared profile.
    Equals = 1,
    /// Literal prefix under the declared profile.
    StartsWith = 2,
    /// Literal suffix under the declared profile.
    EndsWith = 3,
    /// Literal substring under the declared profile.
    Contains = 4,
    /// SQL-like `%` and `_` matching under binary UTF-8.
    Like = 5,
    /// SQL-like matching under `unicode_fold_v1`.
    ILike = 6,
    /// Authorized-universe difference against `Like`.
    NotLike = 7,
    /// Authorized-universe difference against `ILike`.
    NotILike = 8,
    /// Linear-time Thompson NFA regular expression matching (`ADR-0339`).
    MatchesRegex = 9,
}

/// Maximum regular-expression pattern bytes admitted by `MatchesRegex` (`ADR-0339`).
pub const MAX_REGEX_PATTERN_BYTES_V1: usize = 1_024;
/// Maximum Thompson NFA states admitted for one regular expression (`ADR-0339`).
pub const MAX_REGEX_NFA_STATES_V1: usize = 256;

impl LongPatternOperatorV1 {
    /// Decodes a stable operator discriminant.
    #[must_use]
    pub const fn from_discriminant(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Equals),
            2 => Some(Self::StartsWith),
            3 => Some(Self::EndsWith),
            4 => Some(Self::Contains),
            5 => Some(Self::Like),
            6 => Some(Self::ILike),
            7 => Some(Self::NotLike),
            8 => Some(Self::NotILike),
            9 => Some(Self::MatchesRegex),
            _ => None,
        }
    }

    /// Whether the operator interprets wildcard syntax.
    #[must_use]
    pub const fn is_wildcard(self) -> bool {
        matches!(
            self,
            Self::Like | Self::ILike | Self::NotLike | Self::NotILike
        )
    }

    /// Whether the operator compiles a regular expression to a Thompson NFA.
    #[must_use]
    pub const fn is_regex(self) -> bool {
        matches!(self, Self::MatchesRegex)
    }

    /// Whether matching uses the Unicode-fold profile regardless of storage profile.
    #[must_use]
    pub const fn is_case_insensitive(self) -> bool {
        matches!(self, Self::ILike | Self::NotILike)
    }

    /// Whether result formation is an authorized positive-universe difference.
    #[must_use]
    pub const fn is_negated(self) -> bool {
        matches!(self, Self::NotLike | Self::NotILike)
    }
}

/// One compiled wildcard atom. This is process-local semantic state, not a durable codec.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PatternAtomV1 {
    Literal(char),
    One,
    Many,
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum RegexCharMatcherV1 {
    Exact(char),
    Any,
    Digit,
    Word,
    Space,
    Class {
        negated: bool,
        ranges: Vec<(char, char)>,
    },
}

impl RegexCharMatcherV1 {
    fn matches(&self, ch: char) -> bool {
        match self {
            Self::Exact(expected) => *expected == ch,
            Self::Any => ch != '\n',
            Self::Digit => ch.is_ascii_digit(),
            Self::Word => ch.is_ascii_alphanumeric() || ch == '_',
            Self::Space => ch.is_whitespace(),
            Self::Class { negated, ranges } => {
                let hit = ranges.iter().any(|(start, end)| *start <= ch && ch <= *end);
                if *negated { !hit } else { hit }
            }
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum ThompsonStateV1 {
    Match {
        matcher: RegexCharMatcherV1,
        next: usize,
    },
    Split {
        out1: usize,
        out2: usize,
    },
    Jump {
        target: usize,
    },
    AssertStart {
        out: usize,
    },
    AssertEnd {
        out: usize,
    },
    Accept,
}

/// Backtracking-free Thompson NFA compiled from a bounded regular expression (`ADR-0339`).
#[derive(Clone, Debug, Eq, PartialEq)]
struct CompiledThompsonNfaV1 {
    start_state: usize,
    states: Vec<ThompsonStateV1>,
}

/// Checked pattern with bounded transformed atoms and mandatory gram hints.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CompiledLongPatternV1 {
    operator: LongPatternOperatorV1,
    profile: LongPatternProfileV1,
    literal: Option<String>,
    atoms: Vec<PatternAtomV1>,
    regex_nfa: Option<CompiledThompsonNfaV1>,
    mandatory_grams: Vec<[u8; 3]>,
}

impl CompiledLongPatternV1 {
    /// Compiles one bounded literal or wildcard pattern.
    pub fn compile(
        operator: LongPatternOperatorV1,
        declared_profile: LongPatternProfileV1,
        source: &str,
    ) -> Result<Self, LongPatternErrorV1> {
        Self::compile_with_limits(
            operator,
            declared_profile,
            source,
            MAX_LONG_PATTERN_QUERY_BYTES_V1,
            MAX_LONG_PATTERN_MATCHED_BYTES_V1,
            MAX_LONG_PATTERN_ATOMS_V1,
            MAX_LONG_PATTERN_ATOMS_V1,
        )
    }

    /// Compiles against the exact immutable bounds declared by one provider.
    pub fn compile_bounded(
        operator: LongPatternOperatorV1,
        declared_profile: LongPatternProfileV1,
        source: &str,
        bounds: LongPatternBoundsV1,
    ) -> Result<Self, LongPatternErrorV1> {
        Self::compile_with_limits(
            operator,
            declared_profile,
            source,
            bounds.pattern_bytes() as usize,
            bounds.matched_bytes() as usize,
            bounds.wildcard_atoms() as usize,
            bounds.literal_runs() as usize,
        )
    }

    fn compile_with_limits(
        operator: LongPatternOperatorV1,
        declared_profile: LongPatternProfileV1,
        source: &str,
        pattern_bytes: usize,
        matched_bytes: usize,
        wildcard_atoms: usize,
        literal_runs: usize,
    ) -> Result<Self, LongPatternErrorV1> {
        if source.is_empty() || source.len() > pattern_bytes {
            return Err(LongPatternErrorV1::PatternBytes);
        }
        let profile = if operator.is_case_insensitive() {
            LongPatternProfileV1::UnicodeFoldV1
        } else {
            declared_profile
        };
        if operator.is_regex() {
            if source.len() > MAX_REGEX_PATTERN_BYTES_V1 {
                return Err(LongPatternErrorV1::PatternBytes);
            }
            let (nfa, mandatory_grams) = compile_thompson_regex_v1(source, profile)?;
            return Ok(Self {
                operator,
                profile,
                literal: None,
                atoms: Vec::new(),
                regex_nfa: Some(nfa),
                mandatory_grams,
            });
        }
        if !operator.is_wildcard() {
            let literal = profile.matched_form(source);
            if literal.len() > matched_bytes {
                return Err(LongPatternErrorV1::MatchedBytes);
            }
            let mandatory_grams = distinct_grams(literal.as_bytes());
            return Ok(Self {
                operator,
                profile,
                literal: Some(literal),
                atoms: Vec::new(),
                regex_nfa: None,
                mandatory_grams,
            });
        }

        let runs = parse_wildcard_runs(source)?;
        if runs.len() > literal_runs {
            return Err(LongPatternErrorV1::PatternAtoms);
        }
        let mut atoms = Vec::new();
        let mut mandatory_grams = Vec::new();
        for run in runs {
            match run {
                PatternRunV1::Literal(value) => {
                    let matched = profile.matched_form(&value);
                    mandatory_grams.extend(distinct_grams(matched.as_bytes()));
                    atoms.extend(matched.chars().map(PatternAtomV1::Literal));
                }
                PatternRunV1::One => atoms.push(PatternAtomV1::One),
                PatternRunV1::Many => {
                    if !matches!(atoms.last(), Some(PatternAtomV1::Many)) {
                        atoms.push(PatternAtomV1::Many);
                    }
                }
            }
            if atoms.len() > wildcard_atoms {
                return Err(LongPatternErrorV1::PatternAtoms);
            }
        }
        mandatory_grams.sort_unstable();
        mandatory_grams.dedup();
        Ok(Self {
            operator,
            profile,
            literal: None,
            atoms,
            regex_nfa: None,
            mandatory_grams,
        })
    }

    /// Exact operator selected by the compiled query.
    #[must_use]
    pub const fn operator(&self) -> LongPatternOperatorV1 {
        self.operator
    }

    /// Effective matching profile.
    #[must_use]
    pub const fn profile(&self) -> LongPatternProfileV1 {
        self.profile
    }

    /// Ordered distinct mandatory literal grams. Empty means bounded provider scan.
    #[must_use]
    pub fn mandatory_grams(&self) -> &[[u8; 3]] {
        &self.mandatory_grams
    }

    /// Verifies one already-profiled retained value exactly.
    #[must_use]
    pub fn matches_matched(&self, matched: &str) -> bool {
        if let Some(ref nfa) = self.regex_nfa {
            return nfa.find_first_span(matched).is_some();
        }
        let positive = match (self.operator, self.literal.as_deref()) {
            (LongPatternOperatorV1::Equals, Some(literal)) => matched == literal,
            (LongPatternOperatorV1::StartsWith, Some(literal)) => matched.starts_with(literal),
            (LongPatternOperatorV1::EndsWith, Some(literal)) => matched.ends_with(literal),
            (LongPatternOperatorV1::Contains, Some(literal)) => matched.contains(literal),
            _ => wildcard_matches(&self.atoms, matched),
        };
        if self.operator.is_negated() {
            !positive
        } else {
            positive
        }
    }

    /// Finds the first matched byte span `(start_byte, end_byte)` in an already-profiled string.
    #[must_use]
    pub fn find_first_match_span(&self, matched: &str) -> Option<(usize, usize)> {
        if let Some(ref nfa) = self.regex_nfa {
            return nfa.find_first_span(matched);
        }
        match (self.operator, self.literal.as_deref()) {
            (LongPatternOperatorV1::Equals, Some(literal)) if matched == literal => {
                Some((0, matched.len()))
            }
            (LongPatternOperatorV1::StartsWith, Some(literal)) if matched.starts_with(literal) => {
                Some((0, literal.len()))
            }
            (LongPatternOperatorV1::EndsWith, Some(literal)) if matched.ends_with(literal) => {
                Some((matched.len() - literal.len(), matched.len()))
            }
            (LongPatternOperatorV1::Contains, Some(literal)) => matched
                .find(literal)
                .map(|start| (start, start + literal.len())),
            _ => {
                if self.matches_matched(matched) {
                    Some((0, matched.len()))
                } else {
                    None
                }
            }
        }
    }

    /// Applies the effective profile and verifies one source value.
    #[must_use]
    pub fn matches_source(&self, source: &str) -> bool {
        self.matches_matched(&self.profile.matched_form(source))
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
enum PatternRunV1 {
    Literal(String),
    One,
    Many,
}

fn parse_wildcard_runs(source: &str) -> Result<Vec<PatternRunV1>, LongPatternErrorV1> {
    let mut runs = Vec::new();
    let mut literal = String::new();
    let mut chars = source.chars();
    while let Some(character) = chars.next() {
        match character {
            '\\' => {
                let escaped = chars.next().ok_or(LongPatternErrorV1::InvalidEscape)?;
                if !matches!(escaped, '%' | '_' | '\\') {
                    return Err(LongPatternErrorV1::InvalidEscape);
                }
                literal.push(escaped);
            }
            '%' | '_' => {
                if !literal.is_empty() {
                    runs.push(PatternRunV1::Literal(std::mem::take(&mut literal)));
                }
                runs.push(if character == '%' {
                    PatternRunV1::Many
                } else {
                    PatternRunV1::One
                });
            }
            _ => literal.push(character),
        }
    }
    if !literal.is_empty() {
        runs.push(PatternRunV1::Literal(literal));
    }
    Ok(runs)
}

fn wildcard_matches(atoms: &[PatternAtomV1], matched: &str) -> bool {
    let value = matched.chars().collect::<Vec<_>>();
    let mut segments: Vec<&[PatternAtomV1]> = Vec::new();
    let mut start = 0_usize;
    let mut has_star = false;
    for (idx, atom) in atoms.iter().enumerate() {
        if matches!(atom, PatternAtomV1::Many) {
            has_star = true;
            segments.push(&atoms[start..idx]);
            start = idx + 1;
        }
    }
    segments.push(&atoms[start..]);
    if !has_star {
        return value.len() == segments[0].len() && segment_matches_at(&value, 0, segments[0]);
    }
    let first = segments[0];
    let last = segments[segments.len() - 1];
    if value.len() < first.len().saturating_add(last.len()) {
        return false;
    }
    if !segment_matches_at(&value, 0, first)
        || !segment_matches_at(&value, value.len() - last.len(), last)
    {
        return false;
    }
    let mut pos = first.len();
    let end = value.len() - last.len();
    for seg in &segments[1..segments.len() - 1] {
        if seg.is_empty() {
            continue;
        }
        let Some(offset) = find_segment(&value[pos..end], seg) else {
            return false;
        };
        pos += offset + seg.len();
    }
    true
}

fn segment_matches_at(value: &[char], start: usize, segment: &[PatternAtomV1]) -> bool {
    if start.saturating_add(segment.len()) > value.len() {
        return false;
    }
    value[start..start + segment.len()]
        .iter()
        .zip(segment)
        .all(|(ch, atom)| match atom {
            PatternAtomV1::Literal(expected) => ch == expected,
            PatternAtomV1::One => true,
            PatternAtomV1::Many => false,
        })
}

fn find_segment(haystack: &[char], seg: &[PatternAtomV1]) -> Option<usize> {
    if seg.is_empty() {
        return Some(0);
    }
    if seg.len() > haystack.len() {
        return None;
    }
    let mut has_one = false;
    let mut has_literal = false;
    for atom in seg {
        match atom {
            PatternAtomV1::One => has_one = true,
            PatternAtomV1::Literal(_) => has_literal = true,
            PatternAtomV1::Many => return None,
        }
    }
    if !has_literal {
        return Some(0);
    }
    if !has_one {
        let needle = seg
            .iter()
            .filter_map(|atom| match atom {
                PatternAtomV1::Literal(ch) => Some(*ch),
                PatternAtomV1::One | PatternAtomV1::Many => None,
            })
            .collect::<Vec<_>>();
        return find_chars_kmp(haystack, &needle);
    }
    find_segment_shift_and(haystack, seg)
}

fn find_segment_shift_and(haystack: &[char], seg: &[PatternAtomV1]) -> Option<usize> {
    if seg.len() <= 128 {
        let mut wild_mask = 0_u128;
        let mut char_masks = std::collections::HashMap::<char, u128>::new();
        for (idx, atom) in seg.iter().enumerate() {
            let bit = 1_u128 << idx;
            match atom {
                PatternAtomV1::One => wild_mask |= bit,
                PatternAtomV1::Literal(ch) => {
                    *char_masks.entry(*ch).or_insert(0) |= bit;
                }
                PatternAtomV1::Many => return None,
            }
        }
        let accept = 1_u128 << (seg.len() - 1);
        let mut state = 0_u128;
        for (idx, ch) in haystack.iter().enumerate() {
            let mask = wild_mask | char_masks.get(ch).copied().unwrap_or(0);
            state = ((state << 1) | 1) & mask;
            if (state & accept) != 0 {
                return Some(idx + 1 - seg.len());
            }
        }
        return None;
    }

    let words = seg.len().div_ceil(64);
    let mut wild_words = vec![0_u64; words];
    let mut char_masks = std::collections::HashMap::<char, Vec<(usize, u64)>>::new();
    for (idx, atom) in seg.iter().enumerate() {
        let word = idx / 64;
        let bit = 1_u64 << (idx % 64);
        match atom {
            PatternAtomV1::One => wild_words[word] |= bit,
            PatternAtomV1::Literal(ch) => {
                let entries = char_masks.entry(*ch).or_default();
                if let Some((_, existing)) = entries.last_mut().filter(|(w, _)| *w == word) {
                    *existing |= bit;
                } else {
                    entries.push((word, bit));
                }
            }
            PatternAtomV1::Many => return None,
        }
    }
    let accept_word = (seg.len() - 1) / 64;
    let accept_bit = 1_u64 << ((seg.len() - 1) % 64);
    let mut state = vec![0_u64; words];
    let mut shifted = vec![0_u64; words];
    for (idx, ch) in haystack.iter().enumerate() {
        let mut carry = 1_u64;
        for w in 0..words {
            let s = (state[w] << 1) | carry;
            carry = state[w] >> 63;
            shifted[w] = s;
            state[w] = s & wild_words[w];
        }
        if let Some(entries) = char_masks.get(ch) {
            for &(w, mask) in entries {
                state[w] |= shifted[w] & mask;
            }
        }
        if (state[accept_word] & accept_bit) != 0 {
            return Some(idx + 1 - seg.len());
        }
    }
    None
}

fn find_chars_kmp(haystack: &[char], needle: &[char]) -> Option<usize> {
    if needle.is_empty() {
        return Some(0);
    }
    if needle.len() > haystack.len() {
        return None;
    }
    let mut lps = vec![0usize; needle.len()];
    let mut len = 0usize;
    let mut i = 1usize;
    while i < needle.len() {
        if needle[i] == needle[len] {
            len += 1;
            lps[i] = len;
            i += 1;
        } else if len != 0 {
            len = lps[len - 1];
        } else {
            lps[i] = 0;
            i += 1;
        }
    }
    let (mut hi, mut ni) = (0usize, 0usize);
    while hi < haystack.len() {
        if haystack[hi] == needle[ni] {
            hi += 1;
            ni += 1;
            if ni == needle.len() {
                return Some(hi - ni);
            }
        } else if ni != 0 {
            ni = lps[ni - 1];
        } else {
            hi += 1;
        }
    }
    None
}

#[derive(Clone, Debug)]
enum RegexAstV1 {
    Empty,
    AssertStart,
    AssertEnd,
    Matcher(RegexCharMatcherV1),
    Seq(Vec<RegexAstV1>),
    Alt(Vec<RegexAstV1>),
    Repeat {
        inner: Box<RegexAstV1>,
        min: usize,
        max: Option<usize>,
    },
}

fn compile_thompson_regex_v1(
    source: &str,
    profile: LongPatternProfileV1,
) -> Result<(CompiledThompsonNfaV1, Vec<[u8; 3]>), LongPatternErrorV1> {
    let chars = source.chars().collect::<Vec<_>>();
    let mut pos = 0_usize;
    let ast = parse_regex_alt(&chars, &mut pos, profile, 0)?;
    if pos != chars.len() {
        return Err(LongPatternErrorV1::InvalidRegex);
    }
    let mandatory_grams = extract_mandatory_grams_from_ast(&ast);
    let mut builder = ThompsonBuilderV1 { states: Vec::new() };
    let accept = builder.push(ThompsonStateV1::Accept)?;
    let start_state = builder.compile_node(&ast, accept)?;
    Ok((
        CompiledThompsonNfaV1 {
            start_state,
            states: builder.states,
        },
        mandatory_grams,
    ))
}

fn parse_regex_alt(
    chars: &[char],
    pos: &mut usize,
    profile: LongPatternProfileV1,
    depth: usize,
) -> Result<RegexAstV1, LongPatternErrorV1> {
    let mut branches = vec![parse_regex_seq(chars, pos, profile, depth)?];
    while *pos < chars.len() && chars[*pos] == '|' {
        *pos += 1;
        branches.push(parse_regex_seq(chars, pos, profile, depth)?);
    }
    if branches.len() == 1 {
        Ok(branches.pop().unwrap_or(RegexAstV1::Empty))
    } else {
        Ok(RegexAstV1::Alt(branches))
    }
}

fn is_quantifier_start(ch: Option<&char>) -> bool {
    matches!(ch, Some('*' | '+' | '?' | '{'))
}

fn flush_literal_run(
    items: &mut Vec<RegexAstV1>,
    literal_run: &mut String,
    profile: LongPatternProfileV1,
) {
    if literal_run.is_empty() {
        return;
    }
    let folded = profile.matched_form(literal_run);
    for ch in folded.chars() {
        items.push(RegexAstV1::Matcher(RegexCharMatcherV1::Exact(ch)));
    }
    literal_run.clear();
}

fn parse_regex_seq(
    chars: &[char],
    pos: &mut usize,
    profile: LongPatternProfileV1,
    depth: usize,
) -> Result<RegexAstV1, LongPatternErrorV1> {
    let mut items = Vec::new();
    let mut literal_run = String::new();
    while *pos < chars.len() && !matches!(chars[*pos], '|' | ')') {
        let ch = chars[*pos];
        // Collect contiguous unquantified literal characters (including escaped
        // literals) and fold them as one whole string so NFKC composition and
        // multi-char folds match `profile.matched_form` identically (F-161).
        if !matches!(
            ch,
            '(' | '[' | '.' | '^' | '$' | '*' | '+' | '?' | '{' | '}' | '\\'
        ) {
            *pos += 1;
            if is_quantifier_start(chars.get(*pos)) {
                flush_literal_run(&mut items, &mut literal_run, profile);
                let atom = literal_char_ast(ch, profile);
                let quantified = parse_regex_quantifier(chars, pos, atom)?;
                items.push(quantified);
            } else {
                literal_run.push(ch);
            }
            continue;
        }
        if ch == '\\' {
            let Some(&escaped) = chars.get(*pos + 1) else {
                return Err(LongPatternErrorV1::InvalidRegex);
            };
            if matches!(
                escaped,
                '.' | '*'
                    | '+'
                    | '?'
                    | '('
                    | ')'
                    | '['
                    | ']'
                    | '{'
                    | '}'
                    | '|'
                    | '^'
                    | '$'
                    | '\\'
                    | '-'
            ) {
                *pos += 2;
                if is_quantifier_start(chars.get(*pos)) {
                    flush_literal_run(&mut items, &mut literal_run, profile);
                    let atom = literal_char_ast(escaped, profile);
                    let quantified = parse_regex_quantifier(chars, pos, atom)?;
                    items.push(quantified);
                } else {
                    literal_run.push(escaped);
                }
                continue;
            }
        }
        flush_literal_run(&mut items, &mut literal_run, profile);
        let atom = parse_regex_atom(chars, pos, profile, depth)?;
        let quantified = parse_regex_quantifier(chars, pos, atom)?;
        items.push(quantified);
    }
    flush_literal_run(&mut items, &mut literal_run, profile);
    if items.is_empty() {
        Ok(RegexAstV1::Empty)
    } else if items.len() == 1 {
        Ok(items.pop().unwrap_or(RegexAstV1::Empty))
    } else {
        Ok(RegexAstV1::Seq(items))
    }
}

fn parse_regex_atom(
    chars: &[char],
    pos: &mut usize,
    profile: LongPatternProfileV1,
    depth: usize,
) -> Result<RegexAstV1, LongPatternErrorV1> {
    let Some(&ch) = chars.get(*pos) else {
        return Err(LongPatternErrorV1::InvalidRegex);
    };
    match ch {
        '^' => {
            *pos += 1;
            Ok(RegexAstV1::AssertStart)
        }
        '$' => {
            *pos += 1;
            Ok(RegexAstV1::AssertEnd)
        }
        '(' => {
            *pos += 1;
            // Bound parser stack separately from the number of emitted states.
            if depth >= 64 {
                return Err(LongPatternErrorV1::PatternAtoms);
            }
            let inner = parse_regex_alt(chars, pos, profile, depth + 1)?;
            if chars.get(*pos) != Some(&')') {
                return Err(LongPatternErrorV1::InvalidRegex);
            }
            *pos += 1;
            Ok(inner)
        }
        '[' => {
            *pos += 1;
            let negated = if chars.get(*pos) == Some(&'^') {
                *pos += 1;
                true
            } else {
                false
            };
            let mut ranges = Vec::new();
            while *pos < chars.len() && chars[*pos] != ']' {
                let start_raw = parse_raw_class_char(chars, pos)?;
                if chars.get(*pos) == Some(&'-')
                    && chars.get(*pos + 1).is_some_and(|&next| next != ']')
                {
                    *pos += 1;
                    let end_raw = parse_raw_class_char(chars, pos)?;
                    if start_raw > end_raw {
                        return Err(LongPatternErrorV1::InvalidRegex);
                    }
                    push_folded_class_range(&mut ranges, start_raw, end_raw, profile)?;
                } else {
                    push_folded_class_char(&mut ranges, start_raw, profile)?;
                }
            }
            if chars.get(*pos) != Some(&']') || ranges.is_empty() {
                return Err(LongPatternErrorV1::InvalidRegex);
            }
            *pos += 1;
            Ok(RegexAstV1::Matcher(RegexCharMatcherV1::Class {
                negated,
                ranges,
            }))
        }
        '.' => {
            *pos += 1;
            Ok(RegexAstV1::Matcher(RegexCharMatcherV1::Any))
        }
        '\\' => {
            *pos += 1;
            let Some(&escaped) = chars.get(*pos) else {
                return Err(LongPatternErrorV1::InvalidRegex);
            };
            *pos += 1;
            match escaped {
                'd' => Ok(RegexAstV1::Matcher(RegexCharMatcherV1::Digit)),
                'w' => Ok(RegexAstV1::Matcher(RegexCharMatcherV1::Word)),
                's' => Ok(RegexAstV1::Matcher(RegexCharMatcherV1::Space)),
                '.' | '*' | '+' | '?' | '(' | ')' | '[' | ']' | '{' | '}' | '|' | '^' | '$'
                | '\\' | '-' => Ok(literal_char_ast(escaped, profile)),
                _ => Err(LongPatternErrorV1::InvalidRegex),
            }
        }
        '*' | '+' | '?' | '{' | '}' => Err(LongPatternErrorV1::InvalidRegex),
        literal => {
            *pos += 1;
            Ok(literal_char_ast(literal, profile))
        }
    }
}

fn literal_char_ast(ch: char, profile: LongPatternProfileV1) -> RegexAstV1 {
    let mut buf = [0_u8; 4];
    let s = ch.encode_utf8(&mut buf);
    let folded = profile.matched_form(s);
    let mut mapped = folded
        .chars()
        .map(|c| RegexAstV1::Matcher(RegexCharMatcherV1::Exact(c)))
        .collect::<Vec<_>>();
    if mapped.len() == 1 {
        mapped.pop().unwrap_or(RegexAstV1::Empty)
    } else {
        RegexAstV1::Seq(mapped)
    }
}

fn parse_raw_class_char(chars: &[char], pos: &mut usize) -> Result<char, LongPatternErrorV1> {
    let Some(&ch) = chars.get(*pos) else {
        return Err(LongPatternErrorV1::InvalidRegex);
    };
    *pos += 1;
    if ch == '\\' {
        let Some(&esc) = chars.get(*pos) else {
            return Err(LongPatternErrorV1::InvalidRegex);
        };
        *pos += 1;
        Ok(esc)
    } else {
        Ok(ch)
    }
}

fn fold_single_class_char(
    raw: char,
    profile: LongPatternProfileV1,
) -> Result<char, LongPatternErrorV1> {
    let mut buf = [0_u8; 4];
    let folded = profile.matched_form(raw.encode_utf8(&mut buf));
    let mut iter = folded.chars();
    let first = iter.next().ok_or(LongPatternErrorV1::InvalidRegex)?;
    if iter.next().is_some() {
        return Err(LongPatternErrorV1::InvalidRegex);
    }
    Ok(first)
}

fn push_folded_class_char(
    ranges: &mut Vec<(char, char)>,
    raw: char,
    profile: LongPatternProfileV1,
) -> Result<(), LongPatternErrorV1> {
    let folded = fold_single_class_char(raw, profile)?;
    ranges.push((folded, folded));
    Ok(())
}

fn push_folded_class_range(
    ranges: &mut Vec<(char, char)>,
    start_raw: char,
    end_raw: char,
    profile: LongPatternProfileV1,
) -> Result<(), LongPatternErrorV1> {
    if profile == LongPatternProfileV1::BinaryUtf8V1 {
        ranges.push((start_raw, end_raw));
        return Ok(());
    }
    // Under UnicodeFoldV1, split ASCII/small ranges by folding each scalar so
    // ranges crossing uppercase/punctuation boundaries (e.g. [A-_], [Z-a], [0-Z])
    // never invert or silently absorb unrelated characters (F-161).
    let span = u32::from(end_raw).saturating_sub(u32::from(start_raw));
    if span <= 256 {
        let mut folded_chars = Vec::new();
        for code in u32::from(start_raw)..=u32::from(end_raw) {
            if let Some(ch) = char::from_u32(code) {
                let mut buf = [0_u8; 4];
                let folded = profile.matched_form(ch.encode_utf8(&mut buf));
                let mut iter = folded.chars();
                if let (Some(first), None) = (iter.next(), iter.next()) {
                    folded_chars.push(first);
                }
            }
        }
        folded_chars.sort_unstable();
        folded_chars.dedup();
        for ch in folded_chars {
            if let Some((_, last_end)) = ranges.last_mut()
                && u32::from(*last_end).saturating_add(1) == u32::from(ch)
            {
                *last_end = ch;
            } else {
                ranges.push((ch, ch));
            }
        }
        return Ok(());
    }
    let start = fold_single_class_char(start_raw, profile)?;
    let end = fold_single_class_char(end_raw, profile)?;
    if start > end {
        return Err(LongPatternErrorV1::InvalidRegex);
    }
    ranges.push((start, end));
    Ok(())
}

fn parse_regex_quantifier(
    chars: &[char],
    pos: &mut usize,
    atom: RegexAstV1,
) -> Result<RegexAstV1, LongPatternErrorV1> {
    if matches!(atom, RegexAstV1::AssertStart | RegexAstV1::AssertEnd)
        && is_quantifier_start(chars.get(*pos))
    {
        return Err(LongPatternErrorV1::InvalidRegex);
    }
    match chars.get(*pos) {
        Some('*') => {
            *pos += 1;
            Ok(RegexAstV1::Repeat {
                inner: Box::new(atom),
                min: 0,
                max: None,
            })
        }
        Some('+') => {
            *pos += 1;
            Ok(RegexAstV1::Repeat {
                inner: Box::new(atom),
                min: 1,
                max: None,
            })
        }
        Some('?') => {
            *pos += 1;
            Ok(RegexAstV1::Repeat {
                inner: Box::new(atom),
                min: 0,
                max: Some(1),
            })
        }
        Some('{') => {
            *pos += 1;
            let min = parse_bounded_decimal(chars, pos)?;
            let max = if chars.get(*pos) == Some(&',') {
                *pos += 1;
                if chars.get(*pos) == Some(&'}') {
                    None
                } else {
                    Some(parse_bounded_decimal(chars, pos)?)
                }
            } else {
                Some(min)
            };
            if chars.get(*pos) != Some(&'}') {
                return Err(LongPatternErrorV1::InvalidRegex);
            }
            *pos += 1;
            if min > 32 || max.is_some_and(|m| m < min || m > 32) {
                return Err(LongPatternErrorV1::PatternAtoms);
            }
            Ok(RegexAstV1::Repeat {
                inner: Box::new(atom),
                min,
                max,
            })
        }
        _ => Ok(atom),
    }
}

fn parse_bounded_decimal(chars: &[char], pos: &mut usize) -> Result<usize, LongPatternErrorV1> {
    let start = *pos;
    let mut value = 0_usize;
    while let Some(&ch) = chars.get(*pos) {
        if let Some(digit) = ch.to_digit(10) {
            value = value
                .checked_mul(10)
                .and_then(|v| v.checked_add(digit as usize))
                .ok_or(LongPatternErrorV1::PatternAtoms)?;
            *pos += 1;
        } else {
            break;
        }
    }
    if *pos == start {
        return Err(LongPatternErrorV1::InvalidRegex);
    }
    Ok(value)
}

fn extract_mandatory_grams_from_ast(ast: &RegexAstV1) -> Vec<[u8; 3]> {
    let mut grams = Vec::new();
    match ast {
        RegexAstV1::Seq(items) => {
            let mut current_literal = String::new();
            for item in items {
                match item {
                    RegexAstV1::AssertStart | RegexAstV1::AssertEnd => {}
                    RegexAstV1::Matcher(RegexCharMatcherV1::Exact(ch)) => {
                        current_literal.push(*ch);
                    }
                    RegexAstV1::Repeat { inner, min, max } if *min > 0 => {
                        if let RegexAstV1::Matcher(RegexCharMatcherV1::Exact(ch)) = inner.as_ref() {
                            // Only an exact repeat preserves adjacency to the following run.
                            current_literal.extend(std::iter::repeat_n(*ch, *min));
                            if *max != Some(*min) {
                                grams.extend(distinct_grams(current_literal.as_bytes()));
                                current_literal.clear();
                            }
                        } else {
                            grams.extend(distinct_grams(current_literal.as_bytes()));
                            current_literal.clear();
                            grams.extend(extract_mandatory_grams_from_ast(inner));
                        }
                    }
                    other => {
                        grams.extend(distinct_grams(current_literal.as_bytes()));
                        current_literal.clear();
                        grams.extend(extract_mandatory_grams_from_ast(other));
                    }
                }
            }
            grams.extend(distinct_grams(current_literal.as_bytes()));
        }
        RegexAstV1::Alt(branches) => {
            if let Some((first, rest)) = branches.split_first() {
                let mut common = extract_mandatory_grams_from_ast(first);
                for branch in rest {
                    let branch_grams = extract_mandatory_grams_from_ast(branch);
                    common.retain(|gram| branch_grams.contains(gram));
                }
                grams.extend(common);
            }
        }
        RegexAstV1::Repeat { inner, min, .. } if *min > 0 => {
            if let RegexAstV1::Matcher(RegexCharMatcherV1::Exact(ch)) = inner.as_ref() {
                grams.extend(distinct_grams(ch.to_string().repeat(*min).as_bytes()));
            } else {
                grams.extend(extract_mandatory_grams_from_ast(inner));
            }
        }
        _ => {}
    }
    grams.sort_unstable();
    grams.dedup();
    grams
}

struct ThompsonBuilderV1 {
    states: Vec<ThompsonStateV1>,
}

impl ThompsonBuilderV1 {
    fn push(&mut self, state: ThompsonStateV1) -> Result<usize, LongPatternErrorV1> {
        if self.states.len() >= MAX_REGEX_NFA_STATES_V1 {
            return Err(LongPatternErrorV1::PatternAtoms);
        }
        let id = self.states.len();
        self.states.push(state);
        Ok(id)
    }

    fn compile_node(&mut self, ast: &RegexAstV1, out: usize) -> Result<usize, LongPatternErrorV1> {
        match ast {
            RegexAstV1::Empty => Ok(out),
            RegexAstV1::AssertStart => self.push(ThompsonStateV1::AssertStart { out }),
            RegexAstV1::AssertEnd => self.push(ThompsonStateV1::AssertEnd { out }),
            RegexAstV1::Matcher(matcher) => self.push(ThompsonStateV1::Match {
                matcher: matcher.clone(),
                next: out,
            }),
            RegexAstV1::Seq(items) => {
                let mut next = out;
                for item in items.iter().rev() {
                    next = self.compile_node(item, next)?;
                }
                Ok(next)
            }
            RegexAstV1::Alt(branches) => {
                let mut iter = branches.iter().rev();
                let Some(last) = iter.next() else {
                    return Ok(out);
                };
                let mut current = self.compile_node(last, out)?;
                for branch in iter {
                    let left = self.compile_node(branch, out)?;
                    current = self.push(ThompsonStateV1::Split {
                        out1: left,
                        out2: current,
                    })?;
                }
                Ok(current)
            }
            RegexAstV1::Repeat { inner, min, max } => {
                let tail = match max {
                    None => {
                        let split_id = self.push(ThompsonStateV1::Jump { target: out })?;
                        let body = self.compile_node(inner, split_id)?;
                        self.states[split_id] = ThompsonStateV1::Split {
                            out1: body,
                            out2: out,
                        };
                        split_id
                    }
                    Some(max_val) => {
                        let mut next = out;
                        for _ in *min..*max_val {
                            let body = self.compile_node(inner, next)?;
                            next = self.push(ThompsonStateV1::Split {
                                out1: body,
                                out2: next,
                            })?;
                        }
                        next
                    }
                };
                let mut current = tail;
                for _ in 0..*min {
                    let next = self.compile_node(inner, current)?;
                    // An empty subexpression emits no state. Repeating it
                    // cannot change the continuation, even in nested groups.
                    if next == current {
                        break;
                    }
                    current = next;
                }
                Ok(current)
            }
        }
    }
}

impl CompiledThompsonNfaV1 {
    /// Linear-time single-pass Thompson NFA simulation with zero backtracking (`ADR-0339`).
    fn find_first_span(&self, text: &str) -> Option<(usize, usize)> {
        let mut current: Vec<Option<usize>> = vec![None; self.states.len()];
        let mut next: Vec<Option<usize>> = vec![None; self.states.len()];
        let mut stack: Vec<usize> = Vec::with_capacity(self.states.len());
        let mut best_match: Option<(usize, usize)> = None;

        let record_accepts =
            |active: &[Option<usize>], end_byte: usize, best: &mut Option<(usize, usize)>| {
                for (idx, start_opt) in active.iter().enumerate() {
                    if let Some(start_byte) = *start_opt
                        && matches!(self.states[idx], ThompsonStateV1::Accept)
                    {
                        match *best {
                            None => *best = Some((start_byte, end_byte)),
                            Some((best_start, best_end)) => {
                                if start_byte < best_start
                                    || (start_byte == best_start && end_byte > best_end)
                                {
                                    *best = Some((start_byte, end_byte));
                                }
                            }
                        }
                    }
                }
            };

        let end_byte = text.len();
        for (here_byte, ch) in text.char_indices() {
            if best_match.is_none() {
                self.add_epsilon_closure_tagged(
                    self.start_state,
                    here_byte,
                    here_byte == 0,
                    false,
                    &mut current,
                    &mut stack,
                );
            }
            record_accepts(&current, here_byte, &mut best_match);

            next.fill(None);
            let next_byte = here_byte + ch.len_utf8();
            let next_at_end = next_byte == end_byte;
            let mut any_active = false;
            for (state_id, start_opt) in current.iter().enumerate() {
                let Some(start_byte) = *start_opt else {
                    continue;
                };
                if let Some((best_start, _)) = best_match
                    && start_byte > best_start
                {
                    continue;
                }
                if let ThompsonStateV1::Match { matcher, next: dst } = &self.states[state_id]
                    && matcher.matches(ch)
                {
                    self.add_epsilon_closure_tagged(
                        *dst,
                        start_byte,
                        false,
                        next_at_end,
                        &mut next,
                        &mut stack,
                    );
                    any_active = true;
                }
            }
            std::mem::swap(&mut current, &mut next);
            if !any_active && best_match.is_some() {
                break;
            }
        }

        if best_match.is_none() {
            self.add_epsilon_closure_tagged(
                self.start_state,
                end_byte,
                text.is_empty(),
                true,
                &mut current,
                &mut stack,
            );
        }
        record_accepts(&current, end_byte, &mut best_match);
        best_match
    }

    fn add_epsilon_closure_tagged(
        &self,
        start: usize,
        start_byte: usize,
        at_start: bool,
        at_end: bool,
        active: &mut [Option<usize>],
        stack: &mut Vec<usize>,
    ) {
        stack.clear();
        stack.push(start);
        while let Some(state_id) = stack.pop() {
            if let Some(existing_start) = active[state_id]
                && existing_start <= start_byte
            {
                continue;
            }
            active[state_id] = Some(start_byte);
            match &self.states[state_id] {
                ThompsonStateV1::Split { out1, out2 } => {
                    stack.push(*out2);
                    stack.push(*out1);
                }
                ThompsonStateV1::Jump { target } => {
                    stack.push(*target);
                }
                ThompsonStateV1::AssertStart { out } => {
                    if at_start {
                        stack.push(*out);
                    }
                }
                ThompsonStateV1::AssertEnd { out } => {
                    if at_end {
                        stack.push(*out);
                    }
                }
                ThompsonStateV1::Match { .. } | ThompsonStateV1::Accept => {}
            }
        }
    }
}

/// Returns ordered distinct three-byte windows without enumerating substrings.
#[must_use]
pub fn long_pattern_grams_v1(matched: &str) -> Vec<[u8; 3]> {
    distinct_grams(matched.as_bytes())
}

fn distinct_grams(bytes: &[u8]) -> Vec<[u8; 3]> {
    let mut grams = bytes
        .windows(3)
        .map(|window| [window[0], window[1], window[2]])
        .collect::<Vec<_>>();
    grams.sort_unstable();
    grams.dedup();
    grams
}

/// Collision-resistant digest used only as a candidate filter; callers still verify bytes.
#[must_use]
pub fn long_pattern_digest_v1(matched: &str) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(b"RIFFDB-LONG-PATTERN-VALUE-V1\0");
    digest.update((matched.len() as u64).to_be_bytes());
    digest.update(matched.as_bytes());
    digest.finalize().into()
}

/// Closed pattern compilation refusal.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LongPatternErrorV1 {
    /// Source query pattern is empty or exceeds its byte maximum.
    PatternBytes,
    /// Profile expansion exceeded the matched-value maximum.
    MatchedBytes,
    /// Transformed wildcard atom count exceeded its maximum.
    PatternAtoms,
    /// Backslash did not escape exactly `%`, `_`, or backslash.
    InvalidEscape,
    /// Regular-expression syntax is invalid or unsupported (`ADR-0339`).
    InvalidRegex,
}

// Exhaustive non-durable ownership inventories for exact-provider admission.
crate::inspect_owned_capacity_copy_v1!(LongPatternOperatorV1);

crate::inspect_owned_capacity_copy_v1!(LongPatternProfileV1);

crate::inspect_owned_capacity_copy_v1!(LongPatternBoundsV1);

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn wildcard_semantics_cover_scalars_escaping_folding_and_negation() {
        let like = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::Like,
            LongPatternProfileV1::BinaryUtf8V1,
            r"ab%_\%",
        )
        .expect("pattern");
        assert!(like.matches_source("abλ-tail%"));
        assert!(!like.matches_source("ab%"));

        let ilike = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::ILike,
            LongPatternProfileV1::BinaryUtf8V1,
            "strasse%",
        )
        .expect("folded pattern");
        assert!(ilike.matches_source("STRAßE-tail"));

        let not_like = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::NotLike,
            LongPatternProfileV1::BinaryUtf8V1,
            "%secret%",
        )
        .expect("negated pattern");
        assert!(not_like.matches_source("public"));
        assert!(!not_like.matches_source("a secret value"));
    }

    #[test]
    fn invalid_escapes_and_pattern_bytes_fail_closed() {
        for pattern in [r"trailing\", r"bad\x"] {
            assert_eq!(
                CompiledLongPatternV1::compile(
                    LongPatternOperatorV1::Like,
                    LongPatternProfileV1::BinaryUtf8V1,
                    pattern,
                ),
                Err(LongPatternErrorV1::InvalidEscape)
            );
        }
        assert_eq!(
            CompiledLongPatternV1::compile(
                LongPatternOperatorV1::Contains,
                LongPatternProfileV1::BinaryUtf8V1,
                "",
            ),
            Err(LongPatternErrorV1::PatternBytes)
        );
    }

    #[test]
    fn grams_are_distinct_ordered_and_only_acceleration_hints() {
        assert_eq!(long_pattern_grams_v1("ababa"), vec![*b"aba", *b"bab"]);
        let wildcard = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::Like,
            LongPatternProfileV1::BinaryUtf8V1,
            "%ab%",
        )
        .expect("short literal");
        assert!(wildcard.mandatory_grams().is_empty());
        assert!(wildcard.matches_source("zzabzz"));
    }

    #[test]
    fn unanchored_regex_executes_in_single_linear_pass_on_repeated_prefixes() {
        let pattern = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::MatchesRegex,
            LongPatternProfileV1::BinaryUtf8V1,
            "aaa.*b",
        )
        .expect("compile unanchored regex");
        assert_eq!(pattern.mandatory_grams(), &[*b"aaa"]);

        let repeated_miss = "a".repeat(4_000);
        let started = std::time::Instant::now();
        assert!(!pattern.matches_source(&repeated_miss));
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(50),
            "unanchored Thompson NFA should scan 4,000 bytes in linear time, took {elapsed:?}",
        );

        let mut repeated_hit = "x".repeat(500);
        repeated_hit.push_str(&"a".repeat(3_000));
        repeated_hit.push('b');
        repeated_hit.push_str("tail");
        assert_eq!(
            pattern.find_first_match_span(&repeated_hit),
            Some((500, 3_501))
        );
    }

    #[test]
    fn like_wildcard_handles_repeated_prefixes_and_single_char_wildcards_f160() {
        // Pure `%` + literal segment (KMP path)
        let mut needle = String::from("%");
        needle.push_str(&"a".repeat(200));
        needle.push('b');
        needle.push('%');
        let pattern = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::Like,
            LongPatternProfileV1::BinaryUtf8V1,
            &needle,
        )
        .expect("compile like pattern");
        assert!(!pattern.matches_source(&"a".repeat(4_000)));
        let mut repeated_hit = "a".repeat(1_000);
        repeated_hit.push('b');
        repeated_hit.push_str("tail");
        assert!(pattern.matches_source(&repeated_hit));

        // Short `<= 128` `_` + `%` segment (u128 Shift-And path)
        let short_one = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::Like,
            LongPatternProfileV1::BinaryUtf8V1,
            "p_%a_ab_c%s_",
        )
        .expect("compile short _+% pattern");
        assert!(short_one.matches_source("pxzzzaXabYcqqqsz"));
        assert!(!short_one.matches_source("pxzzzaXabYcs"));
        assert!(!short_one.matches_source("p_a_ab_c"));

        // Long `> 128` `_` + `%` adversarial segment (multi-word Shift-And path)
        let mut long_one = String::from("%_");
        long_one.push_str(&"a_".repeat(100));
        long_one.push('b');
        long_one.push('%');
        let long_pattern = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::Like,
            LongPatternProfileV1::BinaryUtf8V1,
            &long_one,
        )
        .expect("compile long _+% pattern");
        let started = std::time::Instant::now();
        assert!(!long_pattern.matches_source(&"a".repeat(4_000)));
        assert!(
            started.elapsed() < std::time::Duration::from_millis(500),
            "linear-time Thompson NFA must reject pathological input without backtracking (took {:?})",
            started.elapsed()
        );

        // Classic exponential-backtracking `%a%a...%b` pattern against a long `a` run.
        let mut adversarial = "%a".repeat(25);
        adversarial.push_str("%b");
        let adversarial_pattern = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::Like,
            LongPatternProfileV1::BinaryUtf8V1,
            &adversarial,
        )
        .expect("compile adversarial %a...%b pattern");
        let adv_started = std::time::Instant::now();
        assert!(!adversarial_pattern.matches_source(&"a".repeat(4_000)));
        assert!(
            adv_started.elapsed() < std::time::Duration::from_millis(200),
            "adversarial backtracking pattern must execute in linear time (took {:?})",
            adv_started.elapsed()
        );
        let mut long_hit = "x".repeat(50);
        long_hit.push('z');
        long_hit.push_str(&"aQ".repeat(100));
        long_hit.push('b');
        long_hit.push_str("end");
        assert!(long_pattern.matches_source(&long_hit));

        // Edge cases: all-`_`, consecutive `%%`, anchored without `%`, overlapping KMP
        let all_ones = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::Like,
            LongPatternProfileV1::BinaryUtf8V1,
            "%___%",
        )
        .expect("compile %___%");
        assert!(!all_ones.matches_source("ab"));
        assert!(all_ones.matches_source("abc"));

        let overlap = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::Like,
            LongPatternProfileV1::BinaryUtf8V1,
            "%%ababac%%",
        )
        .expect("compile overlapping KMP");
        assert!(overlap.matches_source("ababababac"));
        assert!(!overlap.matches_source("ababababad"));

        let anchored = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::Like,
            LongPatternProfileV1::BinaryUtf8V1,
            "a_c",
        )
        .expect("compile anchored");
        assert!(anchored.matches_source("abc"));
        assert!(!anchored.matches_source("abcd"));
    }

    #[test]
    fn regex_anchor_alternation_precedence_and_whole_string_unicode_fold_f161() {
        let alt_start = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::MatchesRegex,
            LongPatternProfileV1::BinaryUtf8V1,
            "^a|b",
        )
        .expect("^a|b compiles");
        assert!(alt_start.matches_source("a"));
        assert!(alt_start.matches_source("xb"));
        assert!(!alt_start.matches_source("xa"));

        let alt_end = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::MatchesRegex,
            LongPatternProfileV1::BinaryUtf8V1,
            "a|b$",
        )
        .expect("a|b$ compiles");
        assert!(alt_end.matches_source("ax"));
        assert!(alt_end.matches_source("xb"));
        assert!(!alt_end.matches_source("bx"));

        let escaped_backslash_dollar = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::MatchesRegex,
            LongPatternProfileV1::BinaryUtf8V1,
            r"foo\\$",
        )
        .expect(r"foo\\$ compiles");
        assert!(escaped_backslash_dollar.matches_source(r"foo\"));
        assert!(!escaped_backslash_dollar.matches_source(r"foo\x"));

        // Whole-string NFKC + UnicodeFoldV1 literal folding matches composed and decomposed forms.
        let decomposed = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::MatchesRegex,
            LongPatternProfileV1::UnicodeFoldV1,
            "cafe\u{0301}",
        )
        .expect("decomposed cafe compiles");
        assert!(decomposed.matches_source("café"));
        assert!(decomposed.matches_source("CAFE\u{0301}"));

        // Multi-char fold preserves cross-boundary mandatory trigrams.
        let strasse = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::MatchesRegex,
            LongPatternProfileV1::UnicodeFoldV1,
            "straße",
        )
        .expect("straße compiles");
        assert!(strasse.matches_source("STRASSE"));
        assert!(strasse.mandatory_grams().contains(b"ass"));
        assert!(strasse.mandatory_grams().contains(b"sse"));

        // Character class ranges crossing uppercase/punctuation fold accurately.
        let class_cross = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::MatchesRegex,
            LongPatternProfileV1::UnicodeFoldV1,
            "[A-_]",
        )
        .expect("[A-_] compiles under UnicodeFoldV1");
        assert!(class_cross.matches_source("a"));
        assert!(class_cross.matches_source("_"));
        assert!(!class_cross.matches_source("0"));

        let class_digits_upper = CompiledLongPatternV1::compile(
            LongPatternOperatorV1::MatchesRegex,
            LongPatternProfileV1::UnicodeFoldV1,
            "^[0-Z]$",
        )
        .expect("^[0-Z]$ compiles");
        assert!(class_digits_upper.matches_source("5"));
        assert!(class_digits_upper.matches_source("z"));
        assert!(!class_digits_upper.matches_source("_"));
    }
}
