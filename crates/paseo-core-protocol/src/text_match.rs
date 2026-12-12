//! Port of `packages/protocol/src/search/text-match.ts`.
//!
//! A match is a tier plus the offset it was found at; lower is better on
//! both, so callers sort ascending. All offsets, lengths, and spreads are
//! JS string indices (UTF-16 code units), and the matchers run over the
//! `.toLowerCase()` forms exactly like TS, so astral characters occupy two
//! units and case folding follows Rust's full Unicode lowercase (final
//! sigma included, matching JS).

/// One scored match. `spread` is absent (`None`) on every tier but the
/// subsequence and fuzzy tiers.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MatchScore {
    pub tier: i64,
    pub offset: i64,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub spread: Option<i64>,
}

/// `FuzzyPolicy`: how much a typo in one query token is forgiven.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct FuzzyPolicy {
    #[serde(rename = "maxEdits")]
    pub max_edits: i64,
    #[serde(rename = "transpositionsOnly")]
    pub transpositions_only: bool,
}

/// `MatchOptions` minus the defaults: `fuzzy: None` is exact matching, and
/// absent `subsequence` means the subsequence tier is on.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MatchOptions {
    pub fuzzy: Option<FuzzyPolicy>,
    pub subsequence: Option<bool>,
}

/// `TextFieldsOptions`: typo tolerance and the subsequence opt-out, applied
/// per token.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TextFieldsOptions {
    #[serde(rename = "typoTolerant", default)]
    pub typo_tolerant: Option<bool>,
    pub subsequence: Option<bool>,
}

/// `MatchClass`: coarser than a tier — every token at a word boundary, some
/// token inside a word, or some token only scattered or misspelled.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum MatchClass {
    #[serde(rename = "word")]
    Word,
    #[serde(rename = "inside-word")]
    InsideWord,
    #[serde(rename = "scattered")]
    Scattered,
}

impl MatchClass {
    fn as_str(&self) -> &'static str {
        match self {
            MatchClass::Word => "word",
            MatchClass::InsideWord => "inside-word",
            MatchClass::Scattered => "scattered",
        }
    }

    fn order(&self) -> i64 {
        match self {
            MatchClass::Word => 0,
            MatchClass::InsideWord => 1,
            MatchClass::Scattered => 2,
        }
    }
}

/// One marked span from `matchRanges`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct MatchRange {
    pub start: i64,
    pub length: i64,
}

/// Exact tiers, best to worst.
const TIER_EXACT: i64 = 0;
const TIER_WHOLE_WORD: i64 = 1;
const TIER_PREFIX: i64 = 2;
const TIER_WORD_START: i64 = 3;
const TIER_SUBSTRING: i64 = 4;
const TIER_SUBSEQUENCE: i64 = 5;
const TIER_FUZZY: i64 = 6;

/// Chars in the JS `\s` set (White_Space + line terminators + U+FEFF).
fn is_js_whitespace(c: char) -> bool {
    matches!(
        c,
        '\t' | '\n' | '\u{b}' | '\u{c}' | '\r' | ' ' | '\u{a0}' | '\u{1680}' | '\u{2000}'
            ..='\u{200a}'
                | '\u{2028}'
                | '\u{2029}'
                | '\u{202f}'
                | '\u{205f}'
                | '\u{3000}'
                | '\u{feff}'
    )
}

/// JS `String.prototype.trim()` (the `\s` set above).
fn js_trim(s: &str) -> &str {
    s.trim_matches(is_js_whitespace)
}

fn js_len(s: &str) -> usize {
    s.encode_utf16().count()
}

fn units(s: &str) -> Vec<u16> {
    s.encode_utf16().collect()
}

fn is_ascii_lowercase_unit(unit: u16) -> bool {
    (b'a' as u16..=b'z' as u16).contains(&unit)
}

fn is_ascii_uppercase_unit(unit: u16) -> bool {
    (b'A' as u16..=b'Z' as u16).contains(&unit)
}

fn is_ascii_digit_unit(unit: u16) -> bool {
    (b'0' as u16..=b'9' as u16).contains(&unit)
}

fn is_word_boundary_char(unit: Option<u16>) -> bool {
    match unit {
        None => true,
        Some(u) => !(is_ascii_lowercase_unit(u) || is_ascii_digit_unit(u)),
    }
}

fn score_substring_match(query: &[u16], text: &[u16]) -> Option<MatchScore> {
    let mut best: Option<MatchScore> = None;
    if query.is_empty() || text.len() < query.len() {
        return None;
    }
    let mut pos = 0usize;
    while pos + query.len() <= text.len() {
        let found = match text[pos..]
            .windows(query.len())
            .position(|window| window == query)
        {
            Some(index) => pos + index,
            None => break,
        };
        let before = found.checked_sub(1).map(|index| text[index]);
        let after = text.get(found + query.len()).copied();
        let starts_at_boundary = found == 0 || is_word_boundary_char(before);
        let ends_at_boundary = after.is_none() || is_word_boundary_char(after);
        let tier = if starts_at_boundary && ends_at_boundary {
            TIER_WHOLE_WORD
        } else if found == 0 {
            TIER_PREFIX
        } else if starts_at_boundary {
            TIER_WORD_START
        } else {
            TIER_SUBSTRING
        };
        let score = MatchScore {
            tier,
            offset: found as i64,
            spread: None,
        };
        let better = match &best {
            None => true,
            Some(current) => {
                tier < current.tier || (tier == current.tier && (found as i64) < current.offset)
            }
        };
        if better {
            best = Some(score);
        }
        pos = found + 1;
    }
    best
}

fn score_subsequence_match(query: &[u16], text: &[u16]) -> Option<MatchScore> {
    let mut query_index = 0usize;
    let mut first_index: Option<usize> = None;
    let mut last_index = 0usize;
    for text_index in 0..text.len() {
        if query_index >= query.len() {
            break;
        }
        let unit = text[text_index];
        // `text[textIndex]` is one UTF-16 code unit in JS; `/\s/u` tests that
        // lone surrogate against the whitespace set (same as the char test:
        // every \s char is BMP and non-surrogate units never match).
        if char::from_u32(unit as u32).is_some_and(is_js_whitespace) {
            query_index = 0;
            first_index = None;
            continue;
        }
        if unit != query[query_index] {
            continue;
        }
        if first_index.is_none() {
            first_index = Some(text_index);
        }
        last_index = text_index;
        query_index += 1;
    }
    let first = first_index?;
    if query_index != query.len() {
        return None;
    }
    Some(MatchScore {
        tier: TIER_SUBSEQUENCE,
        offset: first as i64,
        spread: Some((last_index - first + 1) as i64),
    })
}

fn bounded_edit_distance(query: &[u16], word: &[u16], budget: i64) -> Option<i64> {
    if (query.len() as i64 - word.len() as i64).abs() > budget {
        return None;
    }
    let mut two_rows_back: Vec<i64> = Vec::new();
    let mut previous_row: Vec<i64> = (0..=word.len()).map(|index| index as i64).collect();
    for query_index in 1..=query.len() {
        let mut current_row: Vec<i64> = vec![query_index as i64];
        let mut row_best = query_index as i64;
        for word_index in 1..=word.len() {
            let substitution = if query[query_index - 1] == word[word_index - 1] {
                0
            } else {
                1
            };
            let mut cost = (current_row[word_index - 1] + 1).min(previous_row[word_index] + 1);
            cost = cost.min(previous_row[word_index - 1] + substitution);
            let is_transposition = query_index > 1
                && word_index > 1
                && query[query_index - 1] == word[word_index - 2]
                && query[query_index - 2] == word[word_index - 1];
            if is_transposition {
                cost = cost.min(two_rows_back[word_index - 2] + 1);
            }
            current_row.push(cost);
            row_best = row_best.min(cost);
        }
        if row_best > budget {
            return None;
        }
        two_rows_back = previous_row;
        previous_row = current_row;
    }
    let distance = previous_row[word.len()];
    (distance <= budget).then_some(distance)
}

/// True when the two differ only by one swap of neighbouring characters.
fn is_adjacent_transposition(query: &[u16], word: &[u16]) -> bool {
    if query.len() != word.len() {
        return false;
    }
    let mut index = 0usize;
    while index < query.len() && query[index] == word[index] {
        index += 1;
    }
    if index + 1 >= query.len() {
        return false;
    }
    if query[index] != word[index + 1] || query[index + 1] != word[index] {
        return false;
    }
    query[index + 2..] == word[index + 2..]
}

fn transposition_distance(query: &[u16], word: &[u16]) -> Option<i64> {
    is_adjacent_transposition(query, word).then_some(1)
}

/// `fuzzyPolicyForToken`: short tokens forgive transpositions only, and
/// tokens of three or fewer match exactly.
pub fn fuzzy_policy_for_token(token: &str) -> Option<FuzzyPolicy> {
    let length = js_len(token) as i64;
    if length <= 3 {
        None
    } else if length == 4 {
        Some(FuzzyPolicy {
            max_edits: 1,
            transpositions_only: true,
        })
    } else if length <= 7 {
        Some(FuzzyPolicy {
            max_edits: 1,
            transpositions_only: false,
        })
    } else {
        Some(FuzzyPolicy {
            max_edits: 2,
            transpositions_only: false,
        })
    }
}

fn word_runs(text: &[u16]) -> Vec<(usize, usize)> {
    let mut runs = Vec::new();
    let mut index = 0usize;
    while index < text.len() {
        if is_ascii_lowercase_unit(text[index]) || is_ascii_digit_unit(text[index]) {
            let start = index;
            while index < text.len()
                && (is_ascii_lowercase_unit(text[index]) || is_ascii_digit_unit(text[index]))
            {
                index += 1;
            }
            runs.push((start, index));
        } else {
            index += 1;
        }
    }
    runs
}

fn score_fuzzy_match(query: &[u16], text: &[u16], policy: FuzzyPolicy) -> Option<MatchScore> {
    if policy.max_edits <= 0 || (query.len() as i64) <= policy.max_edits {
        return None;
    }
    let mut best: Option<MatchScore> = None;
    for (start, end) in word_runs(text) {
        let word = &text[start..end];
        let mut candidates: Vec<&[u16]> = vec![word];
        let prefix = &word[..word.len().min(query.len())];
        if !candidates.contains(&prefix) {
            candidates.push(prefix);
        }
        let longer_prefix = &word[..word.len().min(query.len() + policy.max_edits as usize)];
        if !candidates.contains(&longer_prefix) {
            candidates.push(longer_prefix);
        }
        for candidate in candidates {
            let distance = if policy.transpositions_only {
                transposition_distance(query, candidate)
            } else {
                bounded_edit_distance(query, candidate, policy.max_edits)
            };
            let Some(distance) = distance else { continue };
            let score = MatchScore {
                tier: TIER_FUZZY,
                offset: start as i64,
                spread: Some(distance),
            };
            let better = match &best {
                None => true,
                Some(current) => compare_match_scores(&score, current) < 0,
            };
            if better {
                best = Some(score);
            }
        }
    }
    best
}

fn score_match_units(query: &[u16], text: &[u16], options: MatchOptions) -> Option<MatchScore> {
    if query.is_empty() {
        return Some(MatchScore {
            tier: TIER_EXACT,
            offset: 0,
            spread: None,
        });
    }
    if text == query {
        return Some(MatchScore {
            tier: TIER_EXACT,
            offset: 0,
            spread: None,
        });
    }
    let substring = score_substring_match(query, text);
    let exact = match substring {
        Some(score) => Some(score),
        None if options.subsequence == Some(false) => None,
        None => score_subsequence_match(query, text),
    };
    if exact.is_some() {
        return exact;
    }
    match options.fuzzy {
        Some(policy) => score_fuzzy_match(query, text, policy),
        None => None,
    }
}

/// `scoreMatch`.
pub fn score_match(query: &str, text: &str, options: MatchOptions) -> Option<MatchScore> {
    if query.is_empty() {
        return Some(MatchScore {
            tier: TIER_EXACT,
            offset: 0,
            spread: None,
        });
    }
    let lowered_query = query.to_lowercase();
    let lowered_text = text.to_lowercase();
    score_match_units(&units(&lowered_query), &units(&lowered_text), options)
}

struct CompactText {
    value: Vec<u16>,
    offsets: Vec<usize>,
}

fn compact_text(value: &str) -> CompactText {
    let mut compact: Vec<u16> = Vec::new();
    let mut offsets: Vec<usize> = Vec::new();
    for (index, unit) in value.encode_utf16().enumerate() {
        let is_alnum = (is_ascii_lowercase_unit(unit))
            || is_ascii_uppercase_unit(unit)
            || is_ascii_digit_unit(unit);
        if !is_alnum {
            continue;
        }
        let ch = char::from_u32(unit as u32).unwrap_or('\0');
        let mut buf = [0u16; 4];
        for lowered in ch.to_lowercase() {
            compact.extend_from_slice(lowered.encode_utf16(&mut buf));
        }
        offsets.push(index);
    }
    CompactText {
        value: compact,
        offsets,
    }
}

/// `scorePathMatch`: a query against a complete displayed path, falling back
/// to the compact (alphanumeric-only) form.
pub fn score_path_match(query: &str, path: &str) -> Option<MatchScore> {
    if let Some(direct) = score_match(query, path, MatchOptions::default()) {
        return Some(direct);
    }
    let compact_query = compact_text(query);
    let compact_path = compact_text(path);
    if compact_query.value.is_empty() || compact_path.value.is_empty() {
        return None;
    }
    let mut compact_score = score_match_units(
        &compact_query.value,
        &compact_path.value,
        MatchOptions::default(),
    )?;
    let mapped = compact_path
        .offsets
        .get(compact_score.offset as usize)
        .copied();
    if let Some(offset) = mapped {
        compact_score.offset = offset as i64;
    }
    Some(compact_score)
}

fn merge_adjacent_ranges(indices: &[usize]) -> Vec<MatchRange> {
    let mut ranges: Vec<MatchRange> = Vec::new();
    for &index in indices {
        match ranges.last_mut() {
            Some(last) if last.start + last.length == index as i64 => {
                last.length += 1;
            }
            _ => ranges.push(MatchRange {
                start: index as i64,
                length: 1,
            }),
        }
    }
    ranges
}

fn word_range_at(text: &[u16], offset: i64) -> MatchRange {
    let start = offset.max(0) as usize;
    let mut end = start;
    while end < text.len() && (is_ascii_lowercase_unit(text[end]) || is_ascii_digit_unit(text[end]))
    {
        end += 1;
    }
    MatchRange {
        start: offset,
        length: ((end as i64 - offset).max(1)),
    }
}

/// `matchRanges`: where a score's match landed, derived from the score so a
/// caller can mark it.
pub fn match_ranges(query: &str, text: &str, score: MatchScore) -> Vec<MatchRange> {
    if query.is_empty() {
        return Vec::new();
    }
    let lowered_query = query.to_lowercase();
    let lowered_text = text.to_lowercase();
    if score.tier == TIER_EXACT {
        return vec![MatchRange {
            start: 0,
            length: js_len(text) as i64,
        }];
    }
    let text_units = units(&lowered_text);
    if score.tier == TIER_FUZZY {
        return vec![word_range_at(&text_units, score.offset)];
    }
    if score.tier == TIER_SUBSEQUENCE {
        let query_units = units(&lowered_query);
        let mut indices: Vec<usize> = Vec::new();
        let mut query_index = 0usize;
        let mut text_index = score.offset.max(0) as usize;
        while text_index < text_units.len() && query_index < query_units.len() {
            if text_units[text_index] == query_units[query_index] {
                indices.push(text_index);
                query_index += 1;
            }
            text_index += 1;
        }
        return merge_adjacent_ranges(&indices);
    }
    vec![MatchRange {
        start: score.offset,
        length: js_len(&lowered_query) as i64,
    }]
}

/// `compareMatchScores`: tier, then offset, then spread — all ascending.
pub fn compare_match_scores(a: &MatchScore, b: &MatchScore) -> i64 {
    if a.tier != b.tier {
        return a.tier - b.tier;
    }
    if a.offset != b.offset {
        return a.offset - b.offset;
    }
    a.spread.unwrap_or(0) - b.spread.unwrap_or(0)
}

/// `tokenizeQuery`: trimmed, lowercased, split on JS whitespace runs.
pub fn tokenize_query(query: &str) -> Vec<String> {
    js_trim(&query.to_lowercase())
        .split(|c: char| is_js_whitespace(c))
        .filter(|token| !token.is_empty())
        .map(str::to_string)
        .collect()
}

fn score_tokens(
    query: &str,
    fields: &[&str],
    options: TextFieldsOptions,
) -> Option<Vec<(String, MatchScore)>> {
    let mut scores: Vec<(String, MatchScore)> = Vec::new();
    for token in tokenize_query(query) {
        let fuzzy = if options.typo_tolerant == Some(true) {
            fuzzy_policy_for_token(&token)
        } else {
            None
        };
        let match_options = MatchOptions {
            fuzzy,
            subsequence: options.subsequence,
        };
        let mut best: Option<MatchScore> = None;
        for field in fields {
            if let Some(score) = score_match(&token, field, match_options) {
                let better = match &best {
                    None => true,
                    Some(current) => compare_match_scores(&score, current) < 0,
                };
                if better {
                    best = Some(score);
                }
            }
        }
        scores.push((token, best?));
    }
    Some(scores)
}

/// `scoreTextFields`: each token's best score across the fields, aggregated.
pub fn score_text_fields(
    query: &str,
    fields: &[&str],
    options: TextFieldsOptions,
) -> Option<MatchScore> {
    let scores = score_tokens(query, fields, options)?;
    let mut aggregate = MatchScore {
        tier: TIER_EXACT,
        offset: 0,
        spread: Some(0),
    };
    for (token, score) in &scores {
        aggregate.tier += score.tier;
        aggregate.offset += score.offset;
        aggregate.spread =
            Some(aggregate.spread.unwrap_or(0) + score.spread.unwrap_or(js_len(token) as i64));
    }
    Some(aggregate)
}

fn match_class_of_tier(tier: i64) -> MatchClass {
    if tier <= TIER_WORD_START {
        MatchClass::Word
    } else if tier == TIER_SUBSTRING {
        MatchClass::InsideWord
    } else {
        MatchClass::Scattered
    }
}

/// `compareMatchClasses`: closer classes first.
pub fn compare_match_classes(a: MatchClass, b: MatchClass) -> i64 {
    a.order() - b.order()
}

/// `textFieldsMatchClass`: the class of the query's loosest token.
pub fn text_fields_match_class(
    query: &str,
    fields: &[&str],
    options: TextFieldsOptions,
) -> Option<MatchClass> {
    let scores = score_tokens(query, fields, options)?;
    let mut loosest = MatchClass::Word;
    for (_, score) in &scores {
        let token_class = match_class_of_tier(score.tier);
        if compare_match_classes(token_class, loosest) > 0 {
            loosest = token_class;
        }
    }
    Some(loosest)
}

/// The class string (`"word"` / `"inside-word"` / `"scattered"`).
pub fn match_class_str(class: MatchClass) -> &'static str {
    class.as_str()
}
