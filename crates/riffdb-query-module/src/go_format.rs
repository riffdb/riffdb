//! Pure-Rust, deterministic `gofmt`-compatible formatter for generated Go clients.
//!
//! Keeps code generation 100% deterministic and subprocess-free while producing
//! idiomatic multi-line Go with zero `gofmt -d` diff.

use std::fmt::Write as _;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum BraceKind {
    Block { is_switch: bool, is_struct: bool },
    InlineFunc,
    Literal,
}

/// Formats generated Go source code into canonical `gofmt` layout.
#[must_use]
pub(crate) fn format_generated_go(input: &str) -> String {
    let expanded = expand_blocks_and_semicolons(input);
    let indented = reindent_go(&expanded);
    let aligned = align_go_blocks(&indented);
    normalize_blank_lines(&aligned)
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn ends_with_keyword(prefix: &str, kw: &str) -> bool {
    let trimmed = prefix.trim_end();
    let Some(before) = trimmed.strip_suffix(kw) else {
        return false;
    };
    before.as_bytes().last().is_none_or(|&b| !is_ident_byte(b))
}

/// Checks if the current statement header (since the last `\n`, `;`, `{`, `}`, or `:`)
/// starts with `for` or `if` (meaning `;` separates header clauses, not statements).
fn in_control_header(out: &str) -> bool {
    let bytes = out.as_bytes();
    let mut start = bytes.len();
    while start > 0 {
        let b = bytes[start - 1];
        if b == b'\n' || b == b'{' || b == b'}' {
            break;
        }
        start -= 1;
    }
    let slice = out[start..].trim_start();
    // Handle `else if ...;` as well as `if ...;` and `for ...;`
    let slice = slice.strip_prefix("else").map_or(slice, str::trim_start);
    for kw in ["for", "if"] {
        if let Some(rest) = slice.strip_prefix(kw)
            && rest.as_bytes().first().is_none_or(|&b| !is_ident_byte(b))
        {
            return true;
        }
    }
    false
}

/// Finds the matching `}` for an opening `{` at `open_idx`, skipping strings and comments.
fn find_matching_brace(bytes: &[u8], open_idx: usize) -> Option<usize> {
    let mut depth = 0usize;
    let mut i = open_idx;
    let mut in_dq = false;
    let mut in_raw = false;
    let mut in_comment = false;
    while i < bytes.len() {
        let b = bytes[i];
        if in_comment {
            if b == b'\n' {
                in_comment = false;
            }
            i += 1;
            continue;
        }
        if in_dq {
            if b == b'\\' {
                i += 2;
                continue;
            }
            if b == b'"' {
                in_dq = false;
            }
            i += 1;
            continue;
        }
        if in_raw {
            if b == b'`' {
                in_raw = false;
            }
            i += 1;
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            in_comment = true;
            i += 2;
            continue;
        }
        match b {
            b'"' => in_dq = true,
            b'`' => in_raw = true,
            b'{' => depth += 1,
            b'}' => {
                depth -= 1;
                if depth == 0 {
                    return Some(i);
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn contains_unquoted_semicolon_or_newline(slice: &[u8]) -> bool {
    let mut i = 0;
    let mut in_dq = false;
    let mut in_raw = false;
    let mut in_comment = false;
    while i < slice.len() {
        let b = slice[i];
        if in_comment {
            if b == b'\n' {
                return true;
            }
            i += 1;
            continue;
        }
        if in_dq {
            if b == b'\\' {
                i += 2;
                continue;
            }
            if b == b'"' {
                in_dq = false;
            }
            i += 1;
            continue;
        }
        if in_raw {
            if b == b'`' {
                in_raw = false;
            }
            i += 1;
            continue;
        }
        if b == b'/' && i + 1 < slice.len() && slice[i + 1] == b'/' {
            in_comment = true;
            i += 2;
            continue;
        }
        match b {
            b'"' => in_dq = true,
            b'`' => in_raw = true,
            b';' | b'\n' => return true,
            _ => {}
        }
        i += 1;
    }
    false
}

/// Returns the trimmed text on the current logical line before `out.len()`.
fn current_line_prefix(out: &str) -> &str {
    let start = out.rfind('\n').map_or(0, |idx| idx + 1);
    out[start..].trim()
}

fn classify_brace(out: &str, bytes: &[u8], open_idx: usize, paren_depth: usize) -> BraceKind {
    // Empty `{}` stays inline.
    let mut look = open_idx + 1;
    while look < bytes.len() && matches!(bytes[look], b' ' | b'\t') {
        look += 1;
    }
    if look < bytes.len() && bytes[look] == b'}' {
        return BraceKind::Literal;
    }

    let line_prefix = current_line_prefix(out);

    // Explicit `struct {` or `interface {`
    if ends_with_keyword(line_prefix, "struct") {
        // Distinguish `struct{}` (already handled above) from `type X struct {` or anonymous `struct { ... }`
        return BraceKind::Block {
            is_switch: false,
            is_struct: true,
        };
    }
    if ends_with_keyword(line_prefix, "interface") {
        return BraceKind::Block {
            is_switch: false,
            is_struct: false,
        };
    }

    // Top-level or statement-level blocks: `func `, `if `, `else`, `for `, `switch `
    let trimmed = line_prefix
        .trim_start()
        .strip_prefix('}')
        .map_or_else(|| line_prefix.trim_start(), str::trim_start);
    if trimmed.starts_with("switch ") || trimmed == "switch" {
        return BraceKind::Block {
            is_switch: true,
            is_struct: false,
        };
    }
    if trimmed.starts_with("func ")
        || trimmed.starts_with("if ")
        || trimmed.starts_with("else")
        || trimmed.starts_with("for ")
        || trimmed == "for"
    {
        return BraceKind::Block {
            is_switch: false,
            is_struct: false,
        };
    }

    // Inline func literal inside an expression (e.g. `DecodeValues(x, func(...) { return ... })` or `func() (...) { ... }()`)
    if looks_like_func_header_before_brace(line_prefix) {
        if let Some(close_idx) = find_matching_brace(bytes, open_idx) {
            let inner = &bytes[open_idx + 1..close_idx];
            if !contains_unquoted_semicolon_or_newline(inner) {
                return BraceKind::InlineFunc;
            }
        }
        return BraceKind::Block {
            is_switch: false,
            is_struct: false,
        };
    }

    let _ = paren_depth;
    // Anything else (map[...]{...}, []T{...}, StructName{...}) is a composite literal.
    BraceKind::Literal
}

fn looks_like_func_header_before_brace(prefix: &str) -> bool {
    let trimmed = prefix.trim_end();
    // Look for the last `func(` in the current line prefix, ensuring no composite literal type follows it without `)`
    let Some(func_pos) = trimmed.rfind("func(") else {
        return false;
    };
    let tail = &trimmed[func_pos + 5..];
    // Find the matching `)` for `func(`
    let mut depth = 1usize;
    let mut end_params = None;
    for (idx, b) in tail.bytes().enumerate() {
        match b {
            b'(' => depth += 1,
            b')' => {
                depth -= 1;
                if depth == 0 {
                    end_params = Some(idx);
                    break;
                }
            }
            _ => {}
        }
    }
    let Some(end_idx) = end_params else {
        return false;
    };
    let ret = tail[end_idx + 1..].trim();
    // If there's `{` already inside `ret`, then our `{` is inside the func body (not the func's own `{`).
    !ret.contains('{') && !ret.contains("return ")
}

fn expand_blocks_and_semicolons(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len() + bytes.len() / 4);
    let mut stack: Vec<BraceKind> = Vec::new();
    let mut paren_depth = 0usize;
    let mut i = 0;
    let mut in_dq = false;
    let mut in_raw = false;
    let mut in_comment = false;

    while i < bytes.len() {
        let b = bytes[i];
        if in_comment {
            out.push(b);
            if b == b'\n' {
                in_comment = false;
            }
            i += 1;
            continue;
        }
        if in_dq {
            out.push(b);
            if b == b'\\' && i + 1 < bytes.len() {
                out.push(bytes[i + 1]);
                i += 2;
                continue;
            }
            if b == b'"' {
                in_dq = false;
            }
            i += 1;
            continue;
        }
        if in_raw {
            out.push(b);
            if b == b'`' {
                in_raw = false;
            }
            i += 1;
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            in_comment = true;
            out.extend_from_slice(b"//");
            i += 2;
            continue;
        }

        match b {
            b'"' => {
                in_dq = true;
                out.push(b'"');
                i += 1;
            }
            b'`' => {
                in_raw = true;
                out.push(b'`');
                i += 1;
            }
            b'(' => {
                paren_depth += 1;
                out.push(b'(');
                i += 1;
            }
            b')' => {
                paren_depth = paren_depth.saturating_sub(1);
                out.push(b')');
                i += 1;
            }
            b'{' => {
                let prefix_str = std::str::from_utf8(&out).unwrap_or("");
                let kind = classify_brace(prefix_str, bytes, i, paren_depth);
                stack.push(kind);
                out.push(b'{');
                i += 1;
                if matches!(kind, BraceKind::Block { .. }) {
                    // Skip spaces/tabs immediately after `{`
                    while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
                        i += 1;
                    }
                    if i < bytes.len() && bytes[i] != b'\n' {
                        out.push(b'\n');
                    }
                }
            }
            b'}' => {
                let kind = stack.pop().unwrap_or(BraceKind::Literal);
                if matches!(kind, BraceKind::Block { .. }) {
                    // Trim trailing spaces/tabs before `}` and ensure it sits on its own line
                    while matches!(out.last(), Some(b' ' | b'\t')) {
                        out.pop();
                    }
                    if out.last() != Some(&b'\n') {
                        out.push(b'\n');
                    }
                    out.push(b'}');
                    i += 1;
                    // Look ahead: keep `else`, `()`, `,`, `)`, `{`, or `;` handling tidy
                    let mut j = i;
                    while j < bytes.len() && matches!(bytes[j], b' ' | b'\t') {
                        j += 1;
                    }
                    let rest = &input[j..];
                    if rest.starts_with("else")
                        && rest.as_bytes().get(4).is_none_or(|&c| !is_ident_byte(c))
                    {
                        out.push(b' ');
                        i = j;
                    } else if rest.starts_with("()")
                        || rest.starts_with(',')
                        || rest.starts_with(')')
                        || rest.starts_with('{')
                        || rest.starts_with('`')
                    {
                        // e.g. `func() { ... }()`, `[]struct { ... }{`, `DecodeValues(x, func() { ... })`, or struct tag
                        if rest.starts_with('`') {
                            out.push(b' ');
                        }
                        i = j;
                    } else if rest.starts_with(';') {
                        // Consume `;` right after block closing `}` and break line
                        i = j + 1;
                        while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
                            i += 1;
                        }
                        if i < bytes.len() && bytes[i] != b'\n' {
                            out.push(b'\n');
                        }
                    } else if j < bytes.len() && bytes[j] != b'\n' && bytes[j] != b'}' {
                        out.push(b'\n');
                        i = j;
                    }
                } else {
                    out.push(b'}');
                    i += 1;
                }
            }
            b';' => {
                let top = stack.last().copied();
                let inside_expandable_block = matches!(top, Some(BraceKind::Block { .. }))
                    || (top.is_none() && paren_depth == 0);
                let in_header = inside_expandable_block
                    && in_control_header(std::str::from_utf8(&out).unwrap_or(""));
                if inside_expandable_block && !in_header {
                    while matches!(out.last(), Some(b' ' | b'\t')) {
                        out.pop();
                    }
                    out.push(b'\n');
                    i += 1;
                    while i < bytes.len() && matches!(bytes[i], b' ' | b'\t') {
                        i += 1;
                    }
                } else {
                    out.push(b';');
                    i += 1;
                }
            }
            b':' => {
                // Split `case X: stmt` or `default: stmt` onto separate lines inside switch blocks!
                let in_switch = matches!(
                    stack.last().copied(),
                    Some(BraceKind::Block {
                        is_switch: true,
                        ..
                    })
                );
                let is_assign = i + 1 < bytes.len() && bytes[i + 1] == b'=';
                out.push(b':');
                i += 1;
                if in_switch && !is_assign {
                    let prefix = current_line_prefix(std::str::from_utf8(&out).unwrap_or(""));
                    if (prefix.starts_with("case ") || prefix == "default:")
                        && !prefix.contains(":=")
                    {
                        let mut j = i;
                        while j < bytes.len() && matches!(bytes[j], b' ' | b'\t') {
                            j += 1;
                        }
                        if j < bytes.len() && bytes[j] != b'\n' {
                            out.push(b'\n');
                            i = j;
                        }
                    }
                }
            }
            _ => {
                out.push(b);
                i += 1;
            }
        }
    }

    String::from_utf8(out).expect("Go formatter preserves UTF-8")
}

fn is_case_label(trimmed: &str) -> bool {
    (trimmed.starts_with("case ") && trimmed.ends_with(':')) || trimmed == "default:"
}

fn line_brace_delta(trimmed: &str) -> (usize, usize) {
    // Count leading closing braces/parens and net opening braces/parens outside strings/comments
    let bytes = trimmed.as_bytes();
    let mut leading_close = 0usize;
    for &b in bytes {
        if b == b'}' || b == b')' {
            leading_close += 1;
        } else {
            break;
        }
    }
    let mut opens = 0usize;
    let mut closes = 0usize;
    let mut i = 0;
    let mut in_dq = false;
    let mut in_raw = false;
    while i < bytes.len() {
        let b = bytes[i];
        if in_dq {
            if b == b'\\' {
                i += 2;
                continue;
            }
            if b == b'"' {
                in_dq = false;
            }
            i += 1;
            continue;
        }
        if in_raw {
            if b == b'`' {
                in_raw = false;
            }
            i += 1;
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            break;
        }
        match b {
            b'"' => in_dq = true,
            b'`' => in_raw = true,
            b'{' | b'(' => opens += 1,
            b'}' | b')' => {
                if opens > 0 {
                    opens -= 1;
                } else {
                    closes += 1;
                }
            }
            _ => {}
        }
        i += 1;
    }
    // `leading_close` is already accounted for in `closes` if there were no prior opens
    let _ = leading_close;
    (opens, closes)
}

fn reindent_go(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 256);
    let mut indent = 0usize;
    // Stack of booleans: true if the block opened at that level is a `switch` block.
    let mut switch_stack: Vec<bool> = Vec::new();
    let mut in_case_body = false;

    for raw_line in input.lines() {
        let trimmed = raw_line.trim();
        if trimmed.is_empty() {
            out.push('\n');
            continue;
        }

        let (opens, closes) = line_brace_delta(trimmed);

        // Handle dedent on closing line: if a line starts with `}` or `)`, dedent once per closed block/group
        // (treating `})` on one line as closing the single +1 indent level opened by `({...`).
        if trimmed.starts_with('}') || trimmed.starts_with(')') {
            let pop_count = if closes >= 2
                && (trimmed == "})" || trimmed == "})," || trimmed.starts_with("})"))
            {
                1
            } else {
                closes
            };
            for _ in 0..pop_count {
                if let Some(was_switch) = switch_stack.pop() {
                    if was_switch {
                        if in_case_body {
                            indent = indent.saturating_sub(1);
                            in_case_body = false;
                        }
                    } else {
                        indent = indent.saturating_sub(1);
                    }
                } else {
                    indent = indent.saturating_sub(1);
                }
            }
        } else if is_case_label(trimmed)
            && switch_stack.last().copied() == Some(true)
            && in_case_body
        {
            indent = indent.saturating_sub(1);
            in_case_body = false;
        }

        for _ in 0..indent {
            out.push('\t');
        }
        out.push_str(trimmed);
        out.push('\n');

        if is_case_label(trimmed) && switch_stack.last().copied() == Some(true) {
            indent += 1;
            in_case_body = true;
            continue;
        }

        // Handle closes that weren't at the start of the line (e.g. `foo)`)
        if !(trimmed.starts_with('}') || trimmed.starts_with(')')) {
            let pop_count = closes.min(1);
            for _ in 0..pop_count {
                if let Some(was_switch) = switch_stack.pop() {
                    if was_switch && in_case_body {
                        indent = indent.saturating_sub(1);
                        in_case_body = false;
                    } else if !was_switch {
                        indent = indent.saturating_sub(1);
                    }
                } else {
                    indent = indent.saturating_sub(1);
                }
            }
        }

        // Push newly opened blocks: `gofmt` indents at most +1 tab per line even for `foo(map[...]{`.
        let is_switch_line = (trimmed.starts_with("switch ") || trimmed.starts_with("switch{"))
            && trimmed.ends_with('{');
        if opens > 0 {
            switch_stack.push(is_switch_line);
            if !is_switch_line {
                indent += 1;
            }
        }
    }

    out
}

fn parse_struct_field(line: &str) -> Option<(&str, &str, &str, Option<&str>)> {
    let tabs_len = line.bytes().take_while(|&b| b == b'\t').count();
    let tabs = &line[..tabs_len];
    let rest = &line[tabs_len..];
    if rest.is_empty() || rest.starts_with("//") || rest == "}" {
        return None;
    }
    let (before_tag, tag) = if let Some(tick) = rest.find('`') {
        (rest[..tick].trim_end(), Some(&rest[tick..]))
    } else {
        (rest.trim_end(), None)
    };
    let space = before_tag.find(' ')?;
    let name = &before_tag[..space];
    let ty = before_tag[space..].trim();
    if name.is_empty() || ty.is_empty() || !name.bytes().all(is_ident_byte) {
        return None;
    }
    Some((tabs, name, ty, tag))
}

fn align_go_blocks(input: &str) -> String {
    let lines: Vec<&str> = input.lines().collect();
    let mut out = String::with_capacity(input.len() + 256);
    let mut i = 0;

    while i < lines.len() {
        let line = lines[i];
        let trimmed = line.trim();

        // Align multi-line `struct {` blocks
        if trimmed.ends_with("struct {") {
            out.push_str(line);
            out.push('\n');
            i += 1;
            let mut group: Vec<(&str, &str, &str, Option<&str>)> = Vec::new();
            let flush_struct =
                |out: &mut String, group: &mut Vec<(&str, &str, &str, Option<&str>)>| {
                    if group.is_empty() {
                        return;
                    }
                    let max_name = group.iter().map(|(_, n, _, _)| n.len()).max().unwrap_or(0);
                    let has_any_tag = group.iter().any(|(_, _, _, t)| t.is_some());
                    let max_type = group
                        .iter()
                        .map(|(_, _, ty, _)| ty.len())
                        .max()
                        .unwrap_or(0);
                    for (tabs, name, ty, tag) in group.drain(..) {
                        out.push_str(tabs);
                        out.push_str(name);
                        for _ in 0..(max_name - name.len() + 1) {
                            out.push(' ');
                        }
                        out.push_str(ty);
                        if let Some(tag_str) = tag {
                            let pad = if has_any_tag {
                                max_type - ty.len() + 1
                            } else {
                                1
                            };
                            for _ in 0..pad {
                                out.push(' ');
                            }
                            out.push_str(tag_str);
                        }
                        out.push('\n');
                    }
                };
            while i < lines.len() {
                let inner = lines[i];
                if inner.trim() == "}" {
                    flush_struct(&mut out, &mut group);
                    out.push_str(inner);
                    out.push('\n');
                    i += 1;
                    break;
                }
                if let Some(parsed) = parse_struct_field(inner) {
                    group.push(parsed);
                } else {
                    flush_struct(&mut out, &mut group);
                    out.push_str(inner);
                    out.push('\n');
                }
                i += 1;
            }
            flush_struct(&mut out, &mut group);
            continue;
        }

        // Align multi-line `map[...]{` and keyed struct literal blocks (`"key": val,` or `Field: val,`)
        if trimmed.ends_with('{')
            && !trimmed.ends_with("struct {")
            && !trimmed.ends_with("interface {")
        {
            let is_keyed_literal = trimmed.contains("map[")
                || trimmed.ends_with("Input{")
                || trimmed.ends_with("Params{")
                || trimmed.ends_with("Result{");
            if is_keyed_literal {
                out.push_str(line);
                out.push('\n');
                i += 1;
                let mut group: Vec<(&str, &str, &str)> = Vec::new();
                let flush_kv = |out: &mut String, group: &mut Vec<(&str, &str, &str)>| {
                    if group.is_empty() {
                        return;
                    }
                    let max_key = group.iter().map(|(_, k, _)| k.len()).max().unwrap_or(0);
                    for (tabs, key, val) in group.drain(..) {
                        let _ = write!(out, "{tabs}{key}:");
                        for _ in 0..(max_key - key.len() + 1) {
                            out.push(' ');
                        }
                        let _ = writeln!(out, "{val}");
                    }
                };
                while i < lines.len() {
                    let inner = lines[i];
                    let inner_trimmed = inner.trim();
                    if inner_trimmed.starts_with('}') {
                        flush_kv(&mut out, &mut group);
                        out.push_str(inner);
                        out.push('\n');
                        i += 1;
                        break;
                    }
                    let tabs_len = inner.bytes().take_while(|&b| b == b'\t').count();
                    let tabs = &inner[..tabs_len];
                    let rest = &inner[tabs_len..];
                    if let Some((k, v)) = rest.split_once(": ")
                        && !k.contains('(')
                        && !k.contains('{')
                        && rest.ends_with(',')
                    {
                        group.push((tabs, k, v));
                    } else {
                        flush_kv(&mut out, &mut group);
                        out.push_str(inner);
                        out.push('\n');
                    }
                    i += 1;
                }
                flush_kv(&mut out, &mut group);
                continue;
            }
        }

        // Align multi-line `const (` blocks
        if trimmed == "const (" {
            out.push_str(line);
            out.push('\n');
            i += 1;
            let mut group: Vec<(&str, &str, Option<&str>, &str)> = Vec::new();
            let flush_const =
                |out: &mut String, group: &mut Vec<(&str, &str, Option<&str>, &str)>| {
                    if group.is_empty() {
                        return;
                    }
                    let max_name = group
                        .iter()
                        .map(|(_, name, _, _)| name.len())
                        .max()
                        .unwrap_or(0);
                    let max_ty = group
                        .iter()
                        .filter_map(|(_, _, ty, _)| ty.map(str::len))
                        .max()
                        .unwrap_or(0);
                    for (tabs, name, ty, rhs) in group.drain(..) {
                        let _ = write!(out, "{tabs}{name}");
                        for _ in 0..(max_name - name.len() + 1) {
                            out.push(' ');
                        }
                        if let Some(ty_str) = ty {
                            out.push_str(ty_str);
                            for _ in 0..(max_ty - ty_str.len() + 1) {
                                out.push(' ');
                            }
                        }
                        let _ = writeln!(out, "= {rhs}");
                    }
                };
            while i < lines.len() {
                let inner = lines[i];
                if inner.trim() == ")" {
                    flush_const(&mut out, &mut group);
                    out.push_str(inner);
                    out.push('\n');
                    i += 1;
                    break;
                }
                let tabs_len = inner.bytes().take_while(|&b| b == b'\t').count();
                let tabs = &inner[..tabs_len];
                let rest = &inner[tabs_len..];
                if let Some((lhs, rhs)) = rest.split_once(" = ") {
                    let lhs = lhs.trim();
                    let (name, ty) = match lhs.split_once(' ') {
                        Some((n, t)) => (n.trim(), Some(t.trim())),
                        None => (lhs, None),
                    };
                    group.push((tabs, name, ty, rhs.trim_start()));
                } else {
                    flush_const(&mut out, &mut group);
                    out.push_str(inner);
                    out.push('\n');
                }
                i += 1;
            }
            flush_const(&mut out, &mut group);
            continue;
        }

        out.push_str(line);
        out.push('\n');
        i += 1;
    }

    out
}

fn is_top_level_decl_start(line: &str) -> bool {
    !line.starts_with('\t')
        && (line.starts_with("func ")
            || line.starts_with("type ")
            || line.starts_with("const ")
            || line.starts_with("var ")
            || line.starts_with("//"))
}

fn normalize_blank_lines(input: &str) -> String {
    let raw: Vec<&str> = input.lines().collect();
    let mut out = String::with_capacity(input.len() + 16);
    let mut prev_blank = false;
    let mut prev_opened = false;
    let mut prev_top_close = false;
    let mut prev_top_decl_kind: Option<&'static str> = None;

    for (idx, line) in raw.iter().enumerate() {
        let trimmed = line.trim_end();
        let is_blank = trimmed.is_empty();
        if is_blank {
            let next_closes = raw
                .get(idx + 1)
                .is_some_and(|next| matches!(next.trim(), "}" | ")"));
            if prev_blank || prev_opened || next_closes {
                continue;
            }
            out.push('\n');
            prev_blank = true;
            prev_top_close = false;
            prev_top_decl_kind = None;
            continue;
        }
        let cur_top_decl_kind = if trimmed.starts_with("const ") {
            Some("const")
        } else if trimmed.starts_with("var ") {
            Some("var")
        } else if trimmed.starts_with("type ") {
            Some("type")
        } else if trimmed.starts_with("func ") {
            Some("func")
        } else {
            None
        };
        let needs_gap = !prev_blank
            && ((prev_top_close && is_top_level_decl_start(trimmed))
                || (prev_top_decl_kind.is_some()
                    && cur_top_decl_kind.is_some()
                    && prev_top_decl_kind != cur_top_decl_kind));
        if needs_gap {
            out.push('\n');
        }
        out.push_str(trimmed);
        out.push('\n');
        prev_blank = false;
        prev_opened = trimmed.ends_with('{') || trimmed.ends_with('(');
        prev_top_close = trimmed == "}" || trimmed == ")";
        prev_top_decl_kind = cur_top_decl_kind;
    }

    out
}
