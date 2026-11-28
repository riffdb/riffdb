"""Which Rust source in `crates/*/src` a production build compiles.

Shared by the repository checks that must tell production code from code
compiled only for tests: scripts/check-no-upgrade-path and
scripts/check-production-prints. A file is test-only when every `mod` path from
a crate root that reaches it is gated by `#[cfg(test)]` or `test-fixtures`,
never by its name; an item, statement, match arm or variant is test-only when
the attribute that precedes it gates it the same way.
"""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path

GATED_CFG = re.compile(
    r'#\[cfg\(\s*(?:test|feature\s*=\s*"test-fixtures"'
    r'|any\(\s*(?:(?:test|feature\s*=\s*"test-fixtures")\s*,?\s*)+\)'
    r"|all\(\s*test\b[^\]]*\))\s*\)\]"
)
MOD_DECLARATION = re.compile(r"^\s*(?:pub(?:\([^)]*\))?\s+)?mod\s+(\w+)\s*;")
PATH_ATTRIBUTE = re.compile(r'#\[path\s*=\s*"([^"]+)"\]')
# An item or statement whose closing brace ends it. A macro invocation such as
# `thread_local! { .. }` is one: a gated invocation must not stretch over the
# items after it while the scanner waits for a `;` or `,` that never comes.
ITEM_KEYWORDS = re.compile(
    r"^\s*(?:pub(?:\([^)]*\))?\s+)?(?:(?:const\s+fn|async\s+fn|unsafe\s+fn|fn|impl|mod|struct|enum"
    r"|use|const|static|let|if|match|type|trait|for|while|loop)\b|[A-Za-z_][\w:]*!\s*[({\[])"
)


INCLUDE_MACRO = re.compile(r'\binclude!\s*\(\s*"([^"]+)"\s*\)')


def lex(text: str) -> tuple[list[str], list[str]]:
    """Two same-shaped views of Rust source: comments blanked, and comments
    plus the contents of string, raw-string, byte-string and char literals
    blanked. Structure (braces, keywords, readers) is read from the second, so
    a literal `{`, `}`, `"` or `//` can neither open, close nor hide code;
    attribute and `include!` arguments are read from the first."""
    plain = list(text)
    code = list(text)
    index = 0
    length = len(text)

    def blank(start: int, end: int, both: bool) -> None:
        for position in range(start, end):
            if text[position] != "\n":
                code[position] = " "
                if both:
                    plain[position] = " "

    def ident(position: int) -> bool:
        return position >= 0 and (text[position].isalnum() or text[position] == "_")

    while index < length:
        char = text[index]
        if text.startswith("//", index):
            end = text.find("\n", index)
            end = length if end < 0 else end
            blank(index, end, True)
            index = end
        elif text.startswith("/*", index):
            depth, position = 1, index + 2
            while position < length and depth:
                if text.startswith("/*", position):
                    depth, position = depth + 1, position + 2
                elif text.startswith("*/", position):
                    depth, position = depth - 1, position + 2
                else:
                    position += 1
            blank(index, position, True)
            index = position
        elif char in "rb" and not ident(index - 1):
            # r"..", r#".."#, br"..", b"..", b'.'
            position = index + 1 if char == "r" else index + 1
            if char == "b" and position < length and text[position] == "r":
                position += 1
            raw = text[index] == "r" or (char == "b" and text[index + 1 : index + 2] == "r")
            hashes = 0
            while raw and position < length and text[position] == "#":
                hashes, position = hashes + 1, position + 1
            if raw and position < length and text[position] == '"':
                closing = '"' + "#" * hashes
                end = text.find(closing, position + 1)
                end = length if end < 0 else end
                blank(position + 1, end, False)
                index = end + len(closing)
            elif not raw and position < length and text[position] in "\"'":
                index = position
            else:
                index += 1
        elif char == '"':
            position = index + 1
            while position < length and text[position] != '"':
                position += 2 if text[position] == "\\" else 1
            blank(index + 1, min(position, length), False)
            index = position + 1
        elif char == "'":
            # A char literal, never a lifetime or label.
            if text[index + 1 : index + 2] == "\\":
                end = text.find("'", index + 3)
            elif index + 2 < length and text[index + 2] == "'":
                end = index + 2
            else:
                end = -1
            if end > 0:
                blank(index + 1, end, False)
                index = end + 1
            else:
                index += 1
        else:
            index += 1
    return "".join(plain).split("\n"), "".join(code).split("\n")


def source_views(root: Path, name: str) -> tuple[list[str], list[str]] | None:
    try:
        return lex((root / name).read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError):
        return None


def gated_lines(views: tuple[list[str], list[str]]) -> set[int]:
    """Zero-based line indexes inside an item, statement, match arm or enum
    variant gated to tests by the attribute that precedes it."""
    lines, code = views
    gated: set[int] = set()
    index = 0
    while index < len(lines):
        found = GATED_CFG.search(lines[index])
        if not found:
            index += 1
            continue
        start = index
        # `#[cfg(test)] use x;` gates the rest of its own line, not the next.
        rest = lines[index][found.end() :]
        while rest.strip().startswith("#["):
            close = rest.find("]")
            rest = rest[close + 1 :] if close >= 0 else ""
        column = 0
        if rest.strip():
            column = len(lines[index]) - len(rest)
            first = rest
        else:
            index += 1
            while index < len(lines) and lines[index].strip().startswith("#["):
                index += 1
            if index >= len(lines):
                break
            first = lines[index]
        commas_end = not ITEM_KEYWORDS.match(first)
        stream = [
            (row, char)
            for row in range(index, len(code))
            for char in (code[row] + "\n")[column if row == index else 0 :]
        ]
        depth = 0
        arrow = False
        end = index
        position = 0
        while position < len(stream):
            row, char = stream[position]
            end = row
            following = "".join(c for _, c in stream[position + 1 : position + 12]).lstrip()
            if char in "({[":
                depth += 1
            elif char in ")}]":
                depth -= 1
                if depth < 0:
                    break
                if depth == 0 and char == "}":
                    # A destructuring pattern continues into `=`, `..` or a
                    # guard; an `if` continues into `else`; an arm or variant
                    # continues to its comma unless its body was this block.
                    if (following.startswith("=") and not following.startswith("=>")) or following.startswith(
                        "else"
                    ):
                        pass
                    elif following.startswith("=>") or following.startswith("if "):
                        pass
                    elif not commas_end or arrow:
                        break
            elif depth == 0 and char == "=" and position + 1 < len(stream) and stream[position + 1][1] == ">":
                arrow = True
            elif depth == 0 and (char == ";" or (char == "," and commas_end)):
                break
            position += 1
        gated.update(range(start, end + 1))
        index = end + 1
    return gated


def module_file(root: Path, declaring: str, module: str, path_attribute: str | None) -> list[str]:
    declaring_path = Path(declaring)
    if declaring_path.name in {"lib.rs", "main.rs", "mod.rs"}:
        directory = declaring_path.parent
    else:
        directory = declaring_path.parent / declaring_path.stem
    if path_attribute is not None:
        # Relative to the declaring file's directory; `..` is resolved so a
        # path cannot reach a file under a name the graph does not know.
        return [os.path.normpath(str(declaring_path.parent / path_attribute))]
    return [str(directory / f"{module}.rs"), str(directory / module / "mod.rs")]


def crate_roots(sources: set[str]) -> set[str]:
    """The library and binary roots of every crate: `src/lib.rs`, `src/main.rs`
    and `src/bin/**`."""
    roots: set[str] = set()
    for name in sources:
        parts = name.split("/")
        if len(parts) >= 4 and parts[0] == "crates" and parts[2] == "src":
            if len(parts) == 4 and parts[3] in {"lib.rs", "main.rs"}:
                roots.add(name)
            elif parts[3] == "bin":
                roots.add(name)
    return roots


def gated_modules(root: Path, names: list[str]) -> set[str]:
    """Files compiled only for tests: every `mod` path from a crate root that
    reaches them is gated. A file no root reaches is not exempt."""
    sources = {name for name in names if name.startswith("crates/") and name.endswith(".rs")}
    declared: dict[str, list[tuple[str, bool]]] = {}
    for name in sources:
        views = source_views(root, name)
        if views is None:
            continue
        lines, code = views
        children: list[tuple[str, bool]] = []
        inside_gated = gated_lines(views)
        for number, line in enumerate(lines):
            # `include!("x.rs")` compiles x.rs where it stands: an edge gated
            # exactly when the macro's own line is.
            for included in INCLUDE_MACRO.finditer(line):
                if code[number][included.start() : included.start() + 8] != "include!":
                    continue
                target = os.path.normpath(str(Path(name).parent / included.group(1)))
                if target in sources:
                    children.append((target, number in inside_gated))
            match = MOD_DECLARATION.match(code[number])
            if not match:
                continue
            attributes = []
            back = number - 1
            while back >= 0 and lines[back].strip().startswith("#["):
                attributes.append(lines[back])
                back -= 1
            gated = number in inside_gated or any(GATED_CFG.search(attribute) for attribute in attributes)
            path_attribute = None
            for attribute in attributes:
                found = PATH_ATTRIBUTE.search(attribute)
                if found:
                    path_attribute = found.group(1)
            for candidate in module_file(root, name, match.group(1), path_attribute):
                normalized = os.path.normpath(candidate)
                if normalized in sources:
                    children.append((normalized, gated))
        declared[name] = children
    # Reachable from a crate root through ungated declarations only: compiled
    # into a production build whatever the file is called.
    production = set(crate_roots(sources))
    pending = list(production)
    while pending:
        parent = pending.pop()
        for child, gated in declared.get(parent, []):
            if not gated and child not in production:
                production.add(child)
                pending.append(child)
    reached: set[str] = set(crate_roots(sources))
    pending = list(reached)
    while pending:
        parent = pending.pop()
        for child, _ in declared.get(parent, []):
            if child not in reached:
                reached.add(child)
                pending.append(child)
    return reached - production



def tracked_files(root: Path) -> list[str]:
    try:
        listed = subprocess.run(
            ["git", "-C", str(root), "ls-files", "-z", "--cached", "--others", "--exclude-standard"],
            check=True,
            capture_output=True,
        ).stdout
        return sorted({name for name in listed.decode("utf-8", "surrogateescape").split("\0") if name})
    except (OSError, subprocess.CalledProcessError):
        return sorted(
            str(path.relative_to(root))
            for path in root.rglob("*")
            if path.is_file() and "target" not in path.relative_to(root).parts
        )

