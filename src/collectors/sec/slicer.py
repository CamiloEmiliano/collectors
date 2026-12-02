"""Lossless structural SEC filing section & exhibit slicer (ADR-00004 Stage 4b).

Strictly adheres to the zero-a-priori-decisions invariant:
- Zero text truncation (preserves arbitrarily long 10-K / exhibit narratives verbatim).
- Zero domain-specific stoplists (keeps all narrative exhibits regardless of subject matter).
- Pure structural parsing only: HTML-to-text normalization, binary-media exhibit exclusion,
  canonical Form 8-K item code extraction, and header-anchored section slicing.
"""

from __future__ import annotations

from html.parser import HTMLParser
from pathlib import PurePosixPath
import re
from typing import Dict, List, Optional, Sequence, Tuple

from collectors.sec.canon import (
    SECFormType,
    get_section_patterns,
    normalize_8k_item_code,
)


_EXCLUDED_EXHIBIT_TYPES_RE = re.compile(
    r"^(?:EX[- \t]*)?(?:101|104)(?:\b|[._-])|^(?:GRAPHIC|ZIP|EXCEL|PDF)\b",
    re.IGNORECASE,
)

_EXCLUDED_BINARY_EXTS: Tuple[str, ...] = (
    ".jpg",
    ".jpeg",
    ".png",
    ".gif",
    ".svg",
    ".bmp",
    ".ico",
    ".pdf",
    ".zip",
    ".gz",
    ".tar",
    ".xls",
    ".xlsx",
    ".doc",
    ".docx",
    ".xsd",
    ".cal",
    ".def",
    ".lab",
    ".pre",
)

_PROSE_8K_ITEM_RE = re.compile(r"\bItem\s+(\d+\.\d{2})\b", re.IGNORECASE)
_HTML_TAG_HINT_RE = re.compile(r"<[a-zA-Z!/][^>]*>")
_MULTI_BLANK_LINES_RE = re.compile(r"\n{3,}")
_HORIZONTAL_SPACE_RE = re.compile(r"[ \t\f\v]+")

_BLOCK_TAGS = frozenset(
    {
        "address",
        "article",
        "aside",
        "blockquote",
        "br",
        "dd",
        "div",
        "dl",
        "dt",
        "footer",
        "h1",
        "h2",
        "h3",
        "h4",
        "h5",
        "h6",
        "header",
        "hr",
        "li",
        "main",
        "nav",
        "ol",
        "p",
        "pre",
        "section",
        "table",
        "td",
        "th",
        "tr",
        "ul",
    }
)
_SKIP_CONTENT_TAGS = frozenset({"script", "style"})


class _LosslessHTMLTextExtractor(HTMLParser):
    """Stdlib HTML-to-text extractor preserving paragraph boundaries without truncation."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self._parts: List[str] = []
        self._skip_depth: int = 0

    def handle_starttag(self, tag: str, attrs: List[Tuple[str, Optional[str]]]) -> None:
        lower = tag.lower()
        if lower in _SKIP_CONTENT_TAGS:
            self._skip_depth += 1
            return
        if self._skip_depth == 0 and lower in _BLOCK_TAGS:
            self._parts.append("\n")

    def handle_endtag(self, tag: str) -> None:
        lower = tag.lower()
        if lower in _SKIP_CONTENT_TAGS:
            if self._skip_depth > 0:
                self._skip_depth -= 1
            return
        if self._skip_depth == 0 and lower in _BLOCK_TAGS:
            self._parts.append("\n")

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0:
            self._parts.append(data)

    def get_text(self) -> str:
        raw = "".join(self._parts).replace("\r\n", "\n").replace("\r", "\n")
        lines = [_HORIZONTAL_SPACE_RE.sub(" ", line).strip() for line in raw.split("\n")]
        joined = "\n".join(lines)
        return _MULTI_BLANK_LINES_RE.sub("\n\n", joined).strip()


def strip_html_to_text(raw_content: str) -> str:
    """Normalize raw HTML or plain text into clean UTF-8 text without truncating content."""
    if not raw_content:
        return ""
    if not _HTML_TAG_HINT_RE.search(raw_content):
        return raw_content.replace("\r\n", "\n").replace("\r", "\n").strip()

    parser = _LosslessHTMLTextExtractor()
    parser.feed(raw_content)
    parser.close()
    return parser.get_text()


def is_text_exhibit(exhibit_type: str, filename: Optional[str] = None) -> bool:
    """Return True for narrative/text/XML exhibits and False for binary/XBRL-taxonomy assets.

    Does NOT apply any domain-specific content filtering (e.g., retains all EX-10 contracts).
    """
    cleaned_type = exhibit_type.strip()
    if cleaned_type and _EXCLUDED_EXHIBIT_TYPES_RE.match(cleaned_type):
        return False
    if filename:
        suffix = PurePosixPath(filename.strip().lower()).suffix
        if suffix in _EXCLUDED_BINARY_EXTS:
            return False
    return True


def extract_8k_item_codes(
    text: str,
    reported_items: Sequence[str] = (),
) -> Tuple[str, ...]:
    """Extract and normalize canonical statutory Form 8-K item codes (`Item X.XX`)."""
    seen: set[str] = set()
    ordered: List[str] = []

    def _add(raw_token: str) -> None:
        normalized = normalize_8k_item_code(raw_token)
        if normalized is not None and normalized not in seen:
            seen.add(normalized)
            ordered.append(normalized)

    for entry in reported_items:
        for token in re.split(r"[,;]+", str(entry)):
            if token.strip():
                _add(token)

    for match in _PROSE_8K_ITEM_RE.finditer(text):
        _add(match.group(1))

    return tuple(ordered)


def slice_filing_sections(
    text: str,
    form_type: Optional[str | SECFormType] = None,
) -> Dict[str, str]:
    """Slice a filing verbatim along canonical statutory section headers without truncation.

    When the same canonical section header appears multiple times (such as once in a short
    Table of Contents and again in the filing body), the longest substantive slice is retained.
    If no canonical section headers match, returns `{"body": normalized_text}`.
    """
    normalized = text.replace("\r\n", "\n").replace("\r", "\n").strip()
    if not normalized:
        return {}

    patterns = get_section_patterns(form_type)
    raw_hits: List[Tuple[int, int, str]] = []
    for canonical_name, pattern in patterns:
        for match in pattern.finditer(normalized):
            raw_hits.append((match.start(), match.end(), canonical_name))

    if not raw_hits:
        return {"body": normalized}

    # Sort by start position ascending, preferring longer header match on exact ties
    raw_hits.sort(key=lambda item: (item[0], -(item[1] - item[0])))

    # Deduplicate overlapping header matches at the same start offset
    hits: List[Tuple[int, int, str]] = []
    for start, end, name in raw_hits:
        if hits and start < hits[-1][1]:
            continue
        hits.append((start, end, name))

    sections: Dict[str, str] = {}
    for idx, (start, _end, name) in enumerate(hits):
        next_start = hits[idx + 1][0] if idx + 1 < len(hits) else len(normalized)
        body = normalized[start:next_start].strip()
        if not body:
            continue
        existing = sections.get(name)
        if existing is None or len(body) > len(existing):
            sections[name] = body

    if not sections:
        return {"body": normalized}
    return sections


__all__ = [
    "extract_8k_item_codes",
    "is_text_exhibit",
    "slice_filing_sections",
    "strip_html_to_text",
]
