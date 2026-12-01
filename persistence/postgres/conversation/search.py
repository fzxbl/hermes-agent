"""Message search of the Postgres backend (``SessionSearch``) over the ``pg_trgm`` GIN indexes of ``messages``.

A query is sanitized and routed exactly as the contract describes (word, substring retry, any-word relaxation, ``tool`` role and CJK
routes). Each route first narrows the rows in SQL with the contract's filters and ``ILIKE`` patterns that are necessary for a match,
which the trigram indexes serve (``ILIKE`` needs no operator qualification; the ``pg_trgm`` operators and functions live in
``public`` and would need ``public.`` in front of them), then settles the match, order, paging and snippet on the narrowed rows with
the word and substring rules of ``_search_query``. Postgres keeps the indexes current on every write, so nothing is ever deferred:
a rebuild reports 0 indexes, a retry False, and the progress read serves the markers a backfill would leave in ``state_meta``.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Collection, Mapping, Optional, Sequence

import psycopg

from persistence import MessageId, SessionId
from persistence.conversation.search import (
    SEARCH_RESULT_FIELDS, SearchContext, SearchHit, SearchIndexRebuildStatus, SearchSort,
)

from .._backend import PostgresStore, register_repository
from .._errors import translated
from . import _search_query as q
from ._common import escape_like, marker, rows
from ._message_codec import JSON_PREFIX, decode_content
from ._message_snapshot import reader

__all__ = ["PostgresSessionSearch"]

_STORED_JSON_PREFIX = "\x00json:"
_WORD_COLUMNS = ("m.content", "m.tool_name", "m.tool_calls")
_SUBSTRING_COLUMNS = ("m.content", "m.tool_name")
_MAX_PATTERNS = 64
_DELEGATE = marker("s.model_config", "_delegate_from")
_SELECT = ("SELECT m.id, m.session_id, m.role, m.content, m.tool_name, m.tool_calls, m.timestamp, s.source, s.model, s.started_at, "
           f"({_DELEGATE} IS NOT NULL) AS delegate_child FROM messages m JOIN sessions s ON s.id = m.session_id")
# The substring index skips tool rows, ``cron`` / ``subagent`` sessions and delegate children.
_INDEXED = ("m.role <> 'tool' AND s.source <> ALL(%s) AND " + _DELEGATE + " IS NULL", [list(q.TRIGRAM_EXCLUDED_SOURCES)])
_SUPERSEDED = ("(m.active = 0 AND m.compacted = 1) OR (m.active = 0 AND m.compacted = 0 AND EXISTS (SELECT 1 FROM messages t "
               "WHERE t.session_id = m.session_id AND t.id <> m.id AND t.message_uid = m.message_uid "
               "AND NOT (t.active = 0 AND t.compacted = 0) AND t.content IS DISTINCT FROM m.content))")


@dataclass(frozen=True)
class _Row:
    id: int
    session_id: str
    role: str
    content: Optional[str]
    tool_name: Optional[str]
    tool_calls: Optional[str]
    timestamp: float
    source: Optional[str]
    model: Optional[str]
    started_at: Optional[float]
    delegate_child: bool

    def word_columns(self) -> list[str]:
        content = (self.content or "")[:q.FTS_TOOL_CONTENT_PREFIX_CHARS] if self.role == "tool" else self.content or ""
        return [content, self.tool_name or "", self.tool_calls or ""]

    def substring_indexed(self) -> bool:
        return self.role != "tool" and self.source not in q.TRIGRAM_EXCLUDED_SOURCES and not self.delegate_child

    def substring_columns(self) -> list[str]:
        return [self.content or "", self.tool_name or ""]

    def like_columns(self) -> list[Optional[str]]:
        return [self.content, self.tool_name, self.tool_calls]


def _row(found: Mapping[str, Any]) -> _Row:
    content = found["content"]
    if isinstance(content, str) and content.startswith(JSON_PREFIX):
        content = _STORED_JSON_PREFIX + content[len(JSON_PREFIX):]
    return _Row(found["id"], found["session_id"], found["role"], content, found["tool_name"], found["tool_calls"],
                found["timestamp"], found["source"], found["model"], found["started_at"], bool(found["delegate_child"]))


def _search_fields(fields: Optional[Collection[str]]) -> Optional[tuple[str, ...]]:
    """The requested projection in canonical order."""
    if fields is None:
        return None
    if isinstance(fields, str):
        raise TypeError("search fields must be a collection of field names, not a string")
    requested = set(fields)
    unknown = requested.difference(SEARCH_RESULT_FIELDS)
    if unknown:
        raise ValueError(f"unknown search result field(s): {', '.join(sorted(unknown))}")
    return tuple(field for field in SEARCH_RESULT_FIELDS if field in requested)


def _page(found: list[Any], limit: int, offset: int) -> list[Any]:
    """SQL ``LIMIT`` / ``OFFSET`` semantics: a negative limit is no limit, a negative offset is zero."""
    start = max(0, offset)
    return found[start:] if limit < 0 else found[start:start + limit]


def _ranked(found: list[_Row], sort: SearchSort) -> list[_Row]:
    if sort is SearchSort.NEWEST:
        return sorted(found, key=lambda r: (-r.timestamp, r.id))
    if sort is SearchSort.OLDEST:
        return sorted(found, key=lambda r: (r.timestamp, r.id))
    return sorted(found, key=lambda r: r.id)


def _filters(*, include_inactive: bool, source_filter: Optional[Sequence[str]], exclude_sources: Optional[Sequence[str]],
             role_filter: Optional[Sequence[str]], after_ts: Optional[int], before_ts: Optional[int],
             session_ids: Optional[Sequence[str]], compacted_in_session: Optional[str]) -> tuple[str, list[Any]]:
    """The ``WHERE`` text and parameters of the filters every route shares."""
    where, params = ["COALESCE(m.display_kind, '') <> 'hidden'"], []
    if compacted_in_session is not None:
        where.append(f"m.session_id = %s AND ({_SUPERSEDED})")
        params.append(compacted_in_session)
    elif not include_inactive:
        where.append("NOT (m.active = 0 AND m.compacted = 0)")
    for clause, value in (
        ("s.source = ANY(%s)", None if source_filter is None else list(source_filter)),
        ("s.source <> ALL(%s)", list(exclude_sources) if exclude_sources else None),
        ("m.role = ANY(%s)", list(role_filter) if role_filter else None),
        ("s.started_at >= %s", None if after_ts is None else int(after_ts)),
        ("s.started_at < %s", None if before_ts is None else int(before_ts)),
        ("m.session_id = ANY(%s)", None if session_ids is None else list(session_ids)),
    ):
        if value is not None:
            where.append(clause)
            params.append(value)
    return " AND ".join(where), params


def _narrowing(patterns: Optional[Sequence[str]], columns: Sequence[str]) -> tuple[str, list[str]]:
    """``ILIKE`` clause over ``columns`` for any of ``patterns``; empty text for none (a rare long query reads unnarrowed)."""
    if patterns is None or len(patterns) > _MAX_PATTERNS:
        return "", []
    return "(" + " OR ".join(f"{column} ILIKE %s" for pattern in patterns for column in columns) + ")", [
        pattern for pattern in patterns for _ in columns]


class _Corpus:
    """The rows one query reads: the shared filters plus a route's narrowing."""

    def __init__(self, conn: psycopg.Connection, where: str, params: list[Any]) -> None:
        self._conn, self._where, self._params = conn, where, params

    def fetch(self, patterns: Optional[Sequence[str]], columns: Sequence[str], *, indexed: bool = False) -> list[_Row]:
        """Candidate rows in id order; a pattern list that is empty (not ``None``) has no candidates."""
        if patterns is not None and not patterns:
            return []
        clause, values = _narrowing(patterns, columns)
        where, params = [self._where], list(self._params)
        if indexed:
            where.append(_INDEXED[0])
            params += _INDEXED[1]
        if clause:
            where.append(clause)
            params += values
        return [_row(found) for found in rows(self._conn, f"{_SELECT} WHERE {' AND '.join(where)} ORDER BY m.id", params)]


def _word_route(corpus: _Corpus, tree: Any) -> list[tuple[_Row, str]]:
    phrases = {}
    for row in corpus.fetch(q.word_tree_patterns(tree), _WORD_COLUMNS):
        matched = q.matched_phrases(tree, row.word_columns(), q.word_hits)
        if matched:
            phrases[row.id] = (row, matched)
    return [(row, q.word_snippet(row.word_columns(), matched)) for row, matched in phrases.values()]


def _substring_route(corpus: _Corpus, tree: Any) -> list[tuple[_Row, str]]:
    out = []
    for row in corpus.fetch(q.substring_tree_patterns(tree), _SUBSTRING_COLUMNS, indexed=True):
        matched = q.matched_phrases(tree, row.substring_columns(), q.substring_hits)
        if matched:
            out.append((row, q.substring_snippet(row.substring_columns(), matched)))
    return out


def _tree(text: str) -> Optional[Any]:
    try:
        return q.parse_query(text)
    except q.QuerySyntaxError:
        return None


def _ordered(found: list[tuple[_Row, Any]], sort: SearchSort, limit: int, offset: int) -> list[tuple[_Row, Any]]:
    by_id = {row.id: snippet for row, snippet in found}
    return [(row, by_id[row.id]) for row in _page(_ranked([row for row, _ in found], sort), limit, offset)]


def _substring_retry(corpus: _Corpus, text: str) -> list[tuple[_Row, str]]:
    """The zero-result retry over the substring index, for a query whose words all have three or more characters."""
    bare = text.strip('"').strip()
    tokens = q.non_operator_tokens(bare)
    tree = None if not tokens or any(len(token) < 3 for token in tokens) else _tree(q.quote_tokens(bare))
    return [] if tree is None else _substring_route(corpus, tree)


def _word_search(corpus: _Corpus, text: str, sort: SearchSort, limit: int, offset: int) -> list[tuple[_Row, Optional[str]]]:
    tree = _tree(text)
    if tree is None:
        return []
    found = _ordered(_word_route(corpus, tree), sort, limit, offset)
    if not found:
        found = _ordered(_substring_retry(corpus, text), sort, limit, offset)
    relaxed = q.or_relaxed(text) if not found else None
    relaxed_tree = None if relaxed is None else _tree(relaxed)
    return _ordered(_word_route(corpus, relaxed_tree), sort, limit, offset) if relaxed_tree is not None else found


def _like_patterns(terms: Sequence[str]) -> list[str]:
    return sorted({f"%{escape_like(term)}%" for term in terms})


def _tool_search(corpus: _Corpus, text: str, sort: SearchSort, limit: int, offset: int) -> list[tuple[_Row, Optional[str]]]:
    groups, first = q.like_boolean(text)
    if first is None:
        return []

    def present(row: _Row, term: str) -> bool:
        return any(q.like_contains(column, term) for column in row.like_columns())

    candidates = corpus.fetch(_like_patterns([term for group in groups for term, negated in group if not negated]), _WORD_COLUMNS)
    matched = [row for row in candidates if any(all(present(row, term) != negated for term, negated in group) for group in groups)]
    ordered = sorted(matched, key=lambda r: (r.timestamp, r.id), reverse=sort is not SearchSort.OLDEST)
    return [(row, q.like_snippet(row.content, first)) for row in _page(ordered, limit, offset)]


def _cjk_search(corpus: _Corpus, text: str, unindexed: bool, sort: SearchSort, limit: int, offset: int) -> list[tuple[_Row, Optional[str]]]:
    """CJK text: the substring index when every CJK word has three or more CJK characters, else any word by LIKE, newest first."""
    raw = q.strip_cjk_wildcards(text).strip('"').strip()
    tokens = q.non_operator_tokens(raw)
    short = any(q.count_cjk(token) < 3 for token in tokens if any(q.is_cjk(char) for char in token))
    if q.count_cjk(raw) >= 3 and not short and not unindexed:
        tree = _tree(q.quote_tokens(raw))
        if tree is not None:
            return _ordered(_substring_route(corpus, tree), sort, limit, offset)
    terms = tokens or [raw]
    matched = [row for row in corpus.fetch(_like_patterns(terms), _WORD_COLUMNS)
               if any(q.like_contains(column, term) for term in terms for column in row.like_columns())]
    ordered = sorted(matched, key=lambda r: (r.timestamp, r.id), reverse=True)
    return [(row, q.like_snippet(row.content, terms[0])) for row in _page(ordered, limit, offset)]


def _flatten(decoded: Any) -> str:
    """A multimodal part list as its joined text (or the placeholder); a string passes through."""
    if isinstance(decoded, list):
        parts = [p.get("text", "") for p in decoded if isinstance(p, dict) and p.get("type") == "text"]
        return " ".join(t for t in parts if t).strip() or "[multimodal content]"
    return decoded if isinstance(decoded, str) else ""


_NEIGHBOUR = ("SELECT role, content FROM messages WHERE session_id = %s AND (timestamp, id) {op} (%s, %s) "
              "ORDER BY timestamp {order}, id {order} LIMIT 1")


def _context(conn: psycopg.Connection, row: _Row) -> tuple[SearchContext, ...]:
    """The previous row, the row and the next row of its session by (timestamp, id), whatever their visibility."""
    args = (row.session_id, row.timestamp, row.id)
    own = rows(conn, "SELECT role, content FROM messages WHERE id = %s", (row.id,))
    around = (*rows(conn, _NEIGHBOUR.format(op="<", order="DESC"), args), *own, *rows(conn, _NEIGHBOUR.format(op=">", order="ASC"), args))
    return tuple(SearchContext(found["role"], _flatten(decode_content(found["content"]))[:200]) for found in around)


class PostgresSessionSearch:
    """Message search over the bound profile's schema; the index is the ``pg_trgm`` GIN indexes, always current."""

    def __init__(self, store: PostgresStore) -> None:
        self._store = store

    def rebuild_search_index(self) -> int:
        return 0

    def retry_deferred_search_recovery(self) -> bool:
        return False

    def any_term_query(self, query: str) -> Optional[str]:
        return q.or_relaxed(q.sanitize_query(query or ""))

    def search_index_rebuild_status(self) -> Optional[SearchIndexRebuildStatus]:
        with translated(), reader(self._store) as conn:
            meta = {r["key"]: r["value"] for r in rows(
                conn, "SELECT key, value FROM state_meta WHERE key IN ('fts_rebuild_high_water', 'fts_rebuild_progress')")}
        total = int(meta.get("fts_rebuild_high_water") or 0)
        return SearchIndexRebuildStatus(total=total, indexed=int(meta.get("fts_rebuild_progress") or 0)) if total > 0 else None

    def search_messages(self, query: str, *, source_filter: Optional[Sequence[str]] = None,
                        exclude_sources: Optional[Sequence[str]] = None, role_filter: Optional[Sequence[str]] = None,
                        limit: int = 20, offset: int = 0, sort: SearchSort = SearchSort.RELEVANCE, include_inactive: bool = False,
                        fields: Optional[Collection[str]] = None, after_ts: Optional[int] = None, before_ts: Optional[int] = None,
                        session_ids: Optional[Sequence[str]] = None, compacted_in_session: Optional[str] = None) -> tuple[SearchHit, ...]:
        projection = _search_fields(fields)
        if not query or not query.strip():
            return ()
        text = q.sanitize_query(query)
        if not text:
            return ()
        where, params = _filters(include_inactive=include_inactive, source_filter=source_filter, exclude_sources=exclude_sources,
                                 role_filter=role_filter, after_ts=after_ts, before_ts=before_ts, session_ids=session_ids,
                                 compacted_in_session=compacted_in_session)
        with translated(), reader(self._store) as conn:
            corpus = _Corpus(conn, where, params)
            if role_filter and "tool" in role_filter:
                found = _tool_search(corpus, text, sort, limit, offset)
            elif any(q.is_cjk(char) for char in text):
                unindexed = bool(source_filter) and any(src in q.TRIGRAM_EXCLUDED_SOURCES for src in source_filter or ())
                found = _cjk_search(corpus, text, unindexed, sort, limit, offset)
            else:
                found = _word_search(corpus, text, sort, limit, offset)
            wanted = SEARCH_RESULT_FIELDS if projection is None else projection
            return tuple(_hit(conn, row, snippet, wanted) for row, snippet in found)


_ROW_FIELDS = {"session_id": "session_id", "role": "role", "timestamp": "timestamp", "tool_name": "tool_name", "source": "source",
               "model": "model", "session_started": "started_at"}


def _hit(conn: psycopg.Connection, row: _Row, snippet: Optional[str], wanted: Sequence[str]) -> SearchHit:
    values: dict[str, Any] = {name: getattr(row, attribute) for name, attribute in _ROW_FIELDS.items()}
    values["session_id"] = SessionId(row.session_id)
    values.update(message_id=MessageId(row.id), snippet=snippet)
    if "context" in wanted:
        values["context"] = _context(conn, row)
    names = {"id": "message_id"}
    return SearchHit(**{names.get(name, name): values[names.get(name, name)] for name in wanted})


register_repository("search", PostgresSessionSearch)
