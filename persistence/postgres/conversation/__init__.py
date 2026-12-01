"""Postgres repositories of the conversation family: ``sessions``, ``messages``, ``lineage``, ``search``, ``usage`` and ``usage_analytics``.

Modules:
- ``sessions``: the ``SessionRepository`` assembly, creation and the lifecycle verbs.
- ``sessions_titles_config``: titles, ``model_config``, the system-prompt snapshot and tool pin, flags and backfills.
- ``sessions_listing``: listings, counts, searches, the recent browse, the roster and the cron and gateway reads.
- ``sessions_delete``: the delete verbs and the retirement fence they publish.
- ``stored_reads``: the picker's session facts and the lookups by workspace and subagent marker.
- ``messages``: the ``MessageRepository`` assembly; it forwards each verb to the module that owns it.
- ``messages_writes``: appends, detached results, replace, in-place row edits, reactions and the compression-failure cooldown.
- ``messages_reads``: the transcript, replay and resume reads, anchored windows, the prompt timeline and the store probes.
- ``messages_stored``: one read generation, the display-index pages, the handoff lookups and the poller's cursor state.
- ``messages_turns``: the carrier-aware user-turn rewind and the refused-turn display.
- ``messages_compact``: the compaction commit, the held-row staleness compare and the in-place prune rewrite.
- ``search``: the ``SessionSearch`` assembly; ``pg_trgm`` ``ILIKE`` narrowing, then the word, substring, ``tool`` role and CJK routes.
- ``usage``: the ``UsageRepository``; deltas apply at once in their own transaction, so every read barrier is met (writes in ``_usage_write``).
- ``usage_analytics``: the ``UsageAnalytics`` reads, one SQL statement each.
- ``_search_query``: the search query language (sanitizer, grammar, word and substring matching, snippets, narrowing patterns).

The ``_message_*`` modules are the shared plumbing of the message modules: ``_message_codec`` (row model and column codecs),
``_message_rows`` (the table reads and writes, which also keep ``message_uid``, ``display_order``, ``display_identity``,
``transcript_revision`` and the session counters the sqlite triggers keep), ``_message_display`` and ``_message_replay`` (display
and replay projections), ``_message_guards`` (lease and closed-session admission), ``_message_coverage`` (compaction policy),
``_message_batch`` (batch row resolution), ``_message_lineage`` (the session chains) and ``_message_snapshot`` (the pinned read).
"""
