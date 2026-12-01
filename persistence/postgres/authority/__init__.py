"""Postgres repositories of the authority family.

Modules:
- ``admissions``: the ``AdmissionRepository`` assembly; it forwards each verb to the module that owns it.
- ``admissions_admit``: ``admit``, ``retired_replay`` and the typed extras the admission write runs before its insert.
- ``admissions_writes``: claim, return, settle, cancel, steer, unknown marking, rehoming, recovery and resolution.
- ``admissions_reads``: the row reads, the gateway's pending probes and the API payload compaction pair.
- ``admissions_results``: the stored-result codecs and the discarded-turn closer.
- ``admissions_media``: media holds, transcript mentions and the durable retirement candidates.
- ``admissions_rows``: the shared steps (typed refusals, epoch fence, per-session lock, row projection).
"""
