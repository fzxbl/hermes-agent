"""Postgres repositories of the authority family.

Modules:
- ``admissions``: the ``AdmissionRepository`` assembly; it forwards each verb to the module that owns it.
- ``admissions_admit``: ``admit``, ``retired_replay`` and the typed extras the admission write runs before its insert.
- ``admissions_writes``: claim, return, settle, cancel, steer, unknown marking, rehoming, recovery and resolution.
- ``admissions_reads``: the row reads, the gateway's pending probes and the API payload compaction pair.
- ``admissions_results``: the stored-result codecs and the discarded-turn closer.
- ``admissions_media``: media holds, transcript mentions and the durable retirement candidates.
- ``admissions_rows``: the shared steps (typed refusals, epoch fence, per-session lock, row projection).
- ``runtime``: the ``SessionRuntimeRepository`` assembly; it forwards each verb to the module that owns it.
- ``runtime_meta``: the epoch (``runtime_epoch``), viewer closes, retirement reads, the ledger-gated ends and the delete footprint.
- ``runtime_picks``: the deferred slot, the chat picks, the policy refresh and ``policy_picks``; the revision and generation fences.
- ``runtime_mutation``: ``prepare_mutation`` and the receipted ``mutate`` with its history-control write.
- ``runtime_commands``: the command handlers ``mutate`` runs (metadata, delete, rewind, the policy picks; reset, branch, compress and import refuse ``CapabilityUnsupported`` past their fences).
- ``runtime_guards``: the idle and advanceable guards, the delete target walk and the local snapshot.
- ``runtime_local``: the local policy receipt, its lineage validation, the physical target and the history-owner test.
- ``bindings``: the ``SessionBindingRepository`` assembly; it forwards each verb to the module that owns it.
- ``bindings_reserve``: the receipted local ``reserve`` (receipt claim, row, route, legacy arm) and ``end_idle``.
- ``bindings_api``: ``bind_api``, ``api_binding`` and ``declared_session``.
- ``bindings_resets``: compression adoption, the ``/new`` reset and the hand-off of moved receipts.
- ``bindings_history``: ``authorize_history`` and ``history_binding``.
- ``bindings_reads``: the receipt, mark, lineage, adoption-scan, hand-off-head and boot reads.
- ``bindings_lineage``: the receipt codec, the routed entry, ``advance_local_target`` and the adoptable compression steps.
- ``coordination``: the ``CoordinationRepository`` assembly; it forwards each verb to the module that owns it.
- ``coordination_leases``: the compression lock, the turn lease and the hygiene streak.
- ``coordination_handoffs``: the handoff transitions and the settled check.
- ``coordination_delegations``: the delegation ledger, its delivery claims, sweeps and replay.
- ``coordination_subagents``: the resumable subagent records and the boot recovery's subagent half.
- ``coordination_obligations``: the delivery-obligation ledger and its sweeps.
"""
