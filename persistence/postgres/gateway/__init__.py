"""Postgres repositories of the gateway family.

Modules:
- ``routing``: the ``RoutingRepository`` assembly; it forwards each verb to the module that owns it.
- ``routing_index``: the routing index (``gateway_routing``), route retirement and the route fences.
- ``routing_peers``: the peer stamp on ``sessions`` rows, peer recovery and the origin lookup.
- ``routing_orphans``: orphan reports and adoption, and the never-active listing.
- ``routing_topics``: Telegram DM topic mode and bindings.
"""
