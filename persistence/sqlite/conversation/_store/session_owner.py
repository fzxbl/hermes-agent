"""Owner-scoped session reads."""

from persistence.sqlite._holder import StoreHolder


def session_ids_owned_by(holder: StoreHolder, user_id: str, limit: int) -> list[str]:
    """Ids of every session whose ``user_id`` equals ``user_id``, newest ``started_at`` first; ``""`` owns nothing."""
    if not user_id or limit < 1:
        return []
    with holder._read_ctx() as conn:
        rows = conn.execute(
            "SELECT id FROM sessions WHERE user_id = ? ORDER BY started_at DESC, id DESC LIMIT ?",
            (user_id, int(limit)),
        ).fetchall()
    return [row[0] for row in rows]
