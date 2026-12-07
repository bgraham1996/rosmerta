"""Shared symbol helpers for dashboard views."""
from __future__ import annotations


def resolve_symbol(conn, raw):
    """Resolve a user-typed ticker to the stored ``stocks.symbol``, or ``None``.

    Matches case-insensitively but prefers an exact match, so equities typed in
    any case ('pfe' → 'PFE') and the mixed-case continuous-futures symbol
    ('es.c1' → 'ES.c1') both resolve, while a genuine exact hit always wins over
    a case-folded one. Returns the canonical stored symbol.
    """
    with conn.cursor() as cur:
        cur.execute(
            "SELECT symbol FROM stocks WHERE UPPER(symbol) = UPPER(%s) "
            "ORDER BY (symbol = %s) DESC LIMIT 1",
            (raw, raw),
        )
        row = cur.fetchone()
    return row[0] if row else None
