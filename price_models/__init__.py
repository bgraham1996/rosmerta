"""Price models and market comparison (read-only analysis on stored data).

Design: ``project/design/price-models.md``. Every module loads from the DB in
one place and keeps the rest as pure functions on DataFrames.

- ``market_comparison``: benchmarks and peer averages, relative metrics, and
  valuation multiples (the shared data loader the others build on).
- ``price_stats``: goals-oriented per-stock price stats and watchlist breadth.
- ``fair_value``: fair-value band from peer and own-history multiples.
- ``price_ranges``: expected price ranges (bootstrap cone), stretch from trend.

Import the modules directly, e.g. ``from price_models import market_comparison
as mc``.
"""
