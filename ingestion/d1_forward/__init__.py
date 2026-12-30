"""Forward-D1 receipt producers (GRID #1129; docs/research/d1-forward-producers-v0.md).

Each producer writes the insert-only forward-D1 stores as ``grid_d1_writer`` and receipts its own writes
(docs/research/d1-forward-visibility-receipts-v0.md). Nothing here installs a timer or starts a run: each producer's
timer and the burn-in are separate owner approvals.
"""
