"""Setup-hunting agents (phase 0): candidate format and a paced CLI runner.

The setup-hunting agents (owner plan, 2026-12-22) run Haiku, Gemini and Luna
on the owner's subscriptions through their command-line tools, and Hermes on
the local GPUs. This package holds the shared pieces:

* :mod:`.candidate` -- ``setup-candidate/1``, the one JSON shape every agent
  writes a setup in, validated fail-closed (inputs may not post-date the
  decision instant; a research candidate must name its lever).
* :mod:`.runner` -- runs one prompt through a subscription CLI with pacing
  per agent, backoff after a usage-limit answer, a kill switch and an
  append-only run ledger.
* :mod:`.night` -- the night research run: public filings, headlines and
  crypto funding in, a short list of forced trades out. Paper only.

Nothing here schedules itself, places an order, or touches a service.
See ``docs/reference/SETUP_AGENTS.md``.
"""
