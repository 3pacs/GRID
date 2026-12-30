"""Every numbered fragment in docs/agent_preamble/ reaches an agent's prompt with something to say.

``scripts/dispatch_agent.load_preamble`` joins the fragments and falls back to
docs/AGENT_PROMPT_TEMPLATE.md only when there are none at all, so an emptied
fragment silently drops its section from every prompt.
"""
from __future__ import annotations

import re
from pathlib import Path

import pytest

DOCS = Path(__file__).resolve().parents[1] / "docs"
FRAGMENTS = sorted((DOCS / "agent_preamble").glob("[0-9][0-9]_*.md"))
TEMPLATE = (DOCS / "AGENT_PROMPT_TEMPLATE.md").read_text(encoding="utf-8")


def _sections(text: str) -> dict[str, str]:
    """Heading line -> section text, for the template's numbered ``### N.`` sections."""
    parts = re.split(r"(?m)^(?=#{2,3} )", text)
    return {p.splitlines()[0]: p.strip() for p in parts if re.match(r"### \d+\. ", p)}


def test_there_is_one_fragment_per_template_section():
    assert [f.name[:2] for f in FRAGMENTS] == [f"{n:02d}" for n in range(1, len(_sections(TEMPLATE)) + 1)]


@pytest.mark.parametrize("fragment", FRAGMENTS, ids=lambda f: f.name)
def test_the_fragment_carries_its_template_section(fragment):
    text = fragment.read_text(encoding="utf-8").strip()
    assert text, f"{fragment.name} is empty: its section is missing from every dispatched prompt"
    heading, _, body = text.partition("\n")
    assert heading in _sections(TEMPLATE) and body.strip()


def test_the_deployment_fragment_matches_the_template():
    text = (DOCS / "agent_preamble" / "02_deployment.md").read_text(encoding="utf-8").strip()
    assert text == _sections(TEMPLATE)[text.splitlines()[0]]
