"""What a script rests on: followed across files, one hash a piece."""
from __future__ import annotations

from pathlib import Path

import pytest

from scripts.code_pins import closure

FILES = {
    "job.py": "from lib.a import work\nimport lib.c as c\nprint(work(), c.deep())\n",
    "lib/__init__.py": "",
    "lib/a.py": "import json\nfrom .b import helper as h\n\n@staticmethod\ndef work():\n    from lib.d import late\n    return h() + late\n\ndef unused():\n    return 1\n",
    "lib/b.py": "from lib.d import RATE\ntry:\n    LIMIT = 2\nexcept ValueError:\n    LIMIT = 3\n\ndef helper():\n    return RATE * LIMIT\n",
    "lib/c.py": "from lib.d import deep\n",
    "lib/d.py": "RATE: float = 0.5\nlate = [x for x in (1, 2)]\nx = 9\n\ndef deep():\n    return 3\n",
}


@pytest.fixture
def repo(tmp_path) -> Path:
    for name, text in FILES.items():
        (tmp_path / name).parent.mkdir(exist_ok=True)
        (tmp_path / name).write_text(text)
    return tmp_path


def test_it_follows_names_across_files(repo):
    assert {"lib/a.py::work", "lib/b.py::helper", "lib/b.py::LIMIT", "lib/d.py::RATE", "lib/d.py::deep", "lib/d.py::late"} <= set(closure(repo, "job.py"))
    assert "lib/a.py::unused" not in closure(repo, "job.py") and "lib/d.py::late" not in closure(repo, "job.py", ["lib/d.py"])


@pytest.mark.parametrize("path, old, new, changed", [
    ("lib/d.py", "0.5", "0.6", {"lib/d.py::RATE"}), ("lib/b.py", "LIMIT = 3", "LIMIT = 4", {"lib/b.py::LIMIT"}),
    ("lib/a.py", "@staticmethod", "@classmethod", {"lib/a.py::work"}), ("lib/a.py", "return 1", "return 2", set())])
def test_only_the_changed_piece_changes(repo, path, old, new, changed):
    before = closure(repo, "job.py")
    file = repo / path
    file.write_text(file.read_text().replace(old, new))
    after = closure(repo, "job.py")
    assert {k for k in before.keys() | after.keys() if before.get(k) != after.get(k)} == changed
