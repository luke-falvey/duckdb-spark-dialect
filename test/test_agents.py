"""The reviewer agents exist twice: .github/agents/ (Copilot) and .claude/agents/ (Claude Code, written by
scripts/sync_agents.py). Their bodies must not drift and every knowledge-file link must resolve in both copies."""
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import sync_agents  # noqa: E402

MIRRORS = [(sync_agents.SRC / f"{stem}.agent.md", sync_agents.DST / f"{name}.md") for stem, name in sync_agents.AGENTS.items()]


def test_mirrors_are_up_to_date():
    assert sync_agents.main(["--check"]) == 0


@pytest.mark.parametrize("src,dst", MIRRORS, ids=[d.name for _, d in MIRRORS])
def test_bodies_match_up_to_link_paths(src, dst):
    _, body = sync_agents.split(src.read_text())
    front, mirrored = sync_agents.split(dst.read_text())
    assert mirrored.replace("](../../.github/agents/", "](./") == body
    assert front[0] == f"name: {sync_agents.AGENTS[src.name[:-len('.agent.md')]]}"
    assert not {"Write", "Edit"} & set(re.findall(r"\w+", sync_agents.field(front, "tools")))


@pytest.mark.parametrize("path", [p for pair in MIRRORS for p in pair], ids=lambda p: str(p.relative_to(ROOT)))
def test_relative_links_resolve(path):
    for target in re.findall(r"\]\((\.[^)#\s]+)", path.read_text()):
        assert (path.parent / target).resolve().exists(), f"{path.relative_to(ROOT)}: {target}"
