"""Tests for the Discord notifier: no-op without a webhook, payload shapes, never raising."""

import json
import urllib.error
import urllib.request
from typing import Any

import pytest

from aeh.observe.notify import discord


class Sent:
    """Captures what would have been POSTed."""

    def __init__(self) -> None:
        self.payloads: list[dict[str, Any]] = []

    def __call__(self, request: urllib.request.Request, timeout: float) -> Any:
        assert request.data is not None
        self.payloads.append(json.loads(request.data))
        return type("Resp", (), {"close": lambda self: None})()


@pytest.fixture
def sent(monkeypatch: pytest.MonkeyPatch) -> Sent:
    monkeypatch.setenv("DISCORD_WEBHOOK_URL", "https://example.invalid/hook")
    capture = Sent()
    monkeypatch.setattr(urllib.request, "urlopen", capture)
    return capture


def test_no_webhook_means_nothing_is_sent(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DISCORD_WEBHOOK_URL", raising=False)
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **k: pytest.fail("posted"))
    discord.notify("x")
    discord.run_failed(job_id="1", error="boom", out_dir="/r")


def test_notify_truncates(sent: Sent) -> None:
    discord.notify("a" * 5000)
    assert len(sent.payloads[0]["content"]) == 1900


def test_run_started_dumps_every_key_but_comment_keys(sent: Sent) -> None:
    discord.run_started(
        job_id="40956_r0", node="fortran", config={"_README": "skip me", "n_docks": 2, "x": None}
    )
    (embed,) = sent.payloads[0]["embeds"]
    names = [f["name"] for f in embed["fields"]]
    assert names == ["Job", "Node", "n_docks", "x"]
    assert embed["fields"][-1]["value"] == "N/A"


def test_run_started_splits_past_25_fields(sent: Sent) -> None:
    discord.run_started(job_id="1", node="n", config={f"k{i}": i for i in range(40)})
    embeds = sent.payloads[0]["embeds"]
    assert [len(e["fields"]) for e in embeds] == [25, 17]
    assert "title" in embeds[0]
    assert "title" not in embeds[1]


def test_run_finished_shows_funnel_and_wall_time(sent: Sent) -> None:
    discord.run_finished(job_id="1", wall_s=215, funnel={"docks": 2, "folds": 4}, out_dir="/r")
    embed = sent.payloads[0]["embeds"][0]
    assert embed["description"] == "2 docks → 4 folds"
    assert embed["fields"][0]["value"] == "`03:35`"


def test_run_failed_truncates_the_error(sent: Sent) -> None:
    discord.run_failed(job_id="1", error="e" * 5000, out_dir="/r")
    assert len(sent.payloads[0]["embeds"][0]["fields"][1]["value"]) == 1000 + 6


def test_a_failing_post_never_raises(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("DISCORD_WEBHOOK_URL", "https://example.invalid/hook")

    def fail(*args: Any, **kwargs: Any) -> None:
        raise urllib.error.URLError("down")

    monkeypatch.setattr(urllib.request, "urlopen", fail)
    discord.notify("x")
    assert "post failed" in capsys.readouterr().out
