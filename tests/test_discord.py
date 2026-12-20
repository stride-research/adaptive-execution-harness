"""Tests for the Discord notifier: no-op without a webhook, payload shapes, never raising."""

import json
import urllib.error
import urllib.request
from pathlib import Path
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


def test_run_started_shows_only_job_and_node(sent: Sent) -> None:
    discord.run_started(job_id="40956_r0", node="fortran")
    (embed,) = sent.payloads[0]["embeds"]
    assert [f["name"] for f in embed["fields"]] == ["Job", "Node"]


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


class SentRaw:
    """Captures the raw requests, for multipart bodies."""

    def __init__(self) -> None:
        self.requests: list[urllib.request.Request] = []

    def __call__(self, request: urllib.request.Request, timeout: float) -> Any:
        self.requests.append(request)
        return type("Resp", (), {"close": lambda self: None})()


def test_send_file_posts_the_file_and_its_message(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("DISCORD_WEBHOOK_URL", "https://example.invalid/hook")
    raw = SentRaw()
    monkeypatch.setattr(urllib.request, "urlopen", raw)
    report = tmp_path / "report.html"
    report.write_text("<!doctype html><p>run 44594</p>")
    discord.send_file(report, "Report for job 44594")
    (request,) = raw.requests
    assert request.get_header("Content-type", "").startswith("multipart/form-data; boundary=")
    assert request.get_header("User-agent") == discord._USER_AGENT
    body = request.data
    assert isinstance(body, bytes)
    assert b'filename="report.html"' in body and b"<p>run 44594</p>" in body
    assert b'{"content": "Report for job 44594"}' in body


def test_send_file_without_a_webhook_sends_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv("DISCORD_WEBHOOK_URL", raising=False)
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **k: pytest.fail("posted"))
    discord.send_file(tmp_path / "report.html", "x")


def test_send_file_with_a_missing_file_reports_and_does_not_raise(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("DISCORD_WEBHOOK_URL", "https://example.invalid/hook")
    monkeypatch.setattr(urllib.request, "urlopen", lambda *a, **k: pytest.fail("posted"))
    discord.send_file(tmp_path / "missing.html", "x")
    assert "cannot read" in capsys.readouterr().out


def test_a_campaign_run_tags_its_messages_with_its_progress(
    sent: Sent, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("AEH_CAMPAIGN", "pilot-a1b2c3")
    monkeypatch.setenv("AEH_RUN_OF", "3/10")
    discord.notify("▶️ rosetta — starting")
    discord.run_finished(job_id="1", wall_s=1.0, funnel={}, out_dir="/x")
    assert sent.payloads[0]["content"] == "[pilot-a1b2c3 · run 3/10 · 20 %] ▶️ rosetta — starting"
    assert sent.payloads[1]["embeds"][0]["title"].startswith("[pilot-a1b2c3 · run 3/10 · 30 %] ")


def test_outside_a_campaign_there_is_no_tag(sent: Sent, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("AEH_CAMPAIGN", raising=False)
    monkeypatch.delenv("AEH_RUN_OF", raising=False)
    discord.notify("hello")
    assert sent.payloads[0]["content"] == "hello"


def test_the_verdict_embed_is_colored_by_the_verdict() -> None:
    passed = discord.verdict_embed("PASS", "all 16 checks passed")
    failed = discord.verdict_embed("FAIL", "no process killed for memory: the kernel killed 4")
    assert passed["title"].endswith("Validation PASS") and passed["color"] == 0x57F287
    assert failed["title"].endswith("Validation FAIL") and failed["color"] == 0xED4245
    assert failed["description"].startswith("no process killed for memory")
