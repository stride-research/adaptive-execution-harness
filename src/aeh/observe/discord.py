"""Discord notifications: plain stage pings plus three run-lifecycle embeds.

``notify`` is for frequent low-stakes lines (stage boundaries). ``run_started``, ``run_finished``
and ``run_failed`` post one embed each. All four do nothing when ``DISCORD_WEBHOOK_URL`` is unset
and none of them raises, because a failed notification must never kill a run.

Call them from the driver at its own checkpoints, never from inside a task body: thousands of
workers each posting would hit Discord's webhook rate limit (about 30 a minute) within seconds.
The message count then scales with the number of stages, not with wall time or task count.
"""

from __future__ import annotations

import json
import os
import urllib.request
from pathlib import Path
from typing import Any

# Discord's Cloudflare front end answers 403 "error code: 1010" to urllib's default
# "Python-urllib/x.y" User-Agent, whatever the URL or payload. Any ordinary UA is accepted.
_USER_AGENT = "Mozilla/5.0 (compatible; aeh-notifier/1.0)"

_COLOR_START = 0x5865F2
_COLOR_DONE = 0x57F287
_COLOR_FAILED = 0xED4245
_MAX_FIELDS_PER_EMBED = 25  # Discord's hard limit: more is a 400, not a truncation.


def notify(text: str) -> None:
    """Post one plain-text message, if a webhook is configured.

    Args:
        text: Message body, cut to Discord's limit of about 2000 characters.
    """
    _post({"content": text[:1900]})


def run_started(*, job_id: str, node: str, config: dict[str, Any]) -> None:
    """Post the run-start embed(s): run identity plus every config field.

    Every key in ``config`` gets a field, not a hand-picked subset, so the embed cannot drift out
    of sync with the config schema. The exception is a ``_``-prefixed key such as ``_README``,
    which is a comment, not a parameter. More than 25 fields are split across stacked embeds.

    Args:
        job_id: Slurm job id, or any run identifier.
        node: Hostname the run executes on.
        config: The run's config.
    """
    fields = [
        {"name": "Job", "value": f"`{job_id}`", "inline": True},
        {"name": "Node", "value": f"`{node}`", "inline": True},
    ]
    for key, value in config.items():
        if not key.startswith("_"):
            fields.append({"name": key, "value": _field_value(value), "inline": True})
    embeds: list[dict[str, Any]] = []
    for i in range(0, len(fields), _MAX_FIELDS_PER_EMBED):
        embed: dict[str, Any] = {
            "color": _COLOR_START,
            "fields": fields[i : i + _MAX_FIELDS_PER_EMBED],
        }
        if i == 0:
            embed["title"] = "\U0001f680 Run started"
        embeds.append(embed)
    _post({"embeds": embeds})


def run_finished(
    *, job_id: str, wall_s: float, funnel: dict[str, int], out_dir: str | Path
) -> None:
    """Post the run-end embed: a funnel summary and a pointer to the results.

    The embed never carries result files, so a run of days posts the same shape as one of minutes.

    Args:
        job_id: Same identifier ``run_started`` was given.
        wall_s: Total wall-clock seconds.
        funnel: Ordered ``{label: count}`` pairs, shown as "N label → N label".
        out_dir: Where the full results live.
    """
    mins, secs = divmod(int(wall_s), 60)
    embed = {
        "title": "✅ Run finished",
        "description": " → ".join(f"{v} {k}" for k, v in funnel.items()),
        "color": _COLOR_DONE,
        "fields": [
            {"name": "Wall time", "value": f"`{mins:02d}:{secs:02d}`", "inline": True},
            {"name": "Job", "value": f"`{job_id}`", "inline": True},
            {"name": "Results", "value": f"`{out_dir}`", "inline": False},
        ],
    }
    _post({"embeds": [embed]})


def run_failed(*, job_id: str, error: str, out_dir: str | Path) -> None:
    """Post the run-failure embed: what broke and where the logs are.

    Call it from an ``except`` around the pipeline, right before re-raising. It notifies, it does
    not replace the crash: Slurm still sees the nonzero exit and the traceback still reaches
    stderr.

    Args:
        job_id: Same identifier ``run_started`` was given.
        error: Short description, e.g. ``f"{type(exc).__name__}: {exc}"``.
        out_dir: Where the partial results and logs live.
    """
    embed = {
        "title": "❌ Run failed",
        "color": _COLOR_FAILED,
        "fields": [
            {"name": "Job", "value": f"`{job_id}`", "inline": True},
            {"name": "Error", "value": f"```{error[:1000]}```", "inline": False},
            {"name": "Logs", "value": f"`{out_dir}`", "inline": False},
        ],
    }
    _post({"embeds": [embed]})


def _field_value(value: Any) -> str:
    """Render one config value as an embed field, never raising.

    Args:
        value: Any config value.

    Returns:
        The value in backticks, cut to Discord's 1024 limit, or ``N/A`` when it is None, empty or
        cannot be turned into text.
    """
    if value is None:
        return "N/A"
    try:
        text = str(value)
    except (TypeError, ValueError):
        return "N/A"
    return f"`{text}`"[:1024] if text else "N/A"


def _post(payload: dict[str, Any]) -> None:
    """Send one JSON payload to the webhook. A failure is printed, never raised.

    Args:
        payload: The Discord message body.
    """
    webhook = os.environ.get("DISCORD_WEBHOOK_URL")
    if not webhook:
        return
    request = urllib.request.Request(
        webhook,
        data=json.dumps(payload).encode(),
        headers={"Content-Type": "application/json", "User-Agent": _USER_AGENT},
    )
    try:
        urllib.request.urlopen(request, timeout=10).close()  # noqa: S310
    except (OSError, ValueError) as exc:  # URLError, HTTPError and timeouts are OSError
        print(f"[discord] post failed, continuing: {exc}", flush=True)
