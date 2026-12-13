"""Discord notifications: plain stage pings plus three run-lifecycle embeds.

``notify`` is for frequent low-stakes lines (stage boundaries). ``run_started``, ``run_finished``
and ``run_failed`` post one embed each; ``send_file`` posts one file (the run's report);
``campaign`` posts a campaign-level embed, in its own colour and with a folder icon, so it never
looks like a run's message. All do
nothing when ``DISCORD_WEBHOOK_URL`` is unset and none of them raises, because a failed
notification must never kill a run.

Call them from the driver at its own checkpoints, never from inside a task body: thousands of
workers each posting would hit Discord's webhook rate limit (about 30 a minute) within seconds.
The message count then scales with the number of stages, not with wall time or task count.
"""

from __future__ import annotations

import argparse
import json
import os
import urllib.request
import uuid
from pathlib import Path
from typing import Any

# Discord's Cloudflare front end answers 403 "error code: 1010" to urllib's default
# "Python-urllib/x.y" User-Agent, whatever the URL or payload. Any ordinary UA is accepted.
_USER_AGENT = "Mozilla/5.0 (compatible; aeh-notifier/1.0)"

_COLOR_START = 0x5865F2
_COLOR_DONE = 0x57F287
_COLOR_FAILED = 0xED4245
_COLOR_CAMPAIGN = 0x9B59B6  # purple: campaign-level, never used by a run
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


def campaign(title: str, description: str, path: str | Path | None = None) -> None:
    """Post a campaign-level embed, with a file if given (the comparison page).

    Args:
        title: What happened, e.g. ``pilot-overhead finished``.
        description: A few short lines, e.g. how many runs counted and the overhead.
        path: A file to attach, e.g. ``campaigns/<name>/comparison.html``.
    """
    embed = {
        "title": f"\U0001f5c2\ufe0f Campaign {title}",
        "description": description[:4000],
        "color": _COLOR_CAMPAIGN,
    }
    if path is None:
        _post({"embeds": [embed]})
    else:
        send_file(path, embeds=[embed])


def load_env_file(path: str | Path) -> None:
    """Add ``KEY=VALUE`` lines of a ``.env`` file to the environment, without overriding.

    Blank lines and ``#`` comments are skipped; an ``export`` prefix and surrounding quotes are
    removed. A missing or unreadable file adds nothing.

    Args:
        path: The ``.env`` file, e.g. ``~/software/cnio_usecase/.env``; ``/dev/null`` in CI.
    """
    try:
        lines = Path(path).read_text().splitlines()
    except OSError:
        return
    for line in lines:
        line = line.strip().removeprefix("export ").strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip("'\""))


def send_file(path: str | Path, text: str = "", embeds: list[dict[str, Any]] | None = None) -> None:
    """Post one file with a short message, if a webhook is configured.

    Discord's attachment limit is 10 MB on a server without boosts; the run report is about 44 KB
    (its chart library loads from a CDN when opened). A file that cannot be read is reported and
    skipped.

    Args:
        path: The file to attach, e.g. ``<run_dir>/report.html``.
        text: Message shown with it, cut to Discord's limit.
        embeds: Embeds shown with it (``campaign`` uses one).
    """
    webhook = os.environ.get("DISCORD_WEBHOOK_URL")
    if not webhook:
        return
    try:
        content = Path(path).read_bytes()
    except OSError as exc:
        print(f"[discord] cannot read {path}, nothing sent: {exc}", flush=True)
        return
    payload: dict[str, Any] = {"content": text[:1900]}
    if embeds:
        payload["embeds"] = embeds
    boundary = uuid.uuid4().hex
    head = (
        f'--{boundary}\r\nContent-Disposition: form-data; name="payload_json"\r\n'
        f"Content-Type: application/json\r\n\r\n{json.dumps(payload)}\r\n"
        f'--{boundary}\r\nContent-Disposition: form-data; name="files[0]"; '
        f'filename="{Path(path).name}"\r\nContent-Type: application/octet-stream\r\n\r\n'
    )
    body = head.encode() + content + f"\r\n--{boundary}--\r\n".encode()
    content_type = f"multipart/form-data; boundary={boundary}"
    _send(urllib.request.Request(webhook, data=body, headers={"Content-Type": content_type}))


def _post(payload: dict[str, Any]) -> None:
    """Send one JSON payload to the webhook. A failure is printed, never raised.

    Args:
        payload: The Discord message body.
    """
    webhook = os.environ.get("DISCORD_WEBHOOK_URL")
    if not webhook:
        return
    data = json.dumps(payload).encode()
    _send(urllib.request.Request(webhook, data=data, headers={"Content-Type": "application/json"}))


def _send(request: urllib.request.Request) -> None:
    """Send a request to the webhook. A failure is printed, never raised."""
    request.add_header("User-Agent", _USER_AGENT)
    try:
        urllib.request.urlopen(request, timeout=10).close()  # noqa: S310
    except (OSError, ValueError) as exc:  # URLError, HTTPError and timeouts are OSError
        print(f"[discord] post failed, continuing: {exc}", flush=True)


def _main() -> None:
    """Command line.

    ``python -m aeh.observe.notify.discord [--env-file F] file <path> [text]`` or
    ``python -m aeh.observe.notify.discord [--env-file F] campaign <title> <description>``.
    """
    parser = argparse.ArgumentParser(prog="python -m aeh.observe.notify.discord")
    parser.add_argument("--env-file", type=Path, help=".env file holding DISCORD_WEBHOOK_URL")
    sub = parser.add_subparsers(dest="command", required=True)
    file = sub.add_parser("file", help="post one file to the webhook")
    file.add_argument("path", type=Path)
    file.add_argument("text", nargs="?", default="")
    camp = sub.add_parser("campaign", help="post a campaign-level embed")
    camp.add_argument("title")
    camp.add_argument("description")
    args = parser.parse_args()
    if args.env_file:
        load_env_file(args.env_file)
    if args.command == "file":
        send_file(args.path, args.text)
    else:
        campaign(args.title, args.description)


if __name__ == "__main__":
    _main()
