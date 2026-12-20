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
_COLOR_WARN = 0xFEE75C
_VERDICT = {  # verdict: (color, mark)
    "PASS": (_COLOR_DONE, "\u2705"),
    "WARN": (_COLOR_WARN, "\u26a0\ufe0f"),
    "FAIL": (_COLOR_FAILED, "\u274c"),
}
_COLOR_CAMPAIGN = 0x9B59B6  # purple: campaign-level, never used by a run


def progress_tag(finished: bool = False) -> str:
    """``[<campaign> · run i/N · p %] `` for a run submitted by a campaign, else empty.

    A campaign puts ``AEH_CAMPAIGN`` (its name) and ``AEH_RUN_OF`` (``i/N``, this run's position)
    in the run's environment. The percentage is the campaign's runs finished: ``(i - 1) / N``
    while this run is going, ``i / N`` once it has ended (``finished``). Exact when runs go one
    at a time; approximate when several run at once.

    Example: run 3 of 10 shows ``[pilot-a1b2c3 · run 3/10 · 20 %]`` at its stages and
    ``[pilot-a1b2c3 · run 3/10 · 30 %]`` when it finishes.

    Args:
        finished: True for a message sent when the run has ended.

    Returns:
        The tag and a space, or "" outside a campaign.
    """
    name, position = os.environ.get("AEH_CAMPAIGN"), os.environ.get("AEH_RUN_OF")
    if not name or not position:
        return ""
    try:
        i, n = (int(x) for x in position.split("/"))
    except ValueError:
        return f"[{name}] "
    done = i if finished else i - 1
    return f"[{name} \u00b7 run {i}/{n} \u00b7 {100 * done / n:.0f} %] "


def notify(text: str) -> None:
    """Post one plain-text message, if a webhook is configured.

    Args:
        text: Message body, cut to Discord's limit of about 2000 characters.
    """
    _post({"content": (progress_tag() + text)[:1900]})


def run_started(*, job_id: str, node: str) -> None:
    """Post the run-start embed: the job and the node, nothing else.

    The run's parameters are in its ``config.used.json`` and its report, not here.

    Args:
        job_id: Slurm job id, or any run identifier.
        node: Hostname the run executes on.
    """
    fields = [
        {"name": "Job", "value": f"`{job_id}`", "inline": True},
        {"name": "Node", "value": f"`{node}`", "inline": True},
    ]
    _post(
        {
            "embeds": [
                {
                    "title": progress_tag() + "\U0001f680 Run started",
                    "color": _COLOR_START,
                    "fields": fields,
                }
            ]
        }
    )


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
        "title": progress_tag(finished=True) + "✅ Run finished",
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
        "title": progress_tag(finished=True) + "❌ Run failed",
        "color": _COLOR_FAILED,
        "fields": [
            {"name": "Job", "value": f"`{job_id}`", "inline": True},
            {"name": "Error", "value": f"```{error[:1000]}```", "inline": False},
            {"name": "Logs", "value": f"`{out_dir}`", "inline": False},
        ],
    }
    _post({"embeds": [embed]})


def verdict_embed(verdict: str, detail: str) -> dict[str, Any]:
    """The embed posted with a run's report: its validation verdict, colored, and why.

    A run can finish and still FAIL (the kernel killed processes at the memory limit, a broken
    trace, missing tasks), so the report's post, not the run-end embed, says whether it is usable.

    Args:
        verdict: ``PASS``, ``WARN`` or ``FAIL``, from ``report.json``.
        detail: ``verdict_detail`` from ``report.json``: the failing (else warning) checks.

    Returns:
        The embed, for ``send_file(..., embeds=[...])``.
    """
    color, mark = _VERDICT.get(verdict, (_COLOR_WARN, "\u2753"))
    return {"title": f"{mark} Validation {verdict}", "description": detail[:4000], "color": color}


def campaign(title: str, description: str, path: str | Path | None = None, text: str = "") -> None:
    """Post a campaign-level embed, with a file if given (the comparison page).

    Args:
        title: What happened, e.g. ``pilot-overhead finished``.
        description: A few short lines, e.g. how many runs counted and the overhead.
        path: A file to attach, e.g. ``campaigns/<name>/comparison.html``.
        text: A sentence or two shown above the embed, e.g. what the attached file contains.
    """
    embed = {
        "title": f"\U0001f5c2\ufe0f Campaign {title}",
        "description": description[:4000],
        "color": _COLOR_CAMPAIGN,
    }
    if path is None:
        _post({"content": text[:1900], "embeds": [embed]})
    else:
        send_file(path, text, embeds=[embed], tagged=False)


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


def send_file(
    path: str | Path,
    text: str = "",
    embeds: list[dict[str, Any]] | None = None,
    tagged: bool = True,
) -> None:
    """Post one file with a short message, if a webhook is configured.

    Discord's attachment limit is 10 MB on a server without boosts; the run report is about 44 KB
    (its chart library loads from a CDN when opened). A file that cannot be read is reported and
    skipped.

    Args:
        path: The file to attach, e.g. ``<run_dir>/report.html``.
        text: Message shown with it, cut to Discord's limit.
        embeds: Embeds shown with it (``campaign`` uses one).
        tagged: Lead the text with the run's ``progress_tag`` (finished: the file is the run's
            report, posted at its end). ``campaign`` passes False: it is not one run's.
    """
    webhook = os.environ.get("DISCORD_WEBHOOK_URL")
    if not webhook:
        return
    try:
        content = Path(path).read_bytes()
    except OSError as exc:
        print(f"[discord] cannot read {path}, nothing sent: {exc}", flush=True)
        return
    message = (progress_tag(finished=True) + text) if tagged else text
    payload: dict[str, Any] = {"content": message[:1900]}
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
