"""Tests for the thin validator: job 44594 passes; each deliberately broken copy gets its verdict.

Each break targets one check, so a regression in that check fails exactly one test.
"""

import json
import shutil
from pathlib import Path

import pytest

from aeh.observe.reports.individual.build import build_report
from aeh.observe.reports.individual.data import load_run
from aeh.observe.reports.individual.sections.validation import Check, Validation

RUN = Path(__file__).parent / "fixtures" / "runs" / "44594"

# memory.events as the kernel writes it (cgroup v2). Job 44594 predates its capture (2026-12-20),
# so the copy gets one with no kill; tests that need kills or a missing file change it.
MEMORY_EVENTS = "low 0\nhigh 0\nmax 0\noom 0\noom_kill {kills}\noom_group_kill 0\n"


@pytest.fixture
def run(tmp_path: Path) -> Path:
    shutil.copytree(RUN, tmp_path / "44594_r0")
    run_dir = tmp_path / "44594_r0"
    (run_dir / "slurm" / "cgroup_memory.events").write_text(MEMORY_EVENTS.format(kills=0))
    return run_dir


def found(run_dir: Path) -> dict[str, Check]:
    return {c.name: c for c in Validation(load_run(run_dir)).checks}


def edit_events(run_dir: Path, keep: object) -> None:
    """Rewrite every event file, keeping the rows for which ``keep(row)`` returns a row."""
    for path in (run_dir / "events").glob("*.jsonl"):
        rows = [keep(json.loads(line)) for line in path.read_text().splitlines()]
        path.write_text("".join(json.dumps(r) + "\n" for r in rows if r is not None))


def test_the_real_run_passes(run: Path) -> None:
    report = build_report(run)
    assert report.verdict == "PASS", report.verdict_detail
    assert report.verdict_detail == f"all {len(found(run))} checks passed"


def test_a_cut_off_event_file_fails(run: Path) -> None:
    worker = sorted((run / "events").glob("worker-*.jsonl"))[0]
    worker.write_text(worker.read_text() + '{"event_type": "payload_fin')  # killed mid-write
    c = found(run)["event files read completely"]
    assert c.result == "fail" and worker.name in c.detail


def test_a_broken_lifecycle_fails_instead_of_crashing_the_report(run: Path) -> None:
    def drop_created(row: dict) -> dict | None:  # a task whose payload starts before it exists
        return None if row["event_type"] == "created" and row["source"] == "handle" else row

    edit_events(run, drop_created)
    report = build_report(run)  # does not raise
    assert report.verdict == "FAIL"
    assert found(run)["tasks rebuild without breaking lifecycle rules"].result == "fail"


def test_a_missing_manifest_fails(run: Path) -> None:
    (run / "manifest.json").unlink()
    assert found(run)["manifest present with a configuration letter"].result == "fail"


def test_a_dirty_checkout_warns(run: Path) -> None:
    manifest = json.loads((run / "manifest.json").read_text())
    manifest["versions"]["checkouts"]["aeh"]["state"] = "dirty"
    (run / "manifest.json").write_text(json.dumps(manifest))
    c = found(run)["AEH and cnio_usecase checkouts clean"]
    assert (c.result, c.detail) == ("warn", "uncommitted changes in aeh")


def test_a_run_that_never_ended_fails(run: Path) -> None:
    edit_events(run, lambda r: None if r["event_type"] == "run_ended" else r)
    c = found(run)
    assert c["run_started and run_ended recorded once each"].result == "fail"
    assert c["the run completed"].result == "fail"


def test_events_on_two_clocks_fail(run: Path) -> None:
    worker = sorted((run / "events").glob("worker-*.jsonl"))[0]
    worker.write_text(worker.read_text().replace('"clock_id":"fortran:', '"clock_id":"julia:'))
    assert found(run)["AEH events on one monotonic clock"].result == "fail"


def test_a_payload_that_never_finished_fails(run: Path) -> None:
    gone: list[str] = []

    def drop_one_finish(row: dict) -> dict | None:
        if row["event_type"] == "payload_finish" and not gone:
            gone.append(row["attempt_id"])
            return None
        return row

    edit_events(run, drop_one_finish)
    c = found(run)["every payload start has a finish"]
    assert c.result == "fail" and gone[0].removeprefix("t-").rsplit("-a", 1)[0] in c.detail


def test_a_failed_task_warns(run: Path) -> None:
    def fail_one(row: dict) -> dict:
        if (
            row["event_type"] == "terminal"
            and row["source"] == "handle"
            and "prescore-all-0" in str(row["task_id"])
        ):
            row["attrs"].update(outcome="failed", failure_kind="stage_error", reason="bad PDB")
        return row

    edit_events(run, fail_one)
    c = found(run)["no task failed"]
    assert c.result == "warn" and "prescore-all-0" in c.detail


def test_no_cgroup_warns(run: Path) -> None:
    (run / "slurm" / "cgroup_cpu.stat").unlink()
    assert found(run)["whole-job CPU captured (cgroup)"].result == "warn"
    assert Validation(load_run(run)).verdict == "WARN"


def test_an_unreadable_allocation_fails(run: Path) -> None:
    (run / "slurm" / "job.txt").unlink()
    c = found(run)
    assert c["Slurm allocation readable"].result == "fail"
    assert c["whole-job CPU captured (cgroup)"].result == "warn"  # a warning and a failure:
    assert Validation(load_run(run)).verdict == "FAIL"  # the failure wins


def test_a_gpu_task_without_a_reading_warns(run: Path) -> None:
    def drop_one_reading(row: dict) -> dict:
        if row["event_type"] == "payload_finish" and "fold_oligomer-dock1-0" in row["attempt_id"]:
            row["attrs"]["gpu_busy_s"] = None
            row["attrs"]["gpu_error"] = "NVML did not start"
        return row

    edit_events(run, drop_one_reading)
    c = found(run)["every GPU task has a GPU reading"]
    assert c.result == "warn" and "fold_oligomer-dock1-0" in c.detail


def test_report_json_carries_the_verdict_at_its_top(run: Path) -> None:
    from aeh.observe.reports.individual.build import write_report

    _, data = write_report(run)
    top = json.loads(data.read_text())
    assert (top["schema_version"], top["verdict"]) == (2, "PASS")


def test_the_env_file_supplies_the_webhook(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    import os

    from aeh.observe.notify import discord

    env = tmp_path / ".env"
    env.write_text('# webhook\nexport DISCORD_WEBHOOK_URL="https://example.invalid/hook"\n')
    monkeypatch.setenv("DISCORD_WEBHOOK_URL", "set-so-pytest-restores-it")
    monkeypatch.delenv("DISCORD_WEBHOOK_URL")
    discord.load_env_file(env)
    assert os.environ["DISCORD_WEBHOOK_URL"] == "https://example.invalid/hook"


def test_the_report_is_posted_with_a_sentence_saying_what_it_is(run: Path) -> None:
    from aeh.observe.reports.individual.__main__ import about
    from aeh.observe.reports.individual.build import write_report

    _, data = write_report(run)
    assert about(data).startswith("Execution report of run 44594_r0 (S): what the job was")


def test_processes_killed_for_memory_fail_the_run(run: Path) -> None:
    (run / "slurm" / "cgroup_memory.events").write_text(MEMORY_EVENTS.format(kills=4))
    c = found(run)["no process killed for memory"]
    assert c.result == "fail" and "killed 4 process(es) at the 96 GiB memory limit" in c.detail
    assert build_report(run).verdict == "FAIL"


def test_uncaptured_memory_events_warn_instead_of_passing(run: Path) -> None:
    (run / "slurm" / "cgroup_memory.events").unlink()
    c = found(run)["no process killed for memory"]
    assert c.result == "warn" and "not captured" in c.detail
