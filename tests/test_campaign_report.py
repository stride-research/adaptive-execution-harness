"""Tests for the campaign comparison: which runs count, the pairing, and the overhead statistics.

A fake campaign: five on/off pairs whose differences are 2.1, 1.5, 2.8, 1.9, 2.2 s (the worked
example in sections/overhead.py), plus runs that must be excluded for each reason.
"""

import json
import shutil
from pathlib import Path

import pytest

from aeh.observe.reports.campaign.build import build_comparison, write_comparison
from aeh.observe.reports.campaign.data import load_campaign
from aeh.observe.reports.campaign.sections.overhead import pairs, reading, summary

DIFFS = [2.1, 1.5, 2.8, 1.9, 2.2]


def make_run(
    root: Path,
    job: int,
    wall: float | None,
    letter: str = "S",
    observe: bool = True,
    verdict: str | None = "PASS",
    kills: int | None = 0,
) -> Path:
    run = root / f"{job}_r0"
    run.mkdir()
    if wall is not None:
        (run / "wall_s.txt").write_text(f"{wall:.9f}\n")
    (run / "manifest.json").write_text(json.dumps({"config": letter}))
    (run / "config.used.json").write_text(json.dumps({"observe": observe, "n_docks": 1}))
    if observe and verdict:
        (run / "report.json").write_text(json.dumps({"verdict": verdict}))
    if kills is not None:
        (run / "slurm").mkdir()
        (run / "slurm" / "cgroup_memory.events").write_text(f"oom 0\noom_kill {kills}\n")
    return run


def row(run: Path, observe: bool, rep: int) -> dict:
    return {
        "job": run.name.split("_")[0],
        "configuration": "S",
        "params": "config/config.json",
        "observe": observe,
        "rep": rep,
        "results": str(run),
    }


@pytest.fixture
def campaign(tmp_path: Path) -> Path:
    rows, job = [], 100
    for rep, diff in enumerate(DIFFS, start=1):
        off = 264.0 + rep  # wanders run to run; only the difference matters
        rows.append(row(make_run(tmp_path, job, off + diff), True, rep))
        rows.append(row(make_run(tmp_path, job + 1, off, observe=False), False, rep))
        job += 2
    rows.append(row(make_run(tmp_path, 200, None), True, 6))  # never finished
    rows.append(row(make_run(tmp_path, 201, 260.0, letter="A"), True, 7))  # wrong launcher
    rows.append(row(make_run(tmp_path, 202, 260.0, observe=True), False, 8))  # wrong params
    rows.append(row(make_run(tmp_path, 203, 260.0, verdict="FAIL"), True, 9))  # broken records
    rows.append(row(make_run(tmp_path, 204, 260.0, observe=False, kills=3), False, 10))  # OOM
    spec = {"name": "pilot", "observe": [True, False], "configurations": {"S": "x"}}
    path = tmp_path / "campaign.json"
    path.write_text(json.dumps({"spec": spec, "runs": rows}))
    return path


def test_each_exclusion_has_its_reason(campaign: Path) -> None:
    excluded = {r.job: r.excluded for r in load_campaign(campaign).runs if r.excluded}
    assert excluded == {
        "200": "no wall_s.txt: the run did not finish",
        "201": "manifest says configuration A, campaign says S",
        "202": "ran with observe True, campaign says False",
        "203": "validation verdict FAIL",
        "204": "the kernel killed 3 process(es) at the memory limit: less work, maybe",
    }


def test_pairs_match_on_and_off_of_the_same_rep(campaign: Path) -> None:
    found = pairs(load_campaign(campaign))
    ((group, group_pairs),) = found.items()
    assert group == ("S", "config/config.json")
    assert [(on.rep, on.observe, off.observe) for on, off in group_pairs] == [
        (r, True, False) for r in range(1, 6)
    ]


def test_the_worked_example() -> None:
    s = summary(DIFFS, off_mean=264.0)
    assert s["mean_s"] == pytest.approx(2.10)
    assert s["std_s"] == pytest.approx(0.4743, abs=1e-4)
    assert (s["ci_low_s"], s["ci_high_s"]) == (
        pytest.approx(1.511, abs=1e-3),
        pytest.approx(2.689, abs=1e-3),
    )
    assert s["mean_pct"] == pytest.approx(100 * 2.1 / 264.0)


def test_one_pair_has_no_spread_or_interval() -> None:
    s = summary([2.0], off_mean=100.0)
    assert (s["std_s"], s["ci_low_s"], s["mean_pct"]) == (None, None, 2.0)


def test_a_campaign_without_off_runs_is_not_applicable(campaign: Path) -> None:
    data = json.loads(campaign.read_text())
    data["spec"]["observe"] = [True]
    campaign.write_text(json.dumps(data))
    overhead = build_comparison(campaign).sections[1]
    assert overhead.status == "not_applicable"


def test_it_writes_both_files_next_to_campaign_json(campaign: Path) -> None:
    html, data = write_comparison(campaign)
    assert html.parent == campaign.parent and "Campaign pilot" in html.read_text()
    top = json.loads(data.read_text())
    assert (top["schema_version"], [s["id"] for s in top["sections"]]) == (
        1,
        ["runs", "configurations", "overhead"],
    )


@pytest.mark.parametrize(
    ("diffs", "starts"),
    [
        ([2.0], "One pair"),
        ([2.1, 1.5, 2.8, 1.9, 2.2], "Observation costs between 0.57 % and 1.02 %"),
        ([3.0, -2.0, 1.0, -1.5, 0.5], "Not distinguishable from zero with 5 pairs"),
        ([-3.0, -2.5, -3.2, -2.8], "Runs with observation on were faster"),
    ],
)
def test_the_reading_of_the_interval(diffs: list[float], starts: str) -> None:
    assert reading(summary(diffs, off_mean=264.0)).startswith(starts)


def test_the_discord_headline(campaign: Path) -> None:
    from aeh.observe.reports.campaign.build import headline

    lines = headline(build_comparison(campaign)).splitlines()
    assert lines[0] == "10 of 15 runs counted"
    assert lines[1] == "excluded 200 (observe on): no wall_s.txt: the run did not finish"
    assert lines[5] == (
        "excluded 204 (observe off): the kernel killed 3 process(es) at the memory limit: "
        "less work, maybe"
    )
    assert lines[6].startswith("S, config.json: Observation costs between")


def test_runs_with_a_report_link_to_it(campaign: Path) -> None:
    from aeh.observe.reports.common.section import Link

    (campaign.parent / "100_r0" / "report.html").write_text("<html></html>")
    rows = build_comparison(campaign).sections[0].tables[0].rows
    jobs = {r[0].text if isinstance(r[0], Link) else r[0]: r[0] for r in rows}
    assert jobs["100"] == Link("100", "100_r0/report.html")  # relative to comparison.html
    assert jobs["101"] == "101"  # observation off: no report, no link


def test_logos_are_embedded_and_a_campaign_run_links_back(tmp_path: Path) -> None:
    from aeh.observe.reports.individual.build import campaign_link

    logo = tmp_path / "org.png"
    logo.write_bytes(b"\x89PNG fake")
    campaign = tmp_path / "pilot-abc123"
    run = campaign / "runs" / "45430_r0"
    run.mkdir(parents=True)
    assert campaign_link(run) is None  # no campaign.json yet: a run submitted by hand
    (campaign / "campaign.json").write_text("{}")
    link = campaign_link(run)
    assert link is not None and link.href == "../../comparison.html"

    from aeh.observe.reports.common.render import render_html

    page = render_html("T", "S", [], False, 1, "", [logo], link)
    assert 'src="data:image/png;base64,' in page and 'href="../../comparison.html"' in page


def test_observe_is_read_from_the_run_section(tmp_path: Path) -> None:
    from aeh.observe.reports.campaign.data import load_run

    run = make_run(tmp_path, 300, 260.0, observe=False)
    (run / "config.used.json").write_text(json.dumps({"science": {}, "run": {"observe": False}}))
    assert load_run(row(run, False, 1)).config_observe is False


def real_run(root: Path, job: int, letter: str, wall: float, csv: str) -> dict:
    """A copy of job 44594 (a real run with events) relabelled as one run of ``letter``."""
    run = root / f"{job}_r0"
    shutil.copytree(Path(__file__).parent / "fixtures" / "runs" / "44594", run)
    (run / "wall_s.txt").write_text(f"{wall:.9f}\n")
    (run / "manifest.json").write_text(json.dumps({"config": letter}))
    (run / "config.used.json").write_text(json.dumps({"run": {"observe": True}}))
    (run / "report.json").write_text(json.dumps({"verdict": "PASS"}))
    (run / "slurm" / "cgroup_memory.events").write_text("oom 0\noom_kill 0\n")
    (run / "qualifying_sequences.csv").write_text(csv)
    return {
        "job": str(job),
        "configuration": letter,
        "params": "config/config.debug.json",
        "observe": True,
        "rep": 1,
        "results": str(run),
    }


def s_against_a(tmp_path: Path, a_csv: str = "seq,ddg\nAAA,1.0\n") -> Path:
    rows = [
        real_run(tmp_path, 1, "S", 191.4, "seq,ddg\nAAA,1.0\n"),
        real_run(tmp_path, 2, "A", 140.9, a_csv),
    ]
    spec = {"name": "s-vs-a", "observe": [True], "configurations": {"S": "x", "A": "x"}}
    path = tmp_path / "campaign.json"
    path.write_text(json.dumps({"spec": spec, "runs": rows}))
    return path


def test_s_against_a_reports_the_difference_and_the_same_science(tmp_path: Path) -> None:
    section = build_comparison(s_against_a(tmp_path)).sections[1]
    tiles = {t.label: t for t in section.tiles}
    assert section.status == "shown"
    assert tiles["A - S"].value == round(100 * (140.9 - 191.4) / 191.4, 1)  # -26.4 %
    assert "no interval" in tiles["A - S"].detail  # one run each
    assert tiles["Same science"].value == "yes"
    assert [t.title for t in section.tables][0] == "Cost and use of the allocation"
    assert section.figures[0].kind == "timeline"


def test_s_against_a_flags_different_results(tmp_path: Path) -> None:
    section = build_comparison(s_against_a(tmp_path, a_csv="seq,ddg\nBBB,2.0\n")).sections[1]
    assert {t.label: t for t in section.tiles}["Same science"].value == "NO"


def test_welch_interval_needs_two_runs_of_each() -> None:
    from aeh.observe.reports.campaign.sections.configurations import _difference

    diff, half, df = _difference([185.0, 190.0], [135.0, 140.0])
    assert diff == -50.0 and half is not None and df is not None
    assert _difference([185.0], [135.0])[1] is None
