"""Tests for the run report, on job 44594's real run directory (and 44548's, which has no manifest).

The section list is the report's contract: every configuration gets the same sections in the same
order, and a later cross-run comparison reads them from report.json.
"""

import json
import shutil
from pathlib import Path

import pytest

from aeh.observe.reports.common.render import PLOTLY_CDN
from aeh.observe.reports.common.section import Explained, Section, Table, TableCell
from aeh.observe.reports.individual.build import SCHEMA_VERSION, build_report, write_report

RUNS = Path(__file__).parent / "fixtures" / "runs"
ORDER = [
    "summary",
    "environment",
    "cost",
    "cost_by_stage",
    "timeline",
    "concurrency",
    "gpu",
    "stages",
    "attempts",
    "validation",
    "data_quality",
]


@pytest.fixture
def run(tmp_path: Path) -> Path:
    shutil.copytree(RUNS / "44594", tmp_path / "44594_r0")
    return tmp_path / "44594_r0"


def val(cell: TableCell) -> object:
    """A table cell's value, explained or not."""
    return cell.value if isinstance(cell, Explained) else cell


def table(s: Section, title: str) -> Table:
    """A section's table, by its title."""
    (found,) = [t for t in s.tables if t.title == title]
    return found


def section(sections: list[Section], sid: str) -> Section:
    (found,) = [s for s in sections if s.id == sid]
    return found


def test_every_report_has_the_same_sections_in_the_same_order(run: Path) -> None:
    report = build_report(run)
    assert [s.id for s in report.sections] == ORDER
    assert (report.schema_version, report.run_id, report.config) == (
        SCHEMA_VERSION,
        "44594_r0",
        "S",
    )


def test_overhead_is_not_a_per_run_section(run: Path) -> None:
    # Overhead needs paired on/off runs, so it lives in the campaign comparison, not here.
    sections = build_report(run).sections
    assert all(s.id != "overhead" for s in sections)
    assert section(sections, "validation").status == "shown"


def test_the_summary_headline_numbers(run: Path) -> None:
    tiles = {t.label: t.value for t in section(build_report(run).sections, "summary").tiles}
    assert tiles["Configuration"] == "S"
    assert tiles["CPU utilization"] == 0.07  # 1103.9 of 15744 CPU-s
    assert tiles["GPU utilization"] == 0.235  # 57.8 of 246 GPU-s
    assert tiles["Tasks"] == 24


def test_cost_by_stage_puts_all_gpu_time_on_fold(run: Path) -> None:
    table = section(build_report(run).sections, "cost_by_stage").tables[0]
    rows = {r[0]: r for r in table.rows}
    assert list(rows) == [
        "dock",
        "geometry",
        "select",
        "design",
        "score_designs",
        "rosetta",
        "fold",
        "export",
    ]  # pipeline order, by first payload start
    assert val(rows["fold"][5]) == 100.0  # share of GPU busy
    assert val(rows["dock"][4]) is None  # no GPU task: blank, not 0


def test_the_timeline_has_one_row_per_attempt_with_its_phases(run: Path) -> None:
    fig = section(build_report(run).sections, "timeline").figures[0]
    rows = fig.data["rows"]
    assert len(rows) == 24
    fold = next(r for r in rows if r["label"] == "fold_oligomer-dock1-0")
    assert [p["name"] for p in fold["phases"]] == ["waiting", "running", "returning"]
    assert all(p["end"] >= p["start"] for r in rows for p in r["phases"])


def test_concurrency_peaks_at_the_eight_prescore_tasks(run: Path) -> None:
    tiles = {t.label: t.value for t in section(build_report(run).sections, "concurrency").tiles}
    assert tiles["Peak"] == 8


def test_gpu_per_task_lists_the_four_folds(run: Path) -> None:
    table = section(build_report(run).sections, "gpu").tables[0]
    assert len(table.rows) == 4
    assert (
        round(sum(float(str(val(r[2]))) for r in table.rows if val(r[2]) is not None), 3) == 57.816
    )


def test_s_has_every_phase_column_with_coordinator_phases_not_applicable(run: Path) -> None:
    attempts = section(build_report(run).sections, "attempts")
    names = [c.name for c in table(attempts, "Every attempt").columns]
    assert names[3] == "Worker"  # cold or warm (n); n/a in this run, which predates the record
    assert names[4:13] == [  # in the order the events happen, then the two totals
        "Ready wait",
        "Dispatch delay",
        "Pre-start delay",
        "Launch delay",
        "Payload",
        "Result return",
        "Finish to terminal",
        "Submitted to terminal",
        "Submitted to result",
    ]
    assert names[13:] == ["Memory peak", "Memory added"]
    ready = names.index("Ready wait")
    assert all(val(row[ready]) is None for row in table(attempts, "Every attempt").rows)
    # Reasons in Data quality: the Coordinator's phases, and memory this run predates.
    assert {g.status for g in attempts.gaps} == {"not_applicable", "not_collected"}


def test_a_run_without_manifest_still_reports_and_says_what_is_missing(tmp_path: Path) -> None:
    shutil.copytree(RUNS / "44548", tmp_path / "44548_r0")
    report = build_report(tmp_path / "44548_r0")
    assert report.config is None
    assert [s.id for s in report.sections] == ORDER
    quality = section(report.sections, "data_quality")
    problems = [r for t in quality.tables for r in t.rows]
    assert ["manifest.json", "missing: configuration and code versions unknown"] in problems
    assert any("cgroup" in str(r[-1]) for r in problems)  # 44548 predates the cgroup capture


def test_write_report_writes_the_page_and_its_data(run: Path) -> None:
    html_path, json_path = write_report(run)
    page = html_path.read_text()
    assert page.startswith("<!doctype html>") and "plotly.js-dist-min@2.35.2" in page
    for sid in ORDER:
        assert f'id="{sid}"' in page
    data = json.loads(json_path.read_text())
    assert data["schema_version"] == SCHEMA_VERSION
    assert [s["id"] for s in data["sections"]] == ORDER


def test_offline_embeds_the_chart_library(run: Path) -> None:
    html_path, _ = write_report(run, offline=True)
    page = html_path.read_text()
    assert f'<script src="{PLOTLY_CDN}">' not in page and len(page) > 1_000_000


def test_timeline_rows_follow_pipeline_order_whatever_the_task_order(run: Path) -> None:
    import dataclasses

    from aeh.observe.reports.individual.data import load_run
    from aeh.observe.reports.individual.sections import timeline

    loaded = load_run(run)
    shuffled = dataclasses.replace(loaded, tasks=list(reversed(loaded.tasks)))
    rows = timeline.build(shuffled).figures[0].data["rows"]
    rank = {s: i for i, s in enumerate(loaded.stages)}
    keys = [(rank[r["stage"]], r["phases"][0]["start"]) for r in rows]
    assert keys == sorted(keys)


def test_environment_shows_the_manifest_and_every_pipeline_parameter(run: Path) -> None:
    env = section(build_report(run).sections, "environment")
    tables = {t.title: {r[0]: r[1] for r in t.rows} for t in env.tables}
    manifest = tables["Run manifest"]
    assert manifest["Configuration SHA-256"] == (
        "201629eeae716120ceba737ba5c33f326c19fee2440f8931d16490bb00dbd194"
    )
    assert manifest["Requested: partition"] == "stride-priority"
    # This run's config.used.json predates the sections: every row is "(not split)".
    rows = next(t for t in env.tables if t.title.startswith("Pipeline configuration")).rows
    assert {r[0] for r in rows} == {"(not split)"}
    params = {r[1]: r[2] for r in rows}
    assert params["fold_seed"] == "20260831" and params["mpnn_force_cpu"] == "true"
    assert "_README" not in params  # comment keys are left out


def test_a_run_without_config_used_says_so(tmp_path: Path) -> None:
    shutil.copytree(RUNS / "44548", tmp_path / "44548_r0")
    quality = section(build_report(tmp_path / "44548_r0").sections, "data_quality")
    problems = [r for t in quality.tables for r in t.rows]
    assert ["config.used.json", "missing: pipeline parameters unknown"] in problems


def shape(sections: list[Section]) -> list[tuple[object, ...]]:
    """What must not change between runs: sections, tables, columns, figures, tiles."""
    return [
        (
            s.id,
            [(t.title, [c.name for c in t.columns]) for t in s.tables],
            [(f.kind, f.title) for f in s.figures],
            [t.label for t in s.tiles],
        )
        for s in sections
    ]


def test_every_run_has_the_same_shape_whatever_is_missing(run: Path, tmp_path: Path) -> None:
    shutil.copytree(RUNS / "44548", tmp_path / "44548_r0")  # no manifest, no config, no cgroup
    assert shape(build_report(run).sections) == shape(build_report(tmp_path / "44548_r0").sections)


def test_a_run_without_gpu_tasks_keeps_the_gpu_sections_shape(run: Path) -> None:
    before = shape(build_report(run).sections)
    for path in (run / "events").glob("*.jsonl"):
        path.write_text(path.read_text().replace('"resource":"gpu"', '"resource":"cpu"'))
    sections = build_report(run).sections
    gpu = section(sections, "gpu")
    assert gpu.status == "not_applicable" and gpu.tables[0].rows == []
    assert gpu.figures[0].data == {"unavailable": 'no task in this run was declared resource="gpu"'}
    assert shape(sections) == before


def test_the_cost_tree_shares(run: Path) -> None:
    rows = {
        str(r[0]).strip("\u2003\u2514 "): [val(c) for c in r]
        for r in section(build_report(run).sections, "cost").tables[0].rows
    }
    assert rows["CPU allocated"][2] == 100.0
    assert round(float(rows["used by the job"][2]), 1) == 7.0  # the CPU utilization
    assert round(float(rows["inside tasks"][3]), 1) == round(100 * 997.754 / 1103.889, 1)
    assert rows["CPU allocated"][3] == ""  # a root has no parent: blank, not n/a


# Sections whose numbers are raw values read from a file, not derived.
RAW_ONLY = {"environment", "data_quality"}


def test_every_derived_number_explains_how_it_was_computed(run: Path) -> None:
    unexplained = []
    for s in build_report(run).sections:
        if s.id in RAW_ONLY:
            continue
        unexplained += [f"{s.id}: tile {t.label}" for t in s.tiles if t.how is None]
        for table in s.tables:
            for row in table.rows:
                for col, cell in zip(table.columns, row, strict=False):
                    if isinstance(cell, Explained):
                        assert cell.how.formula or cell.how.definition, (s.id, col.name)
                        assert cell.how.numbers, (s.id, col.name)  # the run's own values
                    elif isinstance(cell, int | float) and not isinstance(cell, bool):
                        unexplained.append(f"{s.id}: {table.title} / {col.name} = {cell}")
    assert unexplained == []


def test_cpu_utilization_says_what_was_divided_by_what(run: Path) -> None:
    tiles = {t.label: t for t in section(build_report(run).sections, "summary").tiles}
    how = tiles["CPU utilization"].how
    assert how is not None
    assert how.formula == "CPU used by the job / CPU allocated"
    assert how.numbers == "1,103.9 s / 15,744.0 s = 7.0 %"
    assert [i.source for i in how.inputs] == [
        "slurm/cgroup_cpu.stat (usage_usec at the job's end)",
        "CPUs x allocation window",
    ]


def test_attempt_columns_carry_the_measures_own_definitions(run: Path) -> None:
    attempts = section(build_report(run).sections, "attempts")
    defs = {c.name: c.definition for c in table(attempts, "Every attempt").columns}
    assert defs["Payload"] == "payload_finish minus payload_start, both written by the worker."
    assert defs["Submitted to terminal"].startswith("the Handle's terminal minus submitted")


def test_phase_statistics_by_sub_stage(run: Path) -> None:
    by_sub = table(
        section(build_report(run).sections, "attempts"), "Summary per phase, by sub-stage"
    )
    rows = {(r[0], r[1]): r for r in by_sub.rows}
    assert ("fold_oligomer", "Payload") in rows and ("prescore", "Payload") in rows
    assert ("fold_oligomer", "Ready wait") not in rows  # S records no admission: no empty rows
    assert val(rows[("prescore", "Payload")][2]) == 8  # eight prescore attempts measured


def test_a_worker_is_cold_for_its_first_payload_and_warm_after() -> None:
    from aeh.observe.reports.individual.sections.attempts import _worker_cell

    assert [_worker_cell(i) for i in (1, 2, 5, None)] == ["cold", "warm (2)", "warm (5)", None]


def test_a_sectioned_config_shows_its_sections(run: Path) -> None:
    (run / "config.used.json").write_text(
        json.dumps(
            {
                "science": {"n_docks": 2, "fold_seed": 7},
                "run": {"observe": True, "batch_workers": 8},
                "deployment": {"out_dir": "/x"},
            }
        )
    )
    env = section(build_report(run).sections, "environment")
    rows = table(env, "Pipeline configuration (config.used.json)").rows
    assert [(r[0], r[1]) for r in rows] == [
        ("science", "n_docks"),
        ("science", "fold_seed"),
        ("run", "observe"),
        ("run", "batch_workers"),
        ("deployment", "out_dir"),
    ]


def add_memory(run_dir: Path) -> None:
    """Add what a run since 2026-12-20 writes to one that predates memory sampling.

    Memory fields on every payload_finish, and three memory_sample events from the parent at 10,
    20 and 30 s.
    """
    for path in (run_dir / "events").glob("worker-*.jsonl"):
        rows = [json.loads(line) for line in path.read_text().splitlines()]
        for r in rows:
            if r["event_type"] == "payload_finish":
                fold = "fold_oligomer" in r["attempt_id"]
                r["attrs"] |= {
                    "mem_start_mb": 1400.0,
                    "mem_peak_mb": 15100.0 if fold else 1900.0,
                    "child_names": ["colabfold_batch", "python"] if fold else [],
                    "child_peaks_mb": [13688.0, 610.3] if fold else [],
                }
        path.write_text("".join(json.dumps(r) + "\n" for r in rows))
    (parent,) = [p for p in (run_dir / "events").glob("*.jsonl") if "worker" not in p.name]
    rows = [json.loads(line) for line in parent.read_text().splitlines()]
    started = next(r for r in rows if r["event_type"] == "run_started")
    counter = max(r["counter"] for r in rows)
    for i, current in enumerate((5000.0, 40000.0, 12000.0), start=1):
        rows.append(
            started
            | {
                "event_id": f"mem{i}",
                "event_type": "memory_sample",
                "counter": counter + i,
                "t_mono": started["t_mono"] + i * 10 * 10**9,
                "attrs": {
                    "current_mb": current,
                    "anon_mb": current - 600,
                    "shmem_mb": 300.0,
                    "file_mb": 300.0,
                },
            }
        )
    parent.write_text("".join(json.dumps(r) + "\n" for r in rows))


def test_every_attempt_shows_its_memory_and_the_children_behind_it(run: Path) -> None:
    add_memory(run)
    attempts = section(build_report(run).sections, "attempts")
    every = table(attempts, "Every attempt")
    names = [c.name for c in every.columns]
    fold = next(r for r in every.rows if "fold_oligomer" in str(r[0]))
    peak, added = fold[names.index("Memory peak")], fold[names.index("Memory added")]
    assert (val(peak), val(added)) == (15100.0, 13700.0)
    assert isinstance(peak, Explained) and "colabfold_batch 13,688 MB" in peak.how.numbers


def test_memory_by_stage_names_the_largest_attempt_and_child(run: Path) -> None:
    add_memory(run)
    rows = {
        r[0]: r
        for r in table(section(build_report(run).sections, "cost_by_stage"), "Memory by stage").rows
    }
    largest, median_added, child = rows["fold"][1:]
    assert (val(largest), val(median_added), val(child)) == (15100.0, 13700.0, 13688.0)
    assert (
        isinstance(child, Explained)
        and "colabfold_batch in attempt fold_oligomer" in child.how.numbers
    )


def test_the_job_memory_figure_stacks_the_samples_under_the_limit(run: Path) -> None:
    add_memory(run)
    (run / "slurm" / "cgroup_memory.events").write_text("oom 0\noom_kill 0\n")
    cost = section(build_report(run).sections, "cost")
    (fig,) = [f for f in cost.figures if f.kind == "memory"]
    assert fig.data["t"] == [10.0, 20.0, 30.0] and fig.data["anon"] == [4400.0, 39400.0, 11400.0]
    assert fig.data["limit"] == 98304.0 and {s["name"] for s in fig.data["stages"]} >= {"fold"}
    killed = next(r for r in table(cost, "Memory").rows if r[0] == "Processes killed for memory")
    assert val(killed[1]) == 0


def test_a_run_without_memory_samples_says_why_the_figure_is_missing(run: Path) -> None:
    cost = section(build_report(run).sections, "cost")
    (fig,) = [f for f in cost.figures if f.kind == "memory"]
    assert "no memory_sample events" in fig.data["unavailable"]
