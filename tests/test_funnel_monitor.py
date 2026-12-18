"""scripts/funnel_monitor.py: the WARN rules, the line, the fetchers with fake Kafka and REST."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
path = ROOT / "scripts" / "funnel_monitor.py"
spec = importlib.util.spec_from_file_location("funnel_monitor", path)
fm = importlib.util.module_from_spec(spec)
sys.modules["funnel_monitor"] = fm  # dataclasses look the module up
spec.loader.exec_module(fm)


def snap(at, lag=(0, 0, 0), job="a" * 32, state="RUNNING", restarts=0, failed=0, done_at="auto"):
    s = fm.Snapshot(at=at, lag=dict(enumerate(lag)), job_id=job, state=state, restarts=restarts,
                    completed=5, failed=failed, last_duration_ms=40, last_size_bytes=2048)
    s.last_completed_at = at - 10 if done_at == "auto" else done_at
    return s


def run(snaps):
    tracker, out = fm.Tracker(), []
    for s in snaps:
        out.append(fm.evaluate(tracker, s))
    return out


def test_a_quiet_job_has_no_warn():
    assert run([snap(t, (5, 5, 5)) for t in (0, 30, 60, 90)]) == [[], [], [], []]


def test_lag_must_grow_on_three_polls_in_a_row():
    rising = [snap(0, (1, 0, 0)), snap(30, (2, 0, 0)), snap(60, (3, 0, 0)), snap(90, (4, 0, 0))]
    res = run(rising)
    assert res[:3] == [[], [], []]
    assert any("lag grew on 3 polls" in w for w in res[3])
    flat = run([snap(0, (1, 0, 0)), snap(30, (2, 0, 0)), snap(60, (2, 0, 0)),
                snap(90, (3, 0, 0))])
    assert flat[3] == []  # a flat poll breaks the run
    drain = run([snap(0, (9, 0, 0)), snap(30, (3, 0, 0)), snap(60, (1, 0, 0)),
                 snap(90, (0, 0, 0))])
    assert drain[3] == []


def test_a_failed_checkpoint_warns_once_per_new_failure():
    res = run([snap(0), snap(30, failed=1), snap(60, failed=1), snap(90, failed=3)])
    assert res[0] == [] and "1 checkpoint(s) failed" in res[1][0]
    assert res[2] == [] and "2 checkpoint(s) failed" in res[3][0]


def test_no_checkpoint_for_two_minutes_warns_only_while_running():
    res = run([snap(60, done_at=0.0), snap(120, done_at=0.0), snap(130, done_at=0.0)])
    assert res[0] == [] and res[1] == []  # exactly 2 minutes is still fine
    assert any("no checkpoint completed for 130 s" in w for w in res[2])
    stopped = run([snap(500, state="FINISHED", done_at=0.0)])
    assert stopped == [["job state FINISHED"]]


def test_a_new_job_gets_two_minutes_before_its_first_checkpoint_is_due():
    job = "b" * 32
    res = run([snap(1000, job=job, done_at=None), snap(1100, job=job, done_at=None),
               snap(1130, job=job, done_at=None)])
    assert res[0] == [] and res[1] == []
    assert any("no checkpoint completed" in w for w in res[2])


def test_a_restart_is_seen_by_the_counter_or_the_state():
    res = run([snap(0, restarts=0), snap(30, restarts=1), snap(60, restarts=1),
               snap(90, state="RESTARTING", restarts=1)])
    assert "restarted (restarts 0 -> 1)" in res[1][0] and res[2] == []
    assert res[3] == ["job state RESTARTING"]


def test_a_resubmitted_job_does_not_warn_about_the_old_counters():
    res = run([snap(0, failed=4, restarts=2), snap(30, job="c" * 32, failed=0, restarts=0)])
    assert res[1] == []


def test_unreachable_sources_are_warnings():
    s = fm.Snapshot(at=0, errors=["Kafka: down", "Flink REST: refused"])
    assert fm.evaluate(fm.Tracker(), s) == [
        "cannot read: Kafka: down", "cannot read: Flink REST: refused"]


def test_the_line_shows_lag_job_checkpoints_and_warns():
    line = fm.format_line(snap(0, (1, 2, 3)), ["lag grew"])
    assert "lag p0=1 p1=2 p2=3 total=6" in line and "job aaaaaaaa RUNNING restarts=0" in line
    assert "ok=5 failed=0 running=0 last 40ms 2KB age 10s" in line
    assert line.endswith("| WARN lag grew")
    assert "job ?" in fm.format_line(fm.Snapshot(at=0, errors=["x"]), [])


class FakeConsumer:
    def __init__(self, ends, committed):
        self.ends, self.com, self.closed = ends, committed, False

    def partitions_for_topic(self, topic):
        return set(self.ends)

    def end_offsets(self, parts):
        return {tp: self.ends[tp.partition] for tp in parts}

    def committed(self, tp):
        return self.com.get(tp.partition)

    def close(self):
        self.closed = True


def test_lag_is_end_minus_committed_and_an_uncommitted_partition_counts_from_zero():
    c = FakeConsumer({0: 100, 1: 50, 2: 7}, {0: 90, 1: 50})
    assert fm.fetch_lag("x", "g", consumer=c) == {0: 10, 1: 0, 2: 7} and c.closed


def test_flink_fields_come_from_the_newest_job_of_that_name():
    answers = {
        "/jobs/overview": {"jobs": [
            {"jid": "old", "name": "edp-funnel", "state": "FINISHED", "start-time": 1},
            {"jid": "new", "name": "edp-funnel", "state": "RUNNING", "start-time": 9},
            {"jid": "x", "name": "other", "state": "RUNNING", "start-time": 99}]},
        "/jobs/new/checkpoints": {"counts": {"completed": 7, "failed": 1, "in_progress": 1},
                                  "latest": {"completed": {"end_to_end_duration": 55,
                                                           "checkpointed_size": 4096,
                                                           "latest_ack_timestamp": 5000}}},
        "/jobs/new/metrics?get=numRestarts": [{"id": "numRestarts", "value": "2"}],
    }
    s = fm.Snapshot(at=0)
    fm.fetch_flink("http://r", s, fetch=lambda url: answers[url.removeprefix("http://r")])
    assert (s.job_id, s.state, s.restarts, s.completed, s.failed, s.in_progress) == (
        "new", "RUNNING", 2, 7, 1, 1)
    assert (s.last_duration_ms, s.last_size_bytes, s.last_completed_at) == (55, 4096, 5.0)
    assert not s.errors


def test_a_missing_job_or_a_dead_rest_api_is_an_error_not_a_crash():
    s = fm.Snapshot(at=0)
    fm.fetch_flink("http://r", s, fetch=lambda url: {"jobs": []})
    assert s.errors == ["no job named edp-funnel"]
    s2 = fm.Snapshot(at=0)

    def boom(url):
        raise OSError("refused")

    fm.fetch_flink("http://r", s2, fetch=boom)
    assert s2.errors == ["Flink REST: refused"]


def fake_poll_args():
    return SimpleNamespace(bootstrap="b", group="g", rest="r", job_name="edp-funnel")


def test_once_exits_1_on_a_warn_and_0_otherwise_and_writes_the_log(tmp_path, capsys):
    log = tmp_path / "m.log"

    def flink(rest, s, name):
        s.job_id, s.state, s.restarts, s.completed = "j" * 32, "RUNNING", 0, 1
        s.last_completed_at = s.at - 1

    ok = fm.main(["--once", "--log", str(log)], clock=lambda: 100.0,
                 lag_fetch=lambda b, g: {0: 0, 1: 0, 2: 0}, flink_fetch=flink)
    assert ok == 0 and "total=0" in capsys.readouterr().out
    assert log.read_text().count("\n") == 1

    def down(b, g):
        raise OSError("no broker")

    bad = fm.main(["--once"], clock=lambda: 100.0, lag_fetch=down, flink_fetch=flink)
    assert bad == 1 and "WARN cannot read: Kafka: no broker" in capsys.readouterr().out


def test_the_loop_sleeps_the_interval_between_polls():
    naps = []

    def sleep(s):
        naps.append(s)
        if len(naps) == 2:
            raise KeyboardInterrupt

    code = fm.main(["--interval", "30"], clock=lambda: 0.0, sleep=sleep,
                   lag_fetch=lambda b, g: {0: 0}, flink_fetch=lambda r, s, n: None)
    assert code == 0 and naps == [30.0, 30.0]
