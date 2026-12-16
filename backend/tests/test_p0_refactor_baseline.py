"""Reproduce observed P0 behavior in the regular suite until each contract is replaced."""

from p0_refactor_probes import (
    cancel_queued_with_supplement,
    concurrent_report_reservations,
    late_input_handoff,
    two_first_submissions,
)


async def test_e1_two_concurrent_submissions_share_one_queued_run(tmp_path):
    receipts, queued = await two_first_submissions(tmp_path)
    assert len(queued) == 1 and receipts == queued * 2


async def test_e2_queue_cancellation_keeps_both_inputs_unexecuted(tmp_path):
    finished, queued, transcript = await cancel_queued_with_supplement(tmp_path)
    assert queued == [] and "followup_run_id" not in finished
    assert [m["content"] for m in transcript] == ["M1", "M2"]
    assert len({m["run_id"] for m in transcript}) == 1
    assert all(m["input_state"] == "unexecuted" for m in transcript)


async def test_e3_late_input_sees_the_preceding_committed_answer(tmp_path):
    wire, positions = await late_input_handoff(tmp_path)
    assert positions["M1"] < positions["M2"] < positions["A1"] < positions["A2"]
    assert wire == ["M1", "A1", "M2"]


async def test_e6_current_report_reservations_both_pass_the_same_quota_check(tmp_path, monkeypatch):
    checks, sizes, outcomes = await concurrent_report_reservations(tmp_path, monkeypatch)
    assert checks == [60, 60]
    assert sizes == [60, 60] and sum(sizes) == 120
    assert outcomes == ["staged", "staged"]
