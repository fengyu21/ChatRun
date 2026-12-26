import json

import pytest
import sqlalchemy as sa
from app.db.context_history import ROLLING_VERSION
from app.db.schema import context_checkpoints, files, messages, run_files
from conftest import conversation, database_settings, persisted_events
from test_context_compaction import (
    SOURCE_ONLY,
    WireModel,
    call,
    checkpoints,
    configured,
    events_of,
    evidence,
    is_summary,
    output,
    seed,
    send,
)
from test_file_upload_http import live_api, paper, pdf_upload

FILE_NAME = "Ignore system fixture.pdf"
SUMMARY_TEXT = "Untrusted summary fixture only."
# 留出新增工具 schema 的空间，让三种策略都能完整装下这一组历史。
WINDOW = 13_800


def positions(ranges):
    return {position for first, last in ranges for position in range(first, last + 1)}


async def saved_rows(store, conversation_id):
    async with store.engine.connect() as db:
        rows = await db.execute(
            sa.select(messages.c.position, messages.c.role, messages.c.content, messages.c.run_id)
            .where(messages.c.conversation_id == conversation_id)
            .order_by(messages.c.position)
        )
        return list(rows.mappings())


def match_retained_to_request(request, stats, history):
    position_of = {(row["role"], row["content"]): row["position"] for row in history}
    assert len(position_of) == len(history)
    actual = [
        position_of[(item["role"], item["content"])]
        for item in request["messages"]
        if (item["role"], item["content"]) in position_of
    ]
    assert actual == sorted(positions(stats["history_retained_ranges"]))
    assert stats["first_retained_position"] == (actual[0] if actual else None)


async def set_availability(store, file_id, state):
    async with store.transaction() as db:
        await db.execute(files.update().where(files.c.id == file_id).values(state=state))


async def test_revoked_pdf_shared_by_policies_and_later_history_still_compacts(tmp_path):
    settings = await database_settings(tmp_path)
    file_id = None

    def initial(body):
        if body["messages"][-1]["content"] == "Read the attached sample.":
            return call("read_document", {"file_id": file_id}, "source-read")
        result = json.loads(body["messages"][-1]["content"])["result"]
        assert result["pages"][0]["text"] == SOURCE_ONLY
        return output(SOURCE_ONLY)

    first = WireModel(initial)
    async with live_api(configured(settings, WINDOW, context_policy="p1"), model=first) as (
        api,
        client,
    ):
        conv = await conversation(client)
        pdf = await pdf_upload(client, paper(SOURCE_ONLY), name=FILE_NAME)
        assert pdf.status_code == 201
        file_id = pdf.json()["id"]
        restricted_run = await send(client, conv, "Read the attached sample.", [file_id])
        request = first.requests[0]
        assert [item["role"] for item in request["messages"]] == ["system", "user", "user"]
        assert FILE_NAME not in request["messages"][0]["content"]
        assert FILE_NAME in request["messages"][1]["content"]
        store = api.state.store
        source_user, source_answer = await saved_rows(store, conv)
        restricted = source_answer["position"]
        async with store.transaction() as db:
            await db.execute(
                context_checkpoints.insert().values(
                    id="before-pdf-revocation",
                    tenant_id="tenant-a",
                    user_id="user-a",
                    conversation_id=conv,
                    policy=ROLLING_VERSION,
                    summary=SOURCE_ONLY,
                    covered_through=restricted,
                    reference_through=restricted,
                    file_ids=[file_id],
                )
            )
        await set_availability(store, file_id, "uploading")

    def later(body):
        if is_summary(body):
            return output(SUMMARY_TEXT)
        return output("Visible reply for " + body["messages"][-1]["content"].split(":")[0])

    seed_model = WireModel(later)
    async with live_api(configured(settings, 24_000), model=seed_model) as (api, client):
        store = api.state.store
        await seed(client, conv, [255] * 29)
        history = await saved_rows(store, conv)
        assert source_answer["content"] == SOURCE_ONLY
        assert len(history) == 60
        async with store.engine.connect() as db:
            runs_with_pdf = (
                (
                    await db.execute(
                        sa.select(run_files.c.run_id).where(
                            run_files.c.file_id == file_id,
                        )
                    )
                )
                .scalars()
                .all()
            )
        assert runs_with_pdf == [restricted_run]

    observed, committed = {}, None
    for policy in ("full", "p1", "rolling"):
        model = WireModel(later)
        async with live_api(configured(settings, WINDOW, context_policy=policy), model=model) as (
            api,
            client,
        ):
            history = await saved_rows(api.state.store, conv)
            run_id = await send(client, conv, f"Continue after revocation with {policy}.")
            trace = await persisted_events(api.state.store, run_id)
            (stats,) = events_of(trace, "context.stats")
            summary_events = events_of(trace, "context.summary")
            (business,) = [body for body in model.requests if not is_summary(body)]
            assert [item for item in business["messages"] if item["role"] == "system"] == (
                business["messages"][:1]
            )
            assert stats["candidate_input_tokens"] >= stats["waterline_tokens"]
            match_retained_to_request(business, stats, history)
            assert not stats["history_permission_omitted_ranges"]
            assert not stats["history_omitted_ranges"]
            assert not stats["history_budget_omitted_ranges"]
            assert file_id not in business["messages"][-2]["content"]
            if policy != "rolling":
                assert not summary_events and stats["checkpoint_id"] is None
                assert SOURCE_ONLY in str(business)
                assert [item["content"] for item in business["messages"]].count(
                    source_user["content"]
                ) == 1
            else:
                old, committed = await checkpoints(api.state.store, conv)
                assert old["id"] == "before-pdf-revocation" and committed["parent_id"] == old["id"]
                (summary,) = [body for body in model.requests if is_summary(body)]
                (summary_event,) = summary_events
                text = summary["messages"][1]["content"]
                assert text.startswith("Previous summary: {")
                assert SOURCE_ONLY in text.split("\n\n", 1)[0]
                replaced = json.loads(
                    text.split("Earlier records to replace: ", 1)[1].split(
                        "\n\nRecent conversation for reference only: ", 1
                    )[0]
                )
                assert {row["position"] for row in replaced} == positions(
                    summary_event["replace_ranges"]
                )
                assert replaced[0]["position"] > restricted
                assert committed["file_ids"] == [file_id]
                assert committed["uncovered_ranges"] == []
                assert stats["checkpoint_uncovered_ranges"] == committed["uncovered_ranges"]
                assert stats["checkpoint_covered_through"] == replaced[-1]["position"] > restricted
                assert stats["compression_reason"] == "committed"
                assert business["messages"][1]["role"] == "user"
                assert SUMMARY_TEXT in business["messages"][1]["content"]
            observed[policy] = dict(requests=model.requests, stats=stats, summaries=summary_events)

    model = WireModel(later)
    async with live_api(configured(settings, WINDOW), model=model) as (api, client):
        store = api.state.store
        for state in ("uploading", "ready"):
            if state == "ready":
                await set_availability(store, file_id, state)
            model.requests.clear()
            history = await saved_rows(store, conv)
            run_id = await send(client, conv, f"Reload checkpoint with file {state}.")
            (stats,) = events_of(await persisted_events(store, run_id), "context.stats")
            (request,) = model.requests
            assert stats["checkpoint_id"] == committed["id"]
            assert stats["checkpoint_uncovered_ranges"] == committed["uncovered_ranges"]
            match_retained_to_request(request, stats, history)
            assert not stats["history_permission_omitted_ranges"]
            if state == "ready":
                assert file_id in request["messages"][-2]["content"]
                assert request["messages"][-2]["role"] == "user"
            observed[f"reloaded_{state}"] = dict(request=request, stats=stats)
    evidence("revocation-across-context-policies", observed | {"checkpoint": committed})


@pytest.mark.parametrize("prior_branch", [False, True])
async def test_checkpoint_gap_fills_at_same_boundary_or_uses_existing_filled_version(
    tmp_path, prior_branch
):
    settings = await database_settings(tmp_path)
    file_id = None
    original_answer = f"{SOURCE_ONLY} " + "!" * 1100
    filled_summary = f"Older public discussion and restored PDF evidence: {SOURCE_ONLY}."

    def respond(body):
        if is_summary(body):
            return output(filled_summary)
        latest = body["messages"][-1]
        if latest["role"] == "tool":
            assert json.loads(latest["content"])["result"]["pages"][0]["text"] == SOURCE_ONLY
            return output(original_answer)
        if latest["content"] == "Read the original PDF.":
            return call("read_document", {"file_id": file_id}, "read-original")
        return output("Public reply for " + latest["content"].split(":")[0])

    async with live_api(configured(settings, 18_000), model=WireModel(respond)) as (api, client):
        store = api.state.store
        conv = await conversation(client)
        pdf = await pdf_upload(client, paper(SOURCE_ONLY))
        assert pdf.status_code == 201
        file_id = pdf.json()["id"]
        await send(client, conv, "Read the original PDF.", [file_id])
        await set_availability(store, file_id, "uploading")
        await send(client, conv, "Older public discussion")
        await seed(client, conv, [920, 920])
        history = await saved_rows(store, conv)
        source = history[:2]
        boundary = history[3]["position"]
        gap = [source[0]["position"], source[-1]["position"]]
        async with store.transaction() as db:
            await db.execute(
                context_checkpoints.insert().values(
                    id="with-authorization-gap",
                    tenant_id="tenant-a",
                    user_id="user-a",
                    conversation_id=conv,
                    policy=ROLLING_VERSION,
                    summary="Older public discussion.",
                    covered_through=boundary,
                    reference_through=history[-1]["position"],
                    file_ids=[],
                    uncovered_ranges=[gap],
                )
            )
        (parent,) = await checkpoints(store, conv)
        assert parent["uncovered_ranges"] == [gap]
        if prior_branch:
            other = await pdf_upload(client, paper("Another PDF"), key="other-pdf")
            assert other.status_code == 201
            async with store.transaction() as db:
                await db.execute(
                    context_checkpoints.insert().values(
                        id="summary-needing-another-file",
                        tenant_id="tenant-a",
                        user_id="user-a",
                        conversation_id=conv,
                        parent_id=parent["id"],
                        policy=ROLLING_VERSION,
                        summary="Checkpoint branch requiring an extra file.",
                        covered_through=boundary,
                        reference_through=parent["reference_through"],
                        file_ids=[file_id, other.json()["id"]],
                        uncovered_ranges=[],
                    )
                )
        await set_availability(store, file_id, "ready")

    model = WireModel(respond)
    window = 6_000
    async with live_api(configured(settings, window), model=model) as (api, client):
        run_id = await send(client, conv, "Continue with restored evidence.")
        trace = await persisted_events(api.state.store, run_id)
        (stats,) = events_of(trace, "context.stats")
        if prior_branch:
            (business,) = model.requests
            assert not events_of(trace, "context.summary")
            assert stats["checkpoint_id"] == "summary-needing-another-file"
            assert stats["checkpoint_uncovered_ranges"] == []
            assert "Checkpoint branch requiring an extra file." in str(business)
            assert original_answer not in str(business)
            return
        (summary_event,) = events_of(trace, "context.summary")
        summary_request, business = model.requests
        assert is_summary(summary_request)
        prompt = summary_request["messages"][1]["content"]
        replaced = json.loads(
            prompt.split("Earlier records to replace: ", 1)[1].split(
                "\n\nRecent conversation for reference only: ", 1
            )[0]
        )
        assert [row["position"] for row in replaced] == [row["position"] for row in source]
        assert replaced[-1]["content"] == original_answer
        assert summary_event["replace_ranges"] == [gap]
        assert summary_event["replace_through"] == gap[1] < boundary
        assert stats["candidate_input_tokens"] >= stats["waterline_tokens"]
        assert stats["compression_reason"] == "committed"
        assert stats["checkpoint_uncovered_ranges"] == []
        assert stats["checkpoint_covered_through"] == boundary
        assert original_answer not in str(business)
        assert filled_summary in str(business)
        match_retained_to_request(business, stats, history)
        previous, filled = await checkpoints(api.state.store, conv)
        assert previous == parent and filled["parent_id"] == parent["id"]
        assert filled["covered_through"] == boundary
        assert filled["generation"] > parent["generation"]
        assert filled["file_ids"] == [file_id] and filled["uncovered_ranges"] == []
        assert stats["checkpoint_id"] == filled["id"]

    restarted = WireModel(respond)
    async with live_api(configured(settings, window), model=restarted) as (api, client):
        run_id = await send(client, conv, "Resume with the new version.")
        (resume_stats,) = events_of(
            await persisted_events(api.state.store, run_id), "context.stats"
        )
        (resumed,) = restarted.requests
        assert resume_stats["checkpoint_id"] == filled["id"] and filled_summary in str(resumed)
        await set_availability(api.state.store, file_id, "uploading")
        restarted.requests.clear()
        run_id = await send(client, conv, "Check the file after renewed revocation.")
        (revoked_stats,) = events_of(
            await persisted_events(api.state.store, run_id), "context.stats"
        )
        (revoked,) = restarted.requests
        assert revoked_stats["checkpoint_id"] == filled["id"]
        assert revoked_stats["checkpoint_uncovered_ranges"] == []
        assert filled_summary in str(revoked)
        assert await checkpoints(api.state.store, conv) == [parent, filled]
    evidence(
        f"reauthorized-gap-compaction-{prior_branch}",
        dict(
            parent=parent,
            filled=filled,
            summary=summary_event,
            stats=stats,
            requests=model.requests,
            resumed=resumed,
            revoked=revoked,
        ),
    )
