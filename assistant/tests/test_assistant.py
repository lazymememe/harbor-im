import asyncio
import json
from dataclasses import replace

import httpx
import pytest
from fastapi.testclient import TestClient

from assistant.app import create_app
from assistant.service import Assistant, AssistantError, Settings, SuggestionRequest

ACCESS = "a" * 64
SETTINGS = Settings(
    im_base_url="http://im",
    llm_base_url="http://model/v1",
    llm_api_key="test-key",
    llm_model="test-model",
)


def message(seq=2, sender=8, text="明天下午方便讨论方案吗？", **extra):
    return dict(seq=seq, sender_id=sender, text=text, kind="text", recalled=0, **extra)


class Upstream:
    def __init__(self):
        self.rows = [message(), message(1, 7, "我们约个时间讨论。")]
        self.older_rows = []
        self.history_status = 200
        self.auth_status = 200
        self.history_calls = 0
        self.calls = []
        self.payload = None
        self.model_status = 200
        self.model_content = {
            "decision": "answer",
            "candidates": [
                {"text": "好的，你看明天下午几点方便？"},
                {"text": "好呀，我们确认一下明天下午的时间吧。"},
                {"text": "可以，请问你明天下午哪个时间段方便？"},
            ],
        }
        self.finish_reason = "stop"
        self.mutate = None
        self.timeout = False

    def __call__(self, request):
        self.calls.append(request)
        if request.url.host == "im":
            assert request.method == "GET"  # Suggestions never send/mark read.
            assert request.headers["authorization"] == "Bearer " + ACCESS
            if request.url.path == "/v1/users/me":
                return httpx.Response(self.auth_status, json={"data": {"id": 7}})
            if request.url.path == "/v1/conversations/12/search":
                before = int(request.url.params["before"])
                query = request.url.params["query"]
                limit = int(request.url.params["limit"])
                rows = [
                    row
                    for row in self.older_rows
                    if row["seq"] < before and query in row["text"] and not row["recalled"]
                ]
                return httpx.Response(self.history_status, json={"data": rows[:limit]})
            if request.url.path.startswith("/v1/conversations/12/messages/"):
                seq = int(request.url.path.rsplit("/", 1)[1])
                row = next((row for row in self.older_rows if row["seq"] == seq), None)
                status = self.history_status if row is not None else 404
                return httpx.Response(status, json={"data": row})
            assert request.url.path == "/v1/conversations/12/messages"
            assert request.url.params["limit"] == "30"
            self.history_calls += 1
            before = int(request.url.params["before"])
            rows = [row for row in self.rows if not before or row["seq"] < before]
            return httpx.Response(self.history_status, json={"data": rows})
        assert request.url == "http://model/v1/chat/completions"
        assert request.headers["authorization"] == "Bearer test-key"
        body = json.loads(request.content)
        assert body["model"] == "test-model"
        assert body["response_format"]["json_schema"]["strict"] is True
        self.payload = json.loads(body["messages"][1]["content"])
        assert ACCESS not in request.content.decode()
        if self.mutate:
            self.mutate(self)
        if self.timeout:
            raise httpx.ReadTimeout("private upstream details", request=request)
        return httpx.Response(
            self.model_status,
            json={
                "choices": [
                    {
                        "finish_reason": self.finish_reason,
                        "message": {"content": json.dumps(self.model_content, ensure_ascii=False)},
                    }
                ],
                "error": "secret provider details",
            },
        )


def run_request(upstream, body=None, access=ACCESS, settings=SETTINGS):
    with TestClient(create_app(settings, httpx.MockTransport(upstream))) as client:
        return client.post(
            "/v1/suggestions",
            headers={"Authorization": f"Bearer {access}"},
            json=body if body is not None else {"conversation_id": 12, "draft": ""},
        )


@pytest.mark.parametrize(
    "draft,mode", [("", "reply"), (" \n\t", "reply"), ("我这周不能答应，预算是300元。", "polish")]
)
def test_modes_three_distinct_candidates_and_user_perspective(draft, mode):
    upstream = Upstream()
    response = run_request(upstream, {"conversation_id": 12, "draft": draft})
    assert response.status_code == 200, response.text
    result = response.json()["data"]
    assert result["mode"] == mode
    assert result["context_last_seq"] == 2
    assert len({c["text"] for c in result["candidates"]}) == 3
    assert [c["id"] for c in result["candidates"]] == [1, 2, 3]
    assert upstream.payload["current_user_id"] == 7
    assert upstream.payload["draft"] == draft.strip()
    assert [m["seq"] for m in upstream.payload["history"]] == [1, 2]
    assert upstream.payload["style_example_seqs"] == [1]
    assert upstream.payload["retrieved_history"] == []
    assert upstream.history_calls == 2
    assert upstream.calls[-1].url.params["before"] == "3"


def test_recalled_messages_and_attachment_content_not_sent_to_model():
    upstream = Upstream()
    upstream.rows = [
        dict(message(4, sender=7, text="secret recalled content"), recalled=1),
        dict(
            message(3, sender=7, text="图片说明"),
            kind="image",
            file_id="private-file",
            object_key="private/path",
        ),
        message(),
    ]
    response = run_request(upstream)
    assert response.status_code == 200
    history = upstream.payload["history"]
    assert [m["seq"] for m in history] == [2, 3]
    serialized = json.dumps(history, ensure_ascii=False)
    assert "secret recalled" not in serialized and "private" not in serialized
    assert "无内容解析" in serialized
    assert upstream.payload["style_example_seqs"] == []


def test_style_examples_use_at_most_five_latest_distinct_own_messages():
    upstream = Upstream()
    upstream.rows = [
        message(10, sender=8, text="那我们回头再对一下细节"),
        message(9, sender=7, text="嗯嗯！"),
        message(8, sender=7, text="有变化的话跟我说一声就行"),
        message(7, sender=7, text=" 有变化的话跟我说一声就行 "),
        *[message(i, sender=7, text=f"第{i}版我这边已经过了一遍") for i in range(6, 0, -1)],
    ]

    assert run_request(upstream).status_code == 200
    assert upstream.payload["style_example_seqs"] == [3, 4, 5, 6, 8]


def test_context_budget_keeps_latest_messages():
    upstream = Upstream()
    upstream.rows = [message(i, text="文" * 4000) for i in range(30, 0, -1)]
    upstream.rows[5] = message(25, sender=7, text="下班前我再看一眼")
    assert run_request(upstream).status_code == 200
    assert [m["seq"] for m in upstream.payload["history"]] == [26, 27, 28, 29, 30]
    assert upstream.payload["style_example_seqs"] == []


@pytest.mark.parametrize("draft", ["", "请帮我确认一下之前的报价。"])
def test_searches_older_messages_for_current_topic(draft):
    upstream = Upstream()
    upstream.rows = [
        message(40, text="上次说的报价是多少？" if not draft else "你打算怎么回复？"),
        message(39, sender=7, text="我晚点确认一下哈"),
    ]
    upstream.older_rows = [
        message(9, text="这次交付安排在周五。"),
        dict(message(8, text="这是一条已撤回的报价。"), recalled=1),
        message(7, text="星河项目的报价是 3,000 元。"),
    ]

    response = run_request(upstream, {"conversation_id": 12, "draft": draft})

    assert response.status_code == 200
    assert response.json()["data"]["context_last_seq"] == 40
    assert [m["seq"] for m in upstream.payload["history"]] == [39, 40]
    assert upstream.payload["style_example_seqs"] == [39]
    assert [m["text"] for m in upstream.payload["retrieved_history"]] == [
        "星河项目的报价是 3,000 元。"
    ]
    (search,) = [call for call in upstream.calls if call.url.path.endswith("/search")]
    assert dict(search.url.params) == {"query": "报价", "before": "39", "limit": "3"}
    assert upstream.calls[-1].url.path.endswith("/messages/7")


@pytest.mark.parametrize(
    "question,unconfirmed,older_text",
    [
        ("上次说的报价是多少？", "三千元", "另一个项目的报价是两千元。"),
        ("之前的预算定了吗？", "6000 元", "已经提交了预算申请。"),
        ("之前确认几点交付？", "15:30", "交付时间还在确认。"),
        ("之前的资料链接发我一下", "https://example.test/new", "资料还在整理。"),
    ],
)
def test_unverified_details_are_replaced_with_confirmation(question, unconfirmed, older_text):
    upstream = Upstream()
    upstream.rows = [message(40, text=question)]
    upstream.older_rows = [message(7, text=older_text)]
    upstream.model_content = {
        "decision": "answer",
        "candidates": [{"text": prefix + unconfirmed} for prefix in ("是", "确认是", "就是")],
    }

    response = run_request(upstream)

    assert response.status_code == 200
    candidates = response.json()["data"]["candidates"]
    assert len(candidates) == 3
    assert all(unconfirmed not in item["text"] for item in candidates)
    assert "还没确认" in candidates[0]["text"]


def test_confirmed_quote_for_the_same_project_can_be_used():
    upstream = Upstream()
    upstream.rows = [message(40, text="上次确认的「星河项目」报价是多少？")]
    upstream.older_rows = [message(7, text="星河项目的报价确认是 3,000 元。")]
    upstream.model_content = {
        "decision": "answer",
        "candidates": [
            {"text": prefix + "3,000 元。"} for prefix in ("报价是 ", "确认是 ", "最终报价为 ")
        ],
    }

    response = run_request(upstream)

    assert response.status_code == 200
    assert "3,000 元" in response.json()["data"]["candidates"][0]["text"]


def test_unrelated_search_match_can_be_flagged_as_needing_confirmation():
    upstream = Upstream()
    upstream.rows = [message(40, text="上次确认的「星河项目」报价是多少？")]
    upstream.older_rows = [message(7, text="星河项目还没报价，蓝海项目报了 3,000 元。")]
    upstream.model_content = {"decision": "needs_confirmation", "candidates": []}

    response = run_request(upstream)

    assert response.status_code == 200
    assert "还没确认" in response.json()["data"]["candidates"][0]["text"]
    assert "3,000" not in response.text


def test_polish_cannot_add_a_budget_found_only_in_history():
    upstream = Upstream()
    upstream.rows = [message(40, text="预算是 500 元。")]
    upstream.model_content = {
        "decision": "answer",
        "candidates": [{"text": prefix + "预算为 500 元。"} for prefix in ("这次", "本次", "此次")],
    }

    response = run_request(upstream, {"conversation_id": 12, "draft": "预算待确认。"})

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "assistant_details_unconfirmed"
    assert "500" not in response.text


@pytest.mark.parametrize("finish_reason", ["stop", "content_filter"])
def test_blocked_content_returns_only_a_generic_error(finish_reason):
    upstream = Upstream()
    upstream.model_content = {"decision": "blocked_content", "candidates": []}
    upstream.finish_reason = finish_reason

    response = run_request(upstream)

    assert response.status_code == 422
    assert response.json() == {
        "error": {"code": "assistant_content_blocked", "message": "无法为此内容生成建议"}
    }


@pytest.mark.parametrize("quote_visible", [True, False])
def test_resolves_existing_reply_reference_without_a_keyword(quote_visible):
    upstream = Upstream()
    upstream.rows = [message(40, text="这个可以吗？", reply_seq=7), message(39)]
    if quote_visible:
        upstream.older_rows = [message(7, text="周三三点改成周四四点。")]

    assert run_request(upstream).status_code == 200
    assert upstream.payload["history"][-1]["reply_seq"] == 7
    assert [item["seq"] for item in upstream.payload["retrieved_history"]] == (
        [7] if quote_visible else []
    )
    assert all(not call.url.path.endswith("/search") for call in upstream.calls)


def test_retrieval_shares_the_recent_context_budget():
    upstream = Upstream()
    upstream.rows = [
        message(40, text="上次说的报价是多少？"),
        message(39, text="近" * 44),
        message(38, text="近" * 44),
    ]
    upstream.older_rows = [
        message(8, text="报价" + "长" * 30),
        message(7, text="项目的报价是三千元。"),
    ]
    settings = replace(SETTINGS, context_chars=100)

    assert run_request(upstream, settings=settings).status_code == 200
    recent = upstream.payload["history"]
    retrieved = upstream.payload["retrieved_history"]
    assert [item["seq"] for item in recent] == [39, 40]
    assert [item["seq"] for item in retrieved] == [7]
    assert sum(len(item["text"]) for item in recent + retrieved) <= settings.context_chars


@pytest.mark.parametrize("recalled", [True, False])
def test_retrieved_message_is_rechecked_before_returning_candidates(recalled):
    upstream = Upstream()
    upstream.rows = [message(40, text="上次说的报价是多少？")]
    upstream.older_rows = [message(7, text="星河项目的报价是 3,000 元。")]

    def mutate(state):
        if recalled:
            state.older_rows[0]["recalled"] = 1
        else:
            state.older_rows.clear()

    upstream.mutate = mutate
    response = run_request(upstream)
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "context_changed"
    assert "candidates" not in response.json()


@pytest.mark.parametrize("status", [401, 403, 404, 429])
def test_authorization_failure_never_calls_model(status):
    upstream = Upstream()
    upstream.history_status = status
    response = run_request(upstream)
    assert response.status_code == status
    assert upstream.payload is None


def test_invalid_token_never_calls_upstream():
    upstream = Upstream()
    assert run_request(upstream, access="invalid").status_code == 401
    assert upstream.calls == []


@pytest.mark.parametrize(
    "body",
    [
        {"conversation_id": -1},
        {"conversation_id": True},
        {"conversation_id": "12"},
        {"conversation_id": 12, "draft": "x" * 4001},
        {"conversation_id": 12, "draft": None},
        {"conversation_id": 12, "history": ["injected"]},
    ],
)
def test_invalid_inputs_are_not_echoed(body):
    upstream = Upstream()
    response = run_request(upstream, body)
    assert response.status_code == 400
    assert "injected" not in response.text and "xxx" not in response.text
    assert upstream.calls == []


def test_empty_history_reply_fails_but_polish_works():
    upstream = Upstream()
    upstream.rows = []
    response = run_request(upstream)
    assert response.status_code == 409
    assert response.json()["error"]["code"] == "empty_context"
    assert upstream.payload is None
    response = run_request(upstream, {"conversation_id": 12, "draft": "请帮我确认一下时间。"})
    assert response.status_code == 200
    assert response.json()["data"]["mode"] == "polish"


@pytest.mark.parametrize("initially_empty", [True, False])
def test_messages_arriving_during_generation_keep_the_original_context(initially_empty):
    upstream = Upstream()
    if initially_empty:
        upstream.rows = []
    last_seq = 0 if initially_empty else upstream.rows[0]["seq"]
    upstream.mutate = lambda state: state.rows.insert(0, message(last_seq + 1))

    response = run_request(upstream, {"conversation_id": 12, "draft": "请确认时间。"})

    assert response.status_code == 200
    assert response.json()["data"]["context_last_seq"] == last_seq
    assert upstream.calls[-1].url.params["before"] == str(last_seq + 1)


@pytest.mark.parametrize(
    "candidates",
    [
        [{"text": "only one"}],
        [{"text": "same"}] * 3,
        [{"text": " "}, {"text": "two"}, {"text": "three"}],
        [{"text": "x" * 4001}, {"text": "two"}, {"text": "three"}],
        [{"text": 42}, {"text": "two"}, {"text": "three"}],
    ],
)
def test_bad_model_output_is_rejected(candidates):
    upstream = Upstream()
    upstream.model_content = {"decision": "answer", "candidates": candidates}
    response = run_request(upstream)
    assert response.status_code == 502
    assert response.json()["error"]["code"] == "invalid_model_output"


def test_truncated_output_not_presented_as_valid():
    upstream = Upstream()
    upstream.finish_reason = "length"
    assert run_request(upstream).status_code == 502


@pytest.mark.parametrize(
    "change,expected_status",
    [
        ("recall", 409),
        ("recall_style_example", 409),
        ("delete", 409),
        ("revoke", 401),
        ("remove", 403),
    ],
)
def test_recheck_permissions_and_context_after_generation(change, expected_status):
    upstream = Upstream()

    def mutate(state):
        if change == "recall":
            state.rows[0] = dict(state.rows[0], recalled=1, text="")
        elif change == "recall_style_example":
            state.rows[1] = dict(state.rows[1], recalled=1, text="")
        elif change == "delete":
            state.rows = state.rows[1:]
        else:
            state.history_status = 401 if change == "revoke" else 403

    upstream.mutate = mutate
    response = run_request(upstream)
    assert response.status_code == expected_status
    assert "candidates" not in response.json()


@pytest.mark.parametrize(
    "model_status,timeout,expected", [(500, False, 502), (429, False, 429), (200, True, 504)]
)
def test_upstream_errors_are_sanitized(model_status, timeout, expected):
    upstream = Upstream()
    upstream.model_status, upstream.timeout = model_status, timeout
    response = run_request(upstream)
    assert response.status_code == expected
    assert "private" not in response.text and "secret" not in response.text


def test_missing_model_config_is_explicit():
    upstream = Upstream()
    response = run_request(upstream, settings=replace(SETTINGS, llm_api_key=""))
    assert response.status_code == 503
    assert response.json()["error"]["code"] == "assistant_not_configured"
    assert upstream.payload is None


def test_concurrency_limit_and_cancellation_release_slot():
    async def scenario():
        started = asyncio.Event()
        upstream = Upstream()
        async with httpx.AsyncClient(transport=httpx.MockTransport(upstream)) as client:
            assistant = Assistant(replace(SETTINGS, concurrency=1), client)

            async def blocked(_payload):
                started.set()
                await asyncio.Event().wait()

            assistant.complete = blocked
            first = asyncio.create_task(
                assistant.suggest(SuggestionRequest(conversation_id=12), ACCESS)
            )
            await started.wait()
            with pytest.raises(AssistantError) as error:
                await assistant.suggest(SuggestionRequest(conversation_id=12), ACCESS)
            assert error.value.code == "assistant_busy"
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first
            assert assistant.active == 0

    asyncio.run(scenario())


def test_http_disconnect_cancels_model_call_and_frees_slot():
    async def scenario():
        started = asyncio.Event()
        disconnected = asyncio.Event()
        cancelled = asyncio.Event()
        upstream = Upstream()

        async def model_waits_on_first_request(request):
            if request.url.host == "model" and not started.is_set():
                started.set()
                try:
                    await asyncio.Future()
                finally:
                    cancelled.set()
            return upstream(request)

        app = create_app(
            replace(SETTINGS, concurrency=1), httpx.MockTransport(model_waits_on_first_request)
        )

        async def disconnecting_app(scope, receive, send):
            body_complete = False

            async def receive_body_then_disconnect():
                nonlocal body_complete
                if not body_complete:
                    event = await receive()
                    body_complete = not event.get("more_body", False)
                    return event
                await disconnected.wait()
                return {"type": "http.disconnect"}

            await app(scope, receive_body_then_disconnect, send)

        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=disconnecting_app), base_url="http://assistant"
            ) as first_client,
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://assistant"
            ) as next_client,
            asyncio.timeout(5),
        ):
            headers = {"Authorization": f"Bearer {ACCESS}"}
            body = {"conversation_id": 12}
            async with asyncio.TaskGroup() as tasks:
                first = tasks.create_task(
                    first_client.post("/v1/suggestions", headers=headers, json=body)
                )
                await started.wait()
                busy = await next_client.post("/v1/suggestions", headers=headers, json=body)
                assert busy.json()["error"]["code"] == "assistant_busy"
                disconnected.set()
                await first
                assert cancelled.is_set()
            retry = await next_client.post("/v1/suggestions", headers=headers, json=body)
            assert retry.status_code == 200

    asyncio.run(scenario())
