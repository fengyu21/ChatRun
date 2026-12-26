import json
from typing import Protocol

import httpx
from pydantic import Field, ValidationError, field_validator

from app.agent.model_wire import SUPPORTED_METER_VERSIONS, estimate_tool_message_tokens
from app.agent.retry import retry_after
from app.agent.tools import ToolDefinition, ToolRegistry, serialized_result_chars
from app.contracts import StrictModel, ToolResult, failure


class SearchArguments(StrictModel):
    query: str = Field(min_length=1, max_length=400)

    @field_validator("query")
    @classmethod
    def nonblank_query(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Query must not be blank")
        return value


class SearchHit(StrictModel):
    title: str = Field(min_length=1, max_length=300)
    url: str = Field(min_length=1, max_length=2000, pattern=r"^https?://")
    snippet: str = Field(max_length=2000)


class SearchResult(StrictModel):
    hits: list[SearchHit] = Field(max_length=5)
    truncated: bool = False


class WebSearchClient(Protocol):
    async def search(self, query: str) -> SearchResult: ...


class TavilyWebSearch:
    """Tavily adapter; the Runtime still owns tool invocation and validation."""

    ENDPOINT = "https://api.tavily.com/search"
    MAX_RESPONSE_BYTES = 1_000_000

    def __init__(
        self, api_key: str, timeout: float = 10.0, transport: httpx.AsyncBaseTransport | None = None
    ):
        if not api_key:
            raise ValueError("TAVILY_API_KEY is required to use Tavily search")
        self.api_key = api_key
        self.timeout = timeout
        self.transport = transport

    async def search(self, query: str) -> SearchResult:
        try:
            async with httpx.AsyncClient(
                timeout=httpx.Timeout(self.timeout),
                transport=self.transport,
                follow_redirects=False,
            ) as client:
                async with client.stream(
                    "POST",
                    self.ENDPOINT,
                    json={
                        "api_key": self.api_key,
                        "query": query,
                        "search_depth": "basic",
                        "topic": "general",
                        "max_results": 5,
                        "include_answer": False,
                        "include_raw_content": False,
                    },
                    headers={"Content-Type": "application/json"},
                ) as response:
                    if response.status_code == 429 or response.status_code >= 500:
                        raise failure(
                            "upstream_transient",
                            "search_http_transient",
                            "Search service temporarily unavailable",
                            "search",
                            retryable=True,
                            retry_after=retry_after(response.headers.get("Retry-After")),
                        )
                    if response.status_code >= 400:
                        raise failure(
                            "upstream_permanent",
                            "search_http_permanent",
                            "Search service rejected the request",
                            "search",
                            tool_result=True,
                        )
                    response.raise_for_status()
                    chunks = bytearray()
                    async for chunk in response.aiter_bytes(chunk_size=65536):
                        chunks.extend(chunk)
                        if len(chunks) > self.MAX_RESPONSE_BYTES:
                            raise failure(
                                "tool_error",
                                "search_result_too_large",
                                "Search response exceeds the byte limit",
                                "search",
                            )
            data = json.loads(chunks)
            rows = data.get("results") if isinstance(data, dict) else None
            if not isinstance(rows, list):
                raise ValueError("Results must be a list")
            return SearchResult(
                hits=[
                    SearchHit(
                        title=str(row["title"])[:300],
                        url=row["url"],
                        snippet=str(row.get("content", ""))[:2000],
                    )
                    for row in rows[:5]
                ]
            )
        except (httpx.TimeoutException, httpx.TransportError) as exc:
            raise failure(
                "upstream_transient",
                "search_transport",
                "Search network error or timeout",
                "search",
                retryable=True,
                outcome_unknown=True,
            ) from exc
        except httpx.HTTPStatusError as exc:
            raise failure(
                "upstream_permanent",
                "search_http_permanent",
                "Unexpected search HTTP status",
                "search",
                tool_result=True,
            ) from exc
        except (ValueError, TypeError, KeyError, ValidationError) as exc:
            raise failure(
                "tool_error",
                "search_result_invalid",
                "Search service returned malformed results",
                "search",
                tool_result=True,
            ) from exc


def _result_chars(result: SearchResult) -> int:
    return serialized_result_chars(result.model_dump(mode="json"))


def _fit_result(result: SearchResult, fits) -> SearchResult:
    if fits(result):
        return result

    # 优先保留排名靠前的结果。最后一条只裁摘要，标题和链接保留完整。
    trimmed = SearchResult(hits=[], truncated=result.truncated)
    for hit in result.hits:
        trimmed.hits.append(hit)
        if fits(trimmed):
            continue

        trimmed.hits[-1] = hit.model_copy(update={"snippet": ""})
        if not fits(trimmed):
            trimmed.hits.pop()
            break

        low, high = 0, len(hit.snippet)
        while low < high:
            middle = (low + high + 1) // 2
            trimmed.hits[-1] = hit.model_copy(update={"snippet": hit.snippet[:middle]})
            if fits(trimmed):
                low = middle
            else:
                high = middle - 1
        trimmed.hits[-1] = hit.model_copy(update={"snippet": hit.snippet[:low]})
        break
    trimmed.truncated = True
    return trimmed


def register_web_search(registry: ToolRegistry, search: WebSearchClient | None) -> None:
    if search is None:
        return

    async def web_search(arguments, context):
        result = SearchResult.model_validate(await search.search(arguments.query), strict=True)

        def fits(candidate):
            if _result_chars(candidate) > registry.max_result_chars:
                return False
            if context.input_meter_version not in SUPPORTED_METER_VERSIONS:
                return True
            envelope = ToolResult(
                tool_call_id=context.tool_call_id, name="web_search", result=candidate.model_dump()
            )
            return estimate_tool_message_tokens(envelope, scale=context.calibration_scale) <= (
                context.result_budget
            )

        return _fit_result(result, fits)

    registry.register(
        ToolDefinition(
            name="web_search",
            description=(
                "Search the web for up to five reference snippets and source URLs about a focused "
                "query. Use for external information or verification. Cite URLs of results you "
                "used. For a time-bounded brief, search with the exact dates, check that each "
                "reported update is dated inside the requested interval, and say no updates could "
                "be verified if the sources do not establish any. Keep older items out of the "
                "brief unless historical context was requested. If truncated is true, some "
                "snippets or hits were omitted; state any resulting evidence gaps."
            ),
            input_model=SearchArguments,
            output_model=SearchResult,
            handler=web_search,
            metadata={"error_prefix": "search", "error_source": "search"},
            repeatable=True,
            read_only=True,
        )
    )
