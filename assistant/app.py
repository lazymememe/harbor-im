"""Private Python API. Public callers enter through Harbor's Go gateway."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Header, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse, Response

from assistant.service import Assistant, AssistantError, Settings, SuggestionRequest


def create_app(
    settings: Settings | None = None, transport: httpx.AsyncBaseTransport | None = None
) -> FastAPI:
    settings = settings or Settings.from_env()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        async with httpx.AsyncClient(
            transport=transport,
            follow_redirects=False,
            trust_env=False,
            limits=httpx.Limits(max_connections=32, max_keepalive_connections=8),
        ) as client:
            app.state.assistant = Assistant(settings, client)
            yield

    app = FastAPI(title="Harbor IM Assistant", lifespan=lifespan, docs_url=None, redoc_url=None)

    @app.exception_handler(AssistantError)
    async def assistant_error(_request: Request, error: AssistantError) -> JSONResponse:
        return JSONResponse(
            status_code=error.status,
            content={"error": {"code": error.code, "message": error.message}},
        )

    @app.exception_handler(RequestValidationError)
    async def invalid_input(_request: Request, _error: RequestValidationError) -> JSONResponse:
        # FastAPI's default validation response echoes input; drafts stay private.
        return JSONResponse(
            status_code=400,
            content={
                "error": {
                    "code": "invalid_input",
                    "message": "conversation_id 必须为正整数，draft 最多 4000 字符",
                }
            },
        )

    @app.get("/healthz")
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz")
    async def ready() -> dict[str, str]:
        settings.check_model()
        return {"status": "ready"}

    @app.post("/v1/suggestions")
    async def suggest(
        body: SuggestionRequest, request: Request, authorization: str = Header(default="")
    ) -> Response:
        access = (
            authorization.removeprefix("Bearer ") if authorization.startswith("Bearer ") else ""
        )
        # FastAPI has consumed the body, so the next ASGI event is a disconnect.
        generation = asyncio.create_task(request.app.state.assistant.suggest(body, access))
        disconnect = asyncio.create_task(request.receive())
        tasks = (generation, disconnect)
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            if disconnect in done:
                return Response(status_code=204)
            return JSONResponse({"data": generation.result()})
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    return app


app = create_app()
