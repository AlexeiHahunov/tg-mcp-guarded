"""Streamable HTTP client for the two local, existing MCP processes."""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from datetime import timedelta
from urllib.parse import urlsplit

import httpx
from mcp import ClientSession
from mcp.client.streamable_http import streamable_http_client

from . import DispatchError


class ToolFailure(DispatchError):
    pass


class ToolTransport(httpx.AsyncHTTPTransport):
    async def handle_async_request(self, request: httpx.Request) -> httpx.Response:
        # These clients call tools and read their responses on POST. Avoid the
        # SDK's unsolicited SSE stream, which races session DELETE on teardown.
        if request.method == "GET" and "Last-Event-ID" not in request.headers:
            return httpx.Response(405, headers={"Allow": "POST, DELETE"})
        return await super().handle_async_request(request)


@asynccontextmanager
async def tool_session(url: str):
    address = urlsplit(url)
    if (
        address.scheme != "http"
        or address.netloc != "127.0.0.1:" + str(address.port)
        or address.port is None
        or address.path != "/mcp"
        or address.query
        or address.fragment
    ):
        raise DispatchError("expected_loopback_mcp_url")
    async with httpx.AsyncClient(
        transport=ToolTransport(trust_env=False),
        trust_env=False,
        timeout=httpx.Timeout(120, connect=3),
    ) as http:
        async with streamable_http_client(url, http_client=http) as (read, write, _):
            async with ClientSession(read, write, timedelta(seconds=120)) as session:
                await session.initialize()
                yield session


async def call(session, tool: str, **arguments) -> dict:
    response = await session.call_tool(tool, arguments)
    if not response.isError:
        result = response.structuredContent
        if result is None and len(response.content) == 1:
            item = response.content[0]
            if item.type == "text":
                try:
                    result = json.loads(item.text)
                except json.JSONDecodeError:
                    pass
        if isinstance(result, dict):
            return result
    raise ToolFailure(f"{tool}_failed")


async def exact_message(session, chat: int, message: int) -> dict | None:
    result = await call(
        session, "tg_get_full_message", group=str(chat), message_id=message
    )
    if result.get("error_code") == "message_not_found":
        return None
    raw = result.get("raw_message")
    if result.get("success") is not True or not isinstance(raw, dict):
        raise ToolFailure("exact_message_unavailable")
    peer = {"user_id": chat} if chat > 0 else {"channel_id": -chat - 1_000_000_000_000}
    raw_peer = raw.get("peer_id") or {}
    if (
        result.get("message_id") != message
        or raw.get("id") != message
        or any(raw_peer.get(key) != value for key, value in peer.items())
    ):
        raise ToolFailure("exact_message_identity_mismatch")
    return result
