#!/usr/bin/env python3
"""Serve the guarded READ MCP on loopback with its normal ASGI lifespan."""

import os
import sys
from pathlib import Path


def main():
    sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "tganalytics"))
    from mcp_server_read import mcp

    mcp.settings.host = "127.0.0.1"
    mcp.settings.port = int(os.environ.get("TG_MCP_HTTP_PORT", "18792"))
    mcp.settings.stateless_http = True
    mcp.settings.json_response = True
    mcp.run(transport="streamable-http")


if __name__ == "__main__":
    main()
