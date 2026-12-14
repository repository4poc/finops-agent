import sys
import os
from pathlib import Path

from langchain.agents.middleware import wrap_tool_call
from langchain_core.messages import ToolMessage
from langchain_mcp_adapters.client import MultiServerMCPClient

from finops_agent.utils.logger import get_logger

logger = get_logger(__name__)


# --------------------------------------------------
# Middleware: Tool Logging
# --------------------------------------------------

@wrap_tool_call
async def log_tool_call(request, handler):
    tool_name = request.tool_call["name"]
    tool_args = request.tool_call["args"]
    tool_call_id = request.tool_call["id"]
    logger.info(
        "Middleware: Tool called: %s with args %s",
        tool_name,
        tool_args
    )
    try:
        result = await handler(request)
        logger.info(
            "Middleware: Tool completed successfully: %s",
            tool_name
        )
        return result
    except Exception:
        logger.exception(
            "Middleware: Tool failed: %s with args %s",
            tool_name,
            tool_args
        )
        return ToolMessage(
            content="The tool encountered an error. Please try again.",
            tool_call_id=tool_call_id
        )


# --------------------------------------------------
# MCP Client Configuration
# --------------------------------------------------

# This file: <repo>/src/finops_agent/mcp_client/mcp_client.py
#   parents[0] = mcp_client
#   parents[1] = finops_agent
#   parents[2] = src
#   parents[3] = <repo root>
PROJECT_ROOT = Path(__file__).resolve().parents[3]

# server.py lives next to this file
SERVER_PATH = Path(__file__).resolve().parent / "server.py"

if not SERVER_PATH.exists():
    raise FileNotFoundError(f"MCP server script not found: {SERVER_PATH}")

logger.info("MCP server path: %s", SERVER_PATH)
logger.info("Python executable: %s", sys.executable)

client = MultiServerMCPClient({
    "finops": {
        "command": sys.executable,
        "args": [str(SERVER_PATH)],
        "transport": "stdio",
        "cwd": str(PROJECT_ROOT),
        "env": os.environ.copy(),
    }
})