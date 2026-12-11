
import os
import sys
import uuid
import asyncio
import logging
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo

# --------------------------------------------------
# Project Configuration - MUST COME BEFORE LOCAL IMPORTS
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SRC_DIR = PROJECT_ROOT / "src"

sys.path.insert(0, str(SRC_DIR))

from dotenv import load_dotenv
from pydantic import BaseModel, Field
import gradio as gr

from langchain.agents import create_agent
from langchain.agents.middleware import wrap_tool_call
from langchain_core.messages import ToolMessage
from langchain_core.tools import tool
from langchain_openai import ChatOpenAI
from langgraph.checkpoint.memory import InMemorySaver
from langchain_mcp_adapters.client import MultiServerMCPClient

from finops_agent.prompts.finops_sysprompt import FINOPS_SYSTEM_PROMPT

load_dotenv(override=True)


# --------------------------------------------------
# Logging Configuration
# --------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout)
    ],
    force=True
)

logger = logging.getLogger(__name__)


# --------------------------------------------------
# Environment Variables
# --------------------------------------------------

load_dotenv(override=True)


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
# Pydantic Response Model
# --------------------------------------------------

class Report(BaseModel):
    answer: str = Field(description="The response")


# --------------------------------------------------
# Memory
# --------------------------------------------------

checkpointer = InMemorySaver()

# --------------------------------------------------
# MCP Client Configuration
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SERVER_PATH = (
    Path(__file__).resolve().parent
    / "mcp_client"
    / "server.py"
)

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

from datetime import datetime
from datetime import datetime
from zoneinfo import ZoneInfo
from langchain_core.tools import tool

@tool
def current_time():
    """Return the current date and time. Always use this result when answering questions about today's date or current time."""
    now = datetime.now(ZoneInfo("Europe/Helsinki"))
    return now.isoformat(timespec="seconds")

# --------------------------------------------------
# LLM Model
# --------------------------------------------------

model = ChatOpenAI(
    model=os.getenv("MODEL"),
    base_url=os.getenv("base_url"),
    api_key=os.getenv("api_key")
)


# --------------------------------------------------
# Global Agent
# --------------------------------------------------

agent = None


# --------------------------------------------------
# Async Agent Initialization
# --------------------------------------------------

async def initialize_agent():

    global agent

    logger.info("Initializing FinOps agent...")

    # ------------------------------------------
    # Retrieve MCP tools
    # ------------------------------------------

    #mcp_tools = await client.get_tools()

    logger.info("Starting MCP tool discovery...")

    try:
        mcp_tools = await client.get_tools()

        logger.info("MCP tools loaded successfully: %s", len(mcp_tools))

        for tool in mcp_tools:
            logger.info("Loaded MCP tool: %s", tool.name)

    except Exception as exc:
        logger.exception("MCP initialization failed")

        if isinstance(exc, BaseExceptionGroup):
            for error in exc.exceptions:
                logger.error("Nested MCP error: %r", error)

        raise


    logger.info("Available MCP tools:")

    for tool in mcp_tools:
        logger.info("- %s: %s", tool.name, tool.description)

    # Initialize agent with regular and MCP tools
    agent = create_agent(
        model=model,
        system_prompt=FINOPS_SYSTEM_PROMPT,
        tools=[
            *mcp_tools,
            current_time
        ],
        #checkpointer=checkpointer,
        middleware=[
            log_tool_call
        ],
        response_format=Report
    )

    logger.info("FinOps agent initialized successfully")

    # Display agent graph
    print(agent.get_graph().draw_mermaid())

    return agent


# --------------------------------------------------
# Gradio Chat Function
# --------------------------------------------------

async def appInit(message, history, thread_id):

    if agent is None:
        raise RuntimeError("Agent has not been initialized.")

    config = {
        "configurable": {
            "thread_id": thread_id
        }
    }

    # Invoke agent asynchronously
    result = await agent.ainvoke(
        {
            "messages": [
                {
                    "role": "user",
                    "content": message
                }
            ]
        },
        config=config
    )

    print(
        "----------- Debugging ---------------------"
    )

    for msg in result["messages"]:

        print(
            f"\nType: {msg.type} Content: {msg.content}"
        )

    return result["structured_response"].answer


# --------------------------------------------------
# Main Application
# --------------------------------------------------

async def main():

    # Initialize agent before launching Gradio
    await initialize_agent()

    # Launch Gradio application
    demo = gr.ChatInterface(
        fn=appInit,
        additional_inputs=[
            gr.Textbox(
                value=str(uuid.uuid4()),
                visible=False
            )
        ],
        cache_examples=False,
        title="FinOps Agent",
        description="Help you optimize your cloud cost",
        chatbot=gr.Chatbot(show_label=False),
    )

    demo.launch(
        theme=gr.themes.Base(),
        share=True
    )


if __name__ == "__main__":
    asyncio.run(main())
