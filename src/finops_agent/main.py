import asyncio

from pydantic import BaseModel, Field

from langchain.agents import create_agent
from langgraph.checkpoint.memory import InMemorySaver
from finops_agent.prompts.finops_sysprompt import FINOPS_SYSTEM_PROMPT
from finops_agent.mcps.mcp_client import client, log_tool_call
from finops_agent.llm import model
from finops_agent.utils.tools import current_time
from finops_agent.ui import launch_ui

from finops_agent.utils.logger import get_logger

logger = get_logger(__name__)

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
# Async Agent Initialization
# --------------------------------------------------

async def initialize_agent():

    agent = None

    logger.info("Initializing FinOps agent...")
    try:
    # ------------------------------------------
    # Retrieve MCP tools
    # ------------------------------------------
        logger.info("Starting MCP tool discovery...") 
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



def make_chat_handler(agent):
    async def appInit(message, history, thread_id):
        config = {"configurable": {"thread_id": thread_id}}

        result = await agent.ainvoke(
            {"messages": [{"role": "user", "content": message}]},
            config=config,
        )
        return result["structured_response"].answer
    return appInit

# --------------------------------------------------
# Main Application
# --------------------------------------------------
async def main():
    agent = await initialize_agent()
    launch_ui(make_chat_handler(agent))


if __name__ == "__main__":
    asyncio.run(main())