
import asyncio

from langchain_mcp_adapters.client import MultiServerMCPClient


async def main():
    client = MultiServerMCPClient(
        {
            "startupjobs_finland": {
                "transport": "http",
                "url": "https://www.startupjobs.fi/ojcp/mcp",
            }            
        }
    )

    try:
        print("Connecting to Microsoft Learn MCP...")

        tools = await client.get_tools()

        print(f"\nNumber of tools loaded: {len(tools)}")

        for tool in tools:
            print(f"\nName: {tool.name}")
            print(f"Description: {tool.description}")

    except Exception as exc:
        print(f"\nERROR: {type(exc).__name__}: {exc}")


if __name__ == "__main__":
    asyncio.run(main())
