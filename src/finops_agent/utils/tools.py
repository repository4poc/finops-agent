from datetime import datetime
from zoneinfo import ZoneInfo
from langchain_core.tools import tool

@tool
def current_time():
    """Return the current date and time. Always use this result when answering questions about today's date or current time."""
    now = datetime.now(ZoneInfo("Europe/Helsinki"))
    return now.isoformat(timespec="seconds")
