import os
from langchain_openai import ChatOpenAI
from dotenv import load_dotenv

load_dotenv(override=True)

# --------------------------------------------------
# LLM Model
# --------------------------------------------------

model = ChatOpenAI(
    model=os.getenv("MODEL"),
    base_url=os.getenv("base_url"),
    api_key=os.getenv("api_key")
)
