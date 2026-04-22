from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from contextlib import asynccontextmanager
from pydantic import BaseModel
from typing import Optional
import uuid
import json
from fastapi import APIRouter, FastAPI, HTTPException, Request, status
from fastapi.responses import JSONResponse, StreamingResponse

# from agno.agent import Agent
# from agno.models.openai import OpenAIResponses

from dotenv import load_dotenv
load_dotenv(override=True)

from database import db
from graph_v2 import create_graph
app_graph = create_graph()


class QueryRequest(BaseModel):
    query: str
    thread_id: Optional[str]

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Load the database pool
    await db.connect()
    yield
    # Close the database pool
    await db.disconnect()

app = FastAPI(lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],      # Allows all origins
    allow_credentials=True,   # Allows cookies and auth headers
    allow_methods=["*"],      # Allows all methods (GET, POST, etc.)
    allow_headers=["*"],      # Allows all headers
)

@app.get("/")
async def root():
    return {"message": "Urbanic Data Analytics API"}


@app.post("/analytics")
async def get_analytics(
    request: Request,
    data: QueryRequest
):
    # generate subprocess ["pricing", "fulfillment", "return_refund", "payments", "loyalty", "reconciliation", "qc"]
    thread_id = str(uuid.uuid4())
    config = {"configurable": {"thread_id": thread_id}}
    input_state = {
        "user_query": data.query, 
        "thread_id": data.thread_id,
        "iterations": 0
    }
    print(input_state)

    user_query = data.query
    # 1. Define an internal generator function
    async def event_streamer():
        try:
            # Use .astream for async compatibility with FastAPI
            async for chunk in app_graph.astream(
                input_state, 
                config, 
                stream_mode="updates"
            ):
                # LangGraph 'updates' mode returns a dict: {node_name: {state_updates}}
                # We stringify it for the SSE format
                print(chunk)
                data = json.dumps(chunk)
                yield f"data: {data}\n\n"
                
        except Exception as e:
            yield f"data: {json.dumps({'error': str(e)})}\n\n"    
    
    # 2. Return the generator wrapped in StreamingResponse
    return StreamingResponse(
        event_streamer(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no", # Critical for Nginx/Proxies
        }
    )    

    
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8333)
