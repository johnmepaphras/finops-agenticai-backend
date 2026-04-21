import asyncio
import json
import logging
import operator
import os
from datetime import datetime
from pprint import pprint
from typing import (
    Annotated,
    Any,
    AsyncGenerator,
    Dict,
    List,
    Literal,
    Optional,
    TypedDict,
    Union,
)

import pandas as pd
from fastapi import FastAPI, HTTPException
from fastapi.responses import StreamingResponse
from langchain_core.messages import HumanMessage, SystemMessage
from langchain_openai import AzureChatOpenAI
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, StateGraph
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import create_async_engine

from app.services.sql_data_serializer import serialize_sqlalchemy_result
from app.services.test_2 import SQL_SYSTEM_PROMPT

logger = logging.getLogger()

# Use async driver for MySQL
mysql_db_url = "mysql+aiomysql://root:ird43DsT0GKBqCXWroaODHzVUx5ACcc3AP4S3ZkrlKb6S5gEcBr7JiDuJV15v7BT@4.213.225.179:3306/default"
engine = create_async_engine(
    mysql_db_url,
    pool_size=10,          # Keeps 10 connections always ready
    max_overflow=20,       # Can spike to 30 if needed
    pool_recycle=3600,     # Refresh connections every hour (prevents stale timeouts)
    pool_pre_ping=True
)

model = AzureChatOpenAI(
    azure_deployment=os.getenv('AZURE_DEPLOYMENT'),
    api_version="2024-06-01",  # anything for now
    temperature=1,
    max_tokens=3000,
    timeout=30,
    max_retries=2,

)


model_fast = AzureChatOpenAI(
    azure_deployment='slikk-gpt4omini',
    api_version="2024-06-01",  # anything for now
    api_key='9489488c4bbd4e62b92e178a30b58abc',
    azure_endpoint='https://slikk-textgen.openai.azure.com/',
    temperature=1,
    max_tokens=3000,
    timeout=30,
    max_retries=2,
)

class AgentState(TypedDict):
    user_query: str
    scenario: str
    plan: str
    sql_query: str
    sql_result: List[Dict[str, Any]]
    summary: str
    actions: str
    error: str
    iterations: int
    is_confirmed: bool
    thread_id: str



class QueryAnalysis(BaseModel):
    scenario: Literal["fast_mover", "sales_drop", "margin_leak", "aging", "phantom", "cannibal", "attach", "launch", "adhoc"] = Field(description="The retail scenario category")
    plan: str = Field(description="Detailed step-by-step diagnostic and data retrieval plan")

async def analyse_query(state: AgentState):
    system_prompt = f"""
    You are a Retail Strategy Expert. Analyze the user query based on this DB Schema: {SQL_SYSTEM_PROMPT}.
    Identify which of the 8 scenarios this fits: [fast_mover, sales_drop, margin_leak, aging, phantom, cannibal, attach, launch, adhoc].
    Return a JSON object: {{"scenario": "string", "plan": "detailed step-by-step diagnostic plan"}}
    """
    logger.info("analyzing_query", query=state["user_query"])
    model_with_tools = model.bind_tools([QueryAnalysis])
    messages = [
        SystemMessage(content=system_prompt),
        HumanMessage(content=state["user_query"]),
    ]

    response = await model_with_tools.ainvoke(messages, tool_choice='required')
    data = response.tool_calls[0]['args']
    logger.debug("analyse_query_response", response=str(response))
    return {
        "scenario": data["scenario"],
        "plan": data["plan"],
        "is_confirmed": False,
        "iterations": 0,
        "error": None
    }


class SQLGeneration(BaseModel):
    sql_query: str = Field(description="The generated MySQL SELECT query")
    explanation: Optional[str] = Field(description="Brief logic behind the query")

class SQLValidation(BaseModel):
    is_valid: bool = Field(description="Whether the query is safe and syntactically correct")
    error_message: Optional[str] = Field(description="Detailed error if the query is invalid, otherwise null")


async def generate_sql(state: AgentState):
    system_prompt = f"""
    You are a MySQL Expert. Generate a single, optimized SELECT query.
    Schema: {SQL_SYSTEM_PROMPT}
    Plan to follow: {state['plan']}
    {f"Previous Error to fix: {state['error']}" if state.get('error') else ""}
    """
    model_with_tools = model.bind_tools([SQLGeneration], tool_choice='required')
    messages = [
        SystemMessage(content=system_prompt),
        HumanMessage(content=state["user_query"]),
    ]
    logger.info("generating_sql")

    response = await model_with_tools.ainvoke(messages)
    logger.debug("generate_sql_response", response=str(response))

    data = response.tool_calls[0]['args']
    return {"sql_query": data["sql_query"], "iterations": state["iterations"] + 1}

async def validate_sql(state: AgentState):
    system_prompt = """
    You are a SQL Auditor. Verify if the provided SQL is a valid MySQL SELECT query.
    Strictly ensure it does not contain DROP, DELETE, UPDATE, INSERT, or ALTER.
    """
    model_with_tools = model.bind_tools([SQLValidation])
    messages = [
        SystemMessage(content=system_prompt),
        HumanMessage(content=state["sql_query"]),
    ]
    response = await model_with_tools.ainvoke(messages, tool_choice='required')
    data = response.tool_calls[0]['args']
    logger.debug("validate_sql_response", response=str(response))

    if not data["is_valid"]:
        return {"error": data["error_message"]}
    return {"error": None}

async def execute_sql(state: AgentState):
    """
    Executes raw SQL asynchronously.
    
    Args:
        state: Dictionary containing 'sql_query' and optional 'query_params'
    """
    query_str = state["sql_query"]
    params = state.get("query_params", {})
    logger.info("executing_sql", sql=query_str[:100], params=params)

    if not query_str:
        return {"sql_result": None, "error": "No SQL query provided in state."}

    try:
        # Async connection using AsyncEngine
        async with engine.connect() as connection:
            # Using real execution logic but commented out as requested by code pattern
            result = await connection.execute(text(query_str), params)
            
            if not result.returns_rows:
                return {"sql_result": f"Success: {result.rowcount} rows affected."}

            MAX_ROWS = 50
            rows = result.fetchmany(MAX_ROWS + 1)
            if not rows:
                return {"sql_result": "No data found."}
            
            df = pd.DataFrame(rows, columns=result.keys())
            markdown_table = df.to_markdown(index=False)
            print(markdown_table)

            # For now keeping the dev markdown but ensuring the surrounding context is async
            markdown_table_dev = """
| STORE_CODE   |   Baseline_Profit |   Current_Profit |      Profit_Drop |   Total_Sales |   Txn_Count |   Margin_Pct |
|:-------------|------------------:|-----------------:|-----------------:|--------------:|------------:|-------------:|
| STORE28      |       9.423e+06   |      7.45399e+06 |      1.96901e+06 |   3.11225e+08 |       29919 |     0.030277 |
| STORE25      |       7.23521e+06 |      5.82088e+06 |      1.41432e+06 |   1.9153e+08  |       22957 |     0.037776 |
| STORE20      |       4.3676e+06  |      3.47727e+06 | 890327           |   1.66658e+08 |       17898 |     0.026207 |
            """

            return {
                "sql_result": markdown_table,
            }
    except SQLAlchemyError as e:
        # Log the full error for internal tracking
        logger.error(f"SQL execution failed: {str(e)}")
        
        # Return a sanitized error message to the state
        return {
            "sql_result": None,
        }

class Observation(BaseModel):
    """Summary based on the data, and the actions for the store owners"""
    summary: str = Field(..., description="The execute summary of the data")
    actions: str = Field(..., description="Detailed step-by-step action plan for the stores from a business perspective")


async def interpret_recommend(state: AgentState):
    user_query = state.get('user_query', '')
    sql_data = state.get('sql_result', 'No data found.')

    logger.info("interpreting_recommendations", query=user_query)
    
    system_prompt = f"""
        You are a Store Operations Consultant.
        User Query: {user_query}
        Data for Analysis: {sql_data}
    """

    model_with_tools = model.bind_tools([Observation])
    messages = [
        SystemMessage(content=system_prompt),
        HumanMessage(content="Analyze the data and provide the summary/actions via the Observation tool."),
    ]
    response = await model_with_tools.ainvoke(messages, tool_choice='required')
    logger.debug("interpret_recommend_response", response=str(response))

    if not response.tool_calls:
        return {"summary": "Error: Could not generate summary.", "actions": []}

    tool_args = response.tool_calls[0]['args']
    logger.info("completed_recommendations")

    return {"summary": tool_args.get('summary'), "actions": tool_args.get('actions')}


MAX_RETRIES = 3
def _router_logic(state: AgentState) -> Literal["generate_sql", "execute_sql", "interpret_recommend", END]:
    """
    Routes after validate_sql:
      - On error with retries remaining → regenerate SQL
      - On error with no retries left   → interpret_recommend (with error flag)
      - On success                      → execute_sql
    """
    error = state.get("error")
    iterations = state.get("iterations", 0)

    if error:
        if iterations < MAX_RETRIES:
            logger.warning("SQL validation failed (attempt %d/%d). Retrying. Error: %s", iterations, MAX_RETRIES, error,)
            return "generate_sql"
        else:
            logger.error("SQL validation failed after %d attempts. Returning user-friendly error. Error: %s", MAX_RETRIES, error,)
            return END

    return "execute_sql"

def create_graph():
    workflow = StateGraph(AgentState)

    workflow.add_node("analyse_query", analyse_query)
    workflow.add_node("generate_sql", generate_sql)
    workflow.add_node("validate_sql", validate_sql)
    workflow.add_node("execute_sql", execute_sql)
    workflow.add_node("interpret_recommend", interpret_recommend)

    workflow.set_entry_point("analyse_query")

    workflow.add_edge("analyse_query", "generate_sql")
    workflow.add_edge("generate_sql", "validate_sql")

    def router_logic(state: AgentState):
        if state["error"] and state["iterations"] < 3:
            return "generate_sql"
        if state["error"]:
            return END
        return "execute_sql"

    workflow.add_conditional_edges("validate_sql", _router_logic)
    workflow.add_edge("execute_sql", "interpret_recommend")
    workflow.add_edge("interpret_recommend", END)

    memory = InMemorySaver()
    graph = workflow.compile(checkpointer=memory) #, interrupt_before=["generate_sql"])
    return graph
