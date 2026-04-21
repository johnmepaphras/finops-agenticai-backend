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

from langchain_core.load import dumps
from langchain.agents.structured_output import ToolStrategy
from langchain_core.messages import HumanMessage, SystemMessage
from langchain_openai import AzureChatOpenAI
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END, StateGraph
from langchain.agents import create_agent

from pydantic import BaseModel, Field

from analytics import get_pricing_analytics, \
    get_fulfillment_analytics, get_return_refund_analytics, \
        get_payments_analytics, get_loyalty_analytics,\
            get_reconciliation_analytics, get_qc_analytics

tools = [get_pricing_analytics, \
    get_fulfillment_analytics, get_return_refund_analytics, \
        get_payments_analytics, get_loyalty_analytics,\
            get_reconciliation_analytics, get_qc_analytics]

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

    analytics_result: str
    analytics_report: str


model = AzureChatOpenAI(
    azure_deployment=os.getenv('AZURE_DEPLOYMENT'),
    api_version="2024-06-01",  # anything for now
    temperature=1,
    max_tokens=3000,
    timeout=30,
    max_retries=2,

)

class Result(BaseModel):
    result: str = Field(description="The analytics result in clean valid formatted markdown format tables")


async def analytics_pipe(state: AgentState):
    system_prompt = """ You are an ecommerce analytics expert with different tools.
    You can perform analytics on CRM, and WMS data using the available tools.
    Only return the data as tables in markdown format.
    """
    print('in analytics_pipe')

    # model_with_tools = model.bind_tools(tools)
    messages = [
        # SystemMessage(content=system_prompt),
        HumanMessage(content=state["user_query"]),
    ]

    print('invoking ....')

    model_with_tools = create_agent(
        model,
        tools,
        system_prompt=system_prompt,
        response_format=ToolStrategy(Result)
    )

    messages_dict = {
        "messages": state["user_query"]
    }

    try:
        response = await model_with_tools.ainvoke(messages_dict, tool_choice='required')
        # response = await model_with_tools.ainvoke(messages, tool_choice='required')
    except Exception as err:
        print(err)

    # with open("data.json", "w") as outfile:
        # outfile.write(dumps(response))
    # print('written file')

    # print(response)
    # print(25*'$$$')
    # print(response['messages'][-1])
    # print(response['structured_response'])
    # print(25*'===')
    # data = response.tool_calls[0]['args']
    # data = response['messages'][-1].content
    data = response['structured_response']
    print(data)
    print(25*'***')

    return {
        "analytics_result": data.result
    }

class Report(BaseModel):
    report: str = Field(description="The report in clean valid formatted markdown format")


async def write_report(state: AgentState):
    system_prompt = """ You are an expert report writer for business owners and analyts based on the input data.
    Make sure that all data is presented in clean tables, with eaccurate business explanations.
    And also action items that need to be performed based on the data.
    Ths data corresponse to ecommerce, CRM and WMS.
    The output should be in clean valid markdown format.
    """
    print('IN WRITE REPORT')

    messages = [
        SystemMessage(content=system_prompt),
        HumanMessage(content=state["analytics_result"]),
    ]
    model_with_tools = model.bind_tools([Report], tool_choice='Report')

    try:
        response = await model_with_tools.ainvoke(messages)
    except Exception as err:
        print(err)
    
    print(28*'$$$')
    print(response)
    print(25*'===')
    data = response.tool_calls[0]['args']
    print(data)

    return {
        "analytics_report": data
    }    


def create_graph():
    workflow = StateGraph(AgentState)

    workflow.add_node("analytics_pipe", analytics_pipe)
    workflow.add_node("write_report", write_report)

    workflow.set_entry_point("analytics_pipe")

    workflow.add_edge("analytics_pipe", "write_report")
    workflow.add_edge("write_report", END)

    memory = InMemorySaver()
    graph = workflow.compile(checkpointer=memory)
    return graph
