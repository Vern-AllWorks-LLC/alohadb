"""A chat agent with long-term memory: Claude + AlohaDB.

Before each answer the agent recalls what AlohaDB knows about the user
(agentmem_context) and puts it in the system prompt; after the conversation
it queues the transcript for background memory extraction
(agentmem_enqueue), so the next session starts with what was learned.

    pip install alohadb anthropic
    export ANTHROPIC_API_KEY=...            # or an `ant auth login` profile
    export ALOHADB_URL=http://db-host:8432  ALOHADB_API_KEY=ak_...
    python claude_memory_agent.py --user u42

Queued conversations become memories when the queue is processed: schedule it
in the database with agentmem_schedule() (pg_cronjobs), or call
agentmem_process_queue() from a worker.
"""

from __future__ import annotations

import argparse
import uuid
from typing import List

import anthropic
from anthropic.types import MessageParam

from alohadb import AlohaDB, AlohaDBError

MODEL = "claude-opus-5-5"
SYSTEM = (
    "You are a helpful assistant with long-term memory of this user. "
    "Use the remembered facts below when they are relevant; they may be outdated, "
    "so prefer what the user tells you now. Do not mention the memory system unless asked."
)


def system_prompt(memory_block: str) -> str:
    if not memory_block:
        return SYSTEM
    return f"{SYSTEM}\n\n<memories>\n{memory_block}\n</memories>"


def reply_text(response: anthropic.types.Message) -> str:
    return "".join(block.text for block in response.content if block.type == "text")


def chat(user_id: str) -> None:
    claude = anthropic.Anthropic()
    session_id = uuid.uuid4().hex[:12]
    db = AlohaDB(user_id=user_id, agent_id="claude-memory-agent")
    memory = db.memory.scoped(session_id=session_id)
    history: List[MessageParam] = []
    print("Chat with Claude (empty line to quit).")
    try:
        while True:
            user_text = input("you> ").strip()
            if not user_text:
                break
            # recall before answering (user-level memories are inherited by the session)
            try:
                context = memory.context(user_text, token_budget=800)
            except AlohaDBError as e:
                print(f"(memory unavailable: {e})")
                context = ""
            history.append({"role": "user", "content": user_text})
            response = claude.messages.create(
                model=MODEL,
                max_tokens=16000,
                system=system_prompt(context),
                messages=history,
            )
            answer = reply_text(response)
            history.append({"role": "assistant", "content": answer})
            print(f"claude> {answer}\n")
    finally:
        # queue the conversation for memory extraction (stored at the user level,
        # not the session, so future sessions see it)
        transcript = [{"role": m["role"], "content": m["content"]} for m in history
                      if isinstance(m["content"], str)]
        if transcript:
            try:
                qid = db.memory.enqueue(messages=transcript, source={"session": session_id, "model": MODEL})
                print(f"(conversation queued for memory extraction, queue id {qid})")
            except AlohaDBError as e:
                print(f"(could not queue the conversation: {e})")
        db.close()


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--user", required=True, help="memory scope: the end user's id")
    chat(ap.parse_args().user)
