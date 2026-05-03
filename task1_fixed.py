import asyncio
import random
import time
import datetime
import subprocess
import json
import csv
import logging
from logging.handlers import RotatingFileHandler

import spade
from spade.agent import Agent
from spade.behaviour import FSMBehaviour, State, CyclicBehaviour
from spade.message import Message

# ---------------- CONFIG ----------------
NUM_EPISODES = 20
WORKER_NAMES = ["worker1", "worker2", "worker3"]
MANAGER_NAME = "manager"
DOMAIN = "127.0.0.1"
PASSWORD = "password"

# Faults enabled for simulation
# "no_reply" -> worker ignores task_request
# "hang" -> worker accepts task_request but does NOT send work_done (simulated by skipping reply)
# "none" -> normal behavior
# distribution: 60% none, 20% no_reply, 20% hang
# ----------------------------------------

# ---------------- LOGGING SETUP ----------------
logger = logging.getLogger("task_sim")
logger.setLevel(logging.INFO)
fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")

# console handler
ch = logging.StreamHandler()
ch.setFormatter(fmt)
logger.addHandler(ch)

# rotating file handler
fh = RotatingFileHandler("task_sim.log", maxBytes=2_000_000, backupCount=3, encoding="utf-8")
fh.setFormatter(fmt)
logger.addHandler(fh)

# NDJSON file for immediate persistence of events
NDJSON_FILE = "task_log.ndjson"
JSON_FILE = "task_log.json"
CSV_FILE = "task_log.csv"

def persist_event(agent, event):
    """
    Persist an event immediately to NDJSON and keep it in agent.log.
    event: dict
    """
    # ensure agent has a log list
    if not hasattr(agent, "log"):
        agent.log = []
    agent.log.append(event)
    # append to NDJSON
    try:
        with open(NDJSON_FILE, "a", encoding="utf-8") as f:
            f.write(json.dumps(event, ensure_ascii=False) + "\n")
    except Exception as e:
        logger.warning(f"Failed to persist event to NDJSON: {e}")

def now_ts():
    return datetime.datetime.now().isoformat()

# ---------------------------------------------------------
# EJABBERD ACCOUNT REGISTRATION (best-effort)
# ---------------------------------------------------------
def register_account(username):
    try:
        subprocess.run(
            ["docker", "exec", "ejabberd", "bin/ejabberdctl", "register", username, "localhost", PASSWORD],
            capture_output=True, check=False
        )
    except Exception:
        # non-fatal; accounts may already exist
        pass

for w in WORKER_NAMES:
    register_account(w)
register_account(MANAGER_NAME)

WORKER_JIDS = [f"{name}@localhost" for name in WORKER_NAMES]
MANAGER_JID = f"{MANAGER_NAME}@localhost"

# ---------------------------------------------------------
# WORKER
# ---------------------------------------------------------
class WorkerBehaviour(CyclicBehaviour):
    async def run(self):
        msg = await self.receive(timeout=2)
        if not msg:
            return

        # Minimal debug: show incoming message
        logger.info(f"[{self.agent.worker_name}] GOT: {getattr(msg,'body',None)}")

        fault = random.choice(["none", "none", "none", "no_reply", "hang"])

        if msg.body == "task_request":
            if fault == "no_reply":
                logger.info(f"[{self.agent.worker_name}] NO REPLY fault (skipping reply)")
                return

            # Accept the task
            reply = msg.make_reply()
            reply.body = "task_accepted"
            await self.send(reply)
            logger.info(f"[{self.agent.worker_name}] task_accepted")

        elif msg.body == "do_work":
            # Simulate hang by accepting earlier but not replying here.
            # Instead of awaiting forever (which leaves pending tasks), we simply skip sending work_done.
            if fault == "hang":
                logger.info(f"[{self.agent.worker_name}] HANG fault (accept earlier, now not completing)")
                # Do not send work_done; return to allow behaviour to continue without blocking.
                return

            # Normal completion
            await asyncio.sleep(0.5)
            reply = msg.make_reply()
            reply.body = "work_done"
            await self.send(reply)
            logger.info(f"[{self.agent.worker_name}] work_done")

class WorkerAgent(Agent):
    def __init__(self, jid, password, worker_name):
        super().__init__(jid, password, verify_security=False)
        self.worker_name = worker_name
        self.log = []

    async def setup(self):
        # Avoid STARTTLS negotiation issues with some ejabberd images
        try:
            self.client.force_starttls = False
        except Exception:
            pass
        self.add_behaviour(WorkerBehaviour())
        logger.info(f"[{self.worker_name}] WorkerAgent started")

# ---------------------------------------------------------
# MANAGER FSM
# ---------------------------------------------------------
class ManagerAgent(Agent):
    def __init__(self, jid, password, worker_jids):
        super().__init__(jid, password, verify_security=False)
        self.worker_jids = worker_jids
        self.log = []
        self.episode = 0
        self.current_worker = None
        self.retries = 0
        self.start_time = 0
        self.tried_workers = set()

    async def setup(self):
        try:
            self.client.force_starttls = False
        except Exception:
            pass

        fsm = ManagerFSM()
        fsm.add_state("IDLE", IdleState(), initial=True)
        fsm.add_state("NEGOTIATE", NegotiateState())
        fsm.add_state("EXECUTE", ExecuteState())
        fsm.add_state("RETRY", RetryState())
        fsm.add_state("REASSIGN", ReassignState())
        fsm.add_state("ABORT", AbortState())

        fsm.add_transition("IDLE", "NEGOTIATE")
        fsm.add_transition("NEGOTIATE", "EXECUTE")
        fsm.add_transition("NEGOTIATE", "REASSIGN")
        fsm.add_transition("EXECUTE", "IDLE")
        fsm.add_transition("EXECUTE", "RETRY")
        fsm.add_transition("RETRY", "NEGOTIATE")
        fsm.add_transition("RETRY", "REASSIGN")
        fsm.add_transition("REASSIGN", "NEGOTIATE")
        fsm.add_transition("REASSIGN", "ABORT")
        fsm.add_transition("ABORT", "IDLE")

        self.add_behaviour(fsm)
        logger.info("[Manager] ManagerAgent started")

# ---------------------------------------------------------
# STATES
# ---------------------------------------------------------
class IdleState(State):
    async def run(self):
        if self.agent.episode >= NUM_EPISODES:
            logger.info("\n[Manager] All episodes completed. Stopping.")
            await self.agent.stop()
            return

        self.agent.episode += 1
        self.agent.retries = 0
        self.agent.tried_workers = set()
        self.agent.current_worker = random.choice(self.agent.worker_jids)
        self.agent.start_time = time.time()

        logger.info(f"\n=== Episode {self.agent.episode} ===")
        evt = {
            "episode": self.agent.episode,
            "event": "worker_selected",
            "worker": self.agent.current_worker,
            "timestamp": now_ts()
        }
        persist_event(self.agent, evt)

        self.set_next_state("NEGOTIATE")

class NegotiateState(State):
    async def run(self):
        w = self.agent.current_worker
        logger.info(f"[Manager] Negotiating with {w}")

        # Mark this worker as tried for this episode
        self.agent.tried_workers.add(w)

        msg = Message(to=w, body="task_request")
        await self.send(msg)
        logger.info(f"[Manager] SENT task_request to {w}")

        try:
            # Wait for reply; only accept replies from the expected worker
            reply = await asyncio.wait_for(self.receive(timeout=3), timeout=3)
            if reply and reply.body == "task_accepted" and str(reply.sender) == w:
                logger.info(f"[Manager] {w} accepted")
                self.set_next_state("EXECUTE")
                return
            else:
                # If reply came from someone else or body mismatch, ignore and treat as no reply
                logger.info(f"[Manager] NEGOTIATE: unexpected reply or sender {getattr(reply,'sender',None)} body={getattr(reply,'body',None)}")
        except asyncio.TimeoutError:
            logger.info(f"[Manager] NEGOTIATE: timeout waiting for reply from {w}")

        # If we reach here, negotiation failed for this worker
        logger.info(f"[Manager] {w} failed to reply")
        evt = {
            "episode": self.agent.episode,
            "worker": w,
            "event": "negotiation_failed",
            "cause": "no_reply",
            "action": "reassign",
            "timestamp": now_ts()
        }
        persist_event(self.agent, evt)

        # If all workers tried, abort the episode
        if set(self.agent.worker_jids) <= self.agent.tried_workers:
            logger.info("[Manager] All workers tried for this episode -> aborting")
            self.set_next_state("ABORT")
        else:
            self.set_next_state("REASSIGN")

class ExecuteState(State):
    async def run(self):
        w = self.agent.current_worker
        logger.info(f"[Manager] Executing on {w}")

        msg = Message(to=w, body="do_work")
        await self.send(msg)
        logger.info(f"[Manager] SENT do_work to {w}")

        try:
            reply = await asyncio.wait_for(self.receive(timeout=5), timeout=5)
            if reply and reply.body == "work_done" and str(reply.sender) == w:
                duration = time.time() - self.agent.start_time
                logger.info(f"[Manager] Success in {duration:.2f}s")
                evt = {
                    "episode": self.agent.episode,
                    "worker": w,
                    "event": "success",
                    "status": "success",
                    "time": duration,
                    "timestamp": now_ts()
                }
                persist_event(self.agent, evt)
                self.set_next_state("IDLE")
                return
            else:
                logger.info(f"[Manager] EXECUTE: unexpected reply or sender {getattr(reply,'sender',None)} body={getattr(reply,'body',None)}")
        except asyncio.TimeoutError:
            logger.info(f"[Manager] EXECUTE: timeout waiting for work_done from {w}")

        # Execution failed (hang or no reply)
        logger.info(f"[Manager] {w} failed to complete")
        evt = {
            "episode": self.agent.episode,
            "worker": w,
            "event": "execution_failed",
            "cause": "hang_or_no_reply",
            "action": "retry_or_reassign",
            "timestamp": now_ts()
        }
        persist_event(self.agent, evt)

        self.set_next_state("RETRY")

class RetryState(State):
    async def run(self):
        self.agent.retries += 1
        if self.agent.retries <= 2:
            logger.info(f"[Manager] Retry {self.agent.retries} for {self.agent.current_worker}")
            # small backoff to avoid immediate re-negotiation storms
            await asyncio.sleep(0.5)
            self.set_next_state("NEGOTIATE")
        else:
            logger.info("[Manager] Max retries reached")
            # mark current worker as tried so reassign won't pick it again this episode
            self.agent.tried_workers.add(self.agent.current_worker)
            self.set_next_state("REASSIGN")

class ReassignState(State):
    async def run(self):
        available = [w for w in self.agent.worker_jids if w not in self.agent.tried_workers]
        if available:
            self.agent.current_worker = random.choice(available)
            self.agent.retries = 0
            logger.info(f"[Manager] Reassigned to {self.agent.current_worker}")
            evt = {
                "episode": self.agent.episode,
                "event": "reassigned",
                "worker": self.agent.current_worker,
                "timestamp": now_ts()
            }
            persist_event(self.agent, evt)
            # small backoff before negotiating with new worker
            await asyncio.sleep(0.2)
            self.set_next_state("NEGOTIATE")
        else:
            logger.info("[Manager] No other untried worker left")
            self.set_next_state("ABORT")

class AbortState(State):
    async def run(self):
        logger.info("[Manager] Episode aborted")
        evt = {
            "episode": self.agent.episode,
            "event": "abort",
            "status": "abort",
            "timestamp": now_ts()
        }
        persist_event(self.agent, evt)
        self.set_next_state("IDLE")

# ---------------------------------------------------------
# REPORT
# ---------------------------------------------------------
class ManagerFSM(FSMBehaviour):
    async def on_end(self):
        # When FSM ends, write aggregated JSON and CSV from the in-memory log
        log = self.agent.log
        total = NUM_EPISODES
        successes = [e for e in log if e.get("event") == "success"]
        aborts = [e for e in log if e.get("event") == "abort"]
        reassigns = [e for e in log if e.get("event") == "reassigned"]

        success_rate = len(successes) / total * 100 if total else 0
        avg_time = sum(e["time"] for e in successes) / len(successes) if successes else 0
        recovery_rate = len(successes) / (len(successes) + len(aborts)) * 100 if (len(successes) + len(aborts)) else 0

        logger.info("\n" + "="*50)
        logger.info("SIMULATION REPORT")
        logger.info("="*50)
        logger.info(f"Task completion rate: {success_rate:.2f}%")
        logger.info(f"Average completion time: {avg_time:.2f}s")
        logger.info(f"Number of reassignments: {len(reassigns)}")
        logger.info(f"Failure recovery success rate: {recovery_rate:.2f}%")
        logger.info("="*50)

        # Save JSON
        try:
            with open(JSON_FILE, "w", encoding="utf-8") as f:
                json.dump(log, f, indent=2, ensure_ascii=False)
            logger.info(f"[Manager] Saved full log to {JSON_FILE}")
        except Exception as e:
            logger.warning(f"Failed to write JSON log: {e}")

        # Save CSV
        try:
            if log:
                keys = sorted({k for e in log for k in e.keys()})
                with open(CSV_FILE, "w", newline="", encoding="utf-8") as f:
                    writer = csv.DictWriter(f, fieldnames=keys)
                    writer.writeheader()
                    writer.writerows(log)
                logger.info(f"[Manager] Saved CSV to {CSV_FILE}")
        except Exception as e:
            logger.warning(f"Failed to write CSV log: {e}")

# ---------------------------------------------------------
# MAIN
# ---------------------------------------------------------
async def main():
    workers = []
    for jid in WORKER_JIDS:
        w = WorkerAgent(jid, PASSWORD, jid.split('@')[0])
        await w.start()
        workers.append(w)
        await asyncio.sleep(0.2)

    manager = ManagerAgent(MANAGER_JID, PASSWORD, WORKER_JIDS)
    await manager.start()

    try:
        while manager.is_alive():
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        pass

    for w in workers:
        await w.stop()

if __name__ == "__main__":
    spade.run(main())
