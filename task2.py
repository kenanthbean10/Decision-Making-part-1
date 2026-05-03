import asyncio
import spade
import py_trees
from spade.agent import Agent
from spade.behaviour import CyclicBehaviour
from spade.message import Message


# ============================================================
# Blackboard – shared memory
# ============================================================
class Blackboard:
    def __init__(self):
        self.discovered_sellers = []      # list of seller bare JIDs
        self.received_quotes = {}         # {seller: price}
        self.selected_seller = None
        self.purchase_history = []        # list of {'seller':..., 'price':...}
        self.has_item = False
        self.purchase_done = False
        self.pending_action = None        # {'type': 'request_quote', 'target': jid} or buy
        self.current_quote_target = None
        self.quote_requested_for = set()
        self.buy_requested = False
        self.wait_ticks = 0
        self.wait_required = 5           # wait 5 ticks (seconds)


# ============================================================
# Custom decorator: repeat child until it returns FAILURE
# ============================================================
class RepeatUntilFailure(py_trees.decorators.Decorator):
    def __init__(self, child):
        super().__init__(name="RepeatUntilFailure", child=child)
        self.completed = False

    def update(self):
        if self.completed:
            return py_trees.common.Status.SUCCESS
        status = self.decorated.update()
        if status == py_trees.common.Status.FAILURE:
            self.completed = True
            return py_trees.common.Status.SUCCESS
        elif status == py_trees.common.Status.SUCCESS:
            self.decorated.initialise()
            return py_trees.common.Status.RUNNING
        else:
            return py_trees.common.Status.RUNNING

    def initialise(self):
        super().initialise()
        self.completed = False


# ============================================================
# Seller Agent (improves quote after 3 seconds)
# ============================================================
class SellerBehaviour(CyclicBehaviour):
    async def run(self):
        msg = await self.receive(timeout=1)
        if not msg:
            return
        print(f"[Seller {self.agent.jid}] Received: {msg.body}")
        if msg.body == "quote_request":
            reply = msg.make_reply()
            reply.body = f"quote:{self.agent.current_quote}"
            await self.send(reply)
            print(f"[Seller {self.agent.jid}] Sent quote {self.agent.current_quote}")
        elif msg.body == "buy_request":
            reply = msg.make_reply()
            reply.body = "purchase_ok"
            await self.send(reply)
            print(f"[Seller {self.agent.jid}] Sold item for {self.agent.current_quote}")


class SellerAgent(Agent):
    def __init__(self, jid, password, initial_quote, improved_quote=None, delay=0):
        super().__init__(jid, password)
        self.current_quote = initial_quote
        self.improved_quote = improved_quote
        self.delay = delay

    async def setup(self):
        print(f"[Seller {self.jid}] Started with quote {self.current_quote}")
        self.add_behaviour(SellerBehaviour())
        if self.improved_quote is not None and self.delay > 0:
            asyncio.create_task(self._improve_quote_later())

    async def _improve_quote_later(self):
        await asyncio.sleep(self.delay)
        self.current_quote = self.improved_quote
        print(f"[Seller {self.jid}] *** IMPROVED QUOTE to {self.current_quote} ***")


# ============================================================
# Behaviour Tree Nodes (all use blackboard)
# ============================================================
class CheckLocalStock(py_trees.behaviour.Behaviour):
    def __init__(self, blackboard, name="CheckLocalStock"):
        super().__init__(name)
        self.blackboard = blackboard

    def update(self):
        if self.blackboard.has_item:
            print("[BT] Item already in local stock.")
            return py_trees.common.Status.SUCCESS
        print("[BT] Item not in local stock.")
        return py_trees.common.Status.FAILURE


class DiscoverSellers(py_trees.behaviour.Behaviour):
    def __init__(self, blackboard, seller_jids, name="DiscoverSellers"):
        super().__init__(name)
        self.blackboard = blackboard
        self.seller_jids = seller_jids

    def update(self):
        if self.blackboard.discovered_sellers:
            print("[BT] Sellers already discovered.")
            return py_trees.common.Status.SUCCESS
        if not self.seller_jids:
            print("[BT] No sellers configured.")
            return py_trees.common.Status.FAILURE
        self.blackboard.discovered_sellers = [s.split('@')[0] for s in self.seller_jids]
        print(f"[BT] Discovered sellers: {self.blackboard.discovered_sellers}")
        return py_trees.common.Status.SUCCESS


class RequestAllQuotes(py_trees.behaviour.Behaviour):
    def __init__(self, blackboard, name="RequestAllQuotes"):
        super().__init__(name)
        self.blackboard = blackboard
        self.pending_sellers = []

    def initialise(self):
        if not self.blackboard.discovered_sellers:
            return
        self.pending_sellers = self.blackboard.discovered_sellers.copy()
        # CRITICAL: Clear old quotes to force fresh requests
        self.blackboard.received_quotes = {}
        self.blackboard.quote_requested_for = set()
        self.blackboard.pending_action = None
        self.blackboard.current_quote_target = None
        print("[BT] Starting new quote request round.")

    def update(self):
        if not self.blackboard.discovered_sellers:
            return py_trees.common.Status.FAILURE
        if len(self.blackboard.received_quotes) == len(self.blackboard.discovered_sellers):
            print(f"[BT] All quotes received: {self.blackboard.received_quotes}")
            return py_trees.common.Status.SUCCESS
        if self.blackboard.pending_action is not None:
            return py_trees.common.Status.RUNNING
        for seller in self.pending_sellers:
            if seller not in self.blackboard.quote_requested_for:
                self.blackboard.quote_requested_for.add(seller)
                self.blackboard.pending_action = {"type": "request_quote", "target": seller}
                self.blackboard.current_quote_target = seller
                print(f"[BT] Requesting quote from {seller}")
                return py_trees.common.Status.RUNNING
        return py_trees.common.Status.RUNNING


class SelectBestSeller(py_trees.behaviour.Behaviour):
    def __init__(self, blackboard, name="SelectBestSeller"):
        super().__init__(name)
        self.blackboard = blackboard

    def update(self):
        if not self.blackboard.received_quotes:
            return py_trees.common.Status.FAILURE
        best = min(self.blackboard.received_quotes.items(), key=lambda x: x[1])
        self.blackboard.selected_seller = best[0]
        print(f"[BT] Selected seller {best[0]} with quote {best[1]}")
        return py_trees.common.Status.SUCCESS


class ReplanIfBetterQuote(py_trees.behaviour.Behaviour):
    def __init__(self, blackboard, name="ReplanIfBetterQuote"):
        super().__init__(name)
        self.blackboard = blackboard

    def update(self):
        if not self.blackboard.selected_seller or not self.blackboard.received_quotes:
            return py_trees.common.Status.FAILURE
        current_best = min(self.blackboard.received_quotes.items(), key=lambda x: x[1])
        current_selected_quote = self.blackboard.received_quotes.get(self.blackboard.selected_seller)
        if current_best[1] < current_selected_quote:
            print(f"[BT] *** REPLAN: Better quote from {current_best[0]} ({current_best[1]} < {current_selected_quote}) ***")
            self.blackboard.selected_seller = current_best[0]
        else:
            print("[BT] No better quote found in this round.")
        return py_trees.common.Status.SUCCESS


class IncrementWaitCounter(py_trees.behaviour.Behaviour):
    def __init__(self, blackboard, name="IncrementWaitCounter"):
        super().__init__(name)
        self.blackboard = blackboard

    def update(self):
        self.blackboard.wait_ticks += 1
        if self.blackboard.wait_ticks < self.blackboard.wait_required:
            print(f"[BT] Waiting... (tick {self.blackboard.wait_ticks}/{self.blackboard.wait_required})")
            return py_trees.common.Status.SUCCESS
        else:
            print("[BT] Wait period over – ready to buy.")
            return py_trees.common.Status.FAILURE


class BuyItem(py_trees.behaviour.Behaviour):
    def __init__(self, blackboard, name="BuyItem"):
        super().__init__(name)
        self.blackboard = blackboard

    def initialise(self):
        self.blackboard.buy_requested = False

    def update(self):
        if self.blackboard.has_item:
            return py_trees.common.Status.SUCCESS
        if not self.blackboard.selected_seller:
            return py_trees.common.Status.FAILURE
        if self.blackboard.purchase_done:
            self.blackboard.has_item = True
            price = self.blackboard.received_quotes[self.blackboard.selected_seller]
            self.blackboard.purchase_history.append({
                'seller': self.blackboard.selected_seller,
                'price': price
            })
            print(f"[BT] Purchase completed from {self.blackboard.selected_seller} at {price}. History: {self.blackboard.purchase_history}")
            return py_trees.common.Status.SUCCESS
        if not self.blackboard.buy_requested:
            self.blackboard.pending_action = {"type": "buy_item", "target": self.blackboard.selected_seller}
            self.blackboard.buy_requested = True
            print(f"[BT] Scheduling purchase from {self.blackboard.selected_seller}")
            return py_trees.common.Status.RUNNING
        return py_trees.common.Status.RUNNING


# ============================================================
# Buyer Agent with Behaviour Tree
# ============================================================
class BuyerDecisionBehaviour(CyclicBehaviour):
    async def on_start(self):
        self.agent.blackboard = Blackboard()

        # Build tree
        root = py_trees.composites.Selector(name="AcquireItem", memory=False)
        market_seq = py_trees.composites.Sequence(name="MarketPath", memory=True)

        # Sequence that runs repeatedly until wait is over
        quote_loop_seq = py_trees.composites.Sequence(name="QuoteLoop", memory=True)
        quote_loop_seq.add_children([
            RequestAllQuotes(self.agent.blackboard),
            SelectBestSeller(self.agent.blackboard),
            ReplanIfBetterQuote(self.agent.blackboard),
            IncrementWaitCounter(self.agent.blackboard)
        ])

        repeat_until_ready = RepeatUntilFailure(child=quote_loop_seq)

        market_seq.add_children([
            DiscoverSellers(self.agent.blackboard, self.agent.known_sellers),
            repeat_until_ready,
            BuyItem(self.agent.blackboard)
        ])

        root.add_children([
            CheckLocalStock(self.agent.blackboard),
            market_seq
        ])

        self.tree = py_trees.trees.BehaviourTree(root)
        print("[Buyer] Behaviour tree initialised with blackboard and dynamic replanning.")
        print(f"[Buyer] Will wait {self.agent.blackboard.wait_required} seconds before buying to allow late better quotes.")

    async def run(self):
        bb = self.agent.blackboard

        # Execute pending actions
        if bb.pending_action:
            action = bb.pending_action
            if action["type"] == "request_quote":
                msg = Message(to=f"{action['target']}@localhost")
                msg.body = "quote_request"
                await self.send(msg)
                print(f"[Buyer] Sent quote request to {action['target']}")
                bb.pending_action = None
            elif action["type"] == "buy_item":
                msg = Message(to=f"{action['target']}@localhost")
                msg.body = "buy_request"
                await self.send(msg)
                print(f"[Buyer] Sent buy request to {action['target']}")
                bb.pending_action = None

        # Receive and process messages
        msg = await self.receive(timeout=0.5)
        if msg:
            print(f"[Buyer] Received: {msg.body} from {msg.sender}")
            if msg.body.startswith("quote:"):
                price = int(msg.body.split(":")[1])
                seller = str(msg.sender).split('@')[0]
                bb.received_quotes[seller] = price
                print(f"[Buyer] Stored quote {price} from {seller}")
            elif msg.body == "purchase_ok":
                seller = str(msg.sender).split('@')[0]
                price = bb.received_quotes.get(seller)
                bb.purchase_done = True
                print(f"[Buyer] Purchase confirmed from {seller} at {price}")

        self.tree.tick()

        if bb.has_item:
            print("[Buyer] Goal achieved. Exiting.")
            await self.agent.stop()


class BuyerAgent(Agent):
    def __init__(self, jid, password, known_sellers):
        super().__init__(jid, password)
        self.known_sellers = known_sellers

    async def setup(self):
        print("[Buyer] Starting...")
        self.add_behaviour(BuyerDecisionBehaviour())


# ============================================================
# Main
# ============================================================
async def main():
    password = "password"

    sellerA = SellerAgent("sellerA@localhost", password, initial_quote=50, improved_quote=30, delay=3)
    sellerB = SellerAgent("sellerB@localhost", password, initial_quote=45, improved_quote=None, delay=0)
    buyer = BuyerAgent("buyer@localhost", password, known_sellers=["sellerA@localhost", "sellerB@localhost"])

    await sellerA.start(auto_register=True)
    await sellerB.start(auto_register=True)
    await buyer.start(auto_register=True)

    await asyncio.sleep(20)

    for a in (buyer, sellerA, sellerB):
        if a.is_alive():
            await a.stop()


if __name__ == "__main__":
    spade.run(main())