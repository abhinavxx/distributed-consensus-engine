import asyncio
import json
import sys
import os
from src.crypto_utils import CryptoManager

class ConsensusNode:
    def __init__(self, node_id: int, total_nodes: int = 5, mode: str = "A"):
        self.node_id = node_id
        self.total_nodes = total_nodes
        self.mode = mode 
        self.ledger = []
        self.log_file = f"ledger_node_{node_id}.json"
        self.crypto = CryptoManager(node_id)
        
        self.leader_id = -1
        self.is_leader = False
        
        self.peers = {i: f"node_{i}" for i in range(total_nodes - 1)}
        if node_id == 4:
            self.peers = {i: f"node_{i}" for i in range(4)}
        else:
            self.peers[4] = "adversary_node"

        self.highest_proposal_seen = -1
        self.accepted_proposal = -1
        self.accepted_value = None
        self.paxos_promises = {}
        self.paxos_accepts = {}

        self.pbft_stage = "IDLE"
        self.pbft_prepare_votes = {}
        self.pbft_commit_votes = {}

    async def start_server(self):
        server = await asyncio.start_server(self.handle_incoming_connection, '0.0.0.0', 5000 + self.node_id)
        print(f"[STARTUP] Node {self.node_id} active in Mode {self.mode}.")
        asyncio.create_task(self.run_heartbeat_loop())
        async with server:
            await server.serve_forever()

    async def handle_incoming_connection(self, reader, writer):
        data = await reader.read(8192)
        if not data: return
        try:
            message = json.loads(data.decode())
            await self.process_message(message)
        except Exception as e:
            print(f"Error handling network message: {e}")
        finally:
            writer.close()
            await writer.wait_closed()

    async def send_to_peer(self, peer_id: int, hostname: str, message: dict):
        try:
            reader, writer = await asyncio.open_connection(hostname, 5000 + peer_id)
            writer.write(json.dumps(message).encode())
            await writer.drain()
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass

    async def broadcast_message(self, message: dict):
        tasks = [self.send_to_peer(p_id, host, message) for p_id, host in self.peers.items()]
        await asyncio.gather(*tasks)

    async def run_heartbeat_loop(self):
        while True:
            await asyncio.sleep(2.0)
            if self.node_id == 0:
                self.is_leader = True
                self.leader_id = 0
                await self.broadcast_message({"type": "HEARTBEAT", "leader": self.node_id})

    async def process_message(self, msg: dict):
        m_type = msg.get("type")

        # 1. Standard Cluster Infrastructure Heartbeats
        if m_type == "HEARTBEAT":
            self.leader_id = msg["leader"]
            return

        # 2. FAIL-SAFE INTERCEPTOR: Catch external client traffic seamlessly
        # If the incoming message type does not match internal cluster-to-cluster messages, 
        # it is handled as a live external client payload request.
        internal_types = {"PREPARE", "PROMISE", "ACCEPT", "ACCEPTED", "PRE-PREPARE", "PBFT_PREPARE", "PBFT_COMMIT"}
        
        if m_type not in internal_types:
            tx_content = msg.get("tx") or msg.get("data") or msg.get("val") or json.dumps(msg)
            print(f"[CLIENT_REQ] Node {self.node_id} caught external network input payload: {tx_content}")
            
            if self.mode == "A" and self.is_leader:
                print(f"[PAXOS] Leader Node {self.node_id} initiating Proposal Phase 1A (PREPARE).")
                await self.broadcast_message({
                    "type": "PREPARE", 
                    "prop_num": 1, 
                    "tx": tx_content
                })
            elif self.mode == "B" and self.is_leader:
                print(f"[PBFT] Leader Node {self.node_id} initiating Phase 1 (PRE-PREPARE).")
                await self.broadcast_message({
                    "type": "PRE-PREPARE", 
                    "tx": tx_content
                })
            return

        # 3. CLASSIC PAXOS STATE PROTOCOL IMPLEMENTATION (Mode A)
        if self.mode == "A":
            if m_type == "PREPARE":
                if msg["prop_num"] > self.highest_proposal_seen:
                    self.highest_proposal_seen = msg["prop_num"]
                    self.accepted_value = msg.get("tx", "M3_PAXOS_BLOCK_CONFIRMED")
                    reply = {
                        "type": "PROMISE", "from": self.node_id, "prop_num": msg["prop_num"],
                        "prev_prop": self.accepted_proposal, "prev_val": self.accepted_value
                    }
                    await self.broadcast_message(reply)

            elif m_type == "PROMISE":
                prop = msg["prop_num"]
                if prop not in self.paxos_promises: self.paxos_promises[prop] = []
                self.paxos_promises[prop].append(msg)
                
                # Verify if quorum threshold of healthy agreement has been passed (>= 3 nodes)
                if len(self.paxos_promises[prop]) >= 3 and self.is_leader:
                    await self.broadcast_message({
                        "type": "ACCEPT", 
                        "prop_num": prop, 
                        "value": self.accepted_value or "M3_PAXOS_BLOCK_CONFIRMED"
                    })

            elif m_type == "ACCEPT":
                if msg["prop_num"] >= self.highest_proposal_seen:
                    self.highest_proposal_seen = msg["prop_num"]
                    self.accepted_proposal = msg["prop_num"]
                    self.accepted_value = msg["value"]
                    await self.broadcast_message({"type": "ACCEPTED", "from": self.node_id, "value": msg["value"]})

            elif m_type == "ACCEPTED":
                val = msg["value"]
                self.paxos_accepts[val] = self.paxos_accepts.get(val, 0) + 1
                if self.paxos_accepts[val] >= 3:
                    self.commit_to_ledger(val)

        # 4. PRACTICAL BYZANTINE FAULT TOLERANCE PROTOCOL (Mode B)
        elif self.mode == "B":
            if m_type == "PRE-PREPARE":
                self.pbft_stage = "PRE-PREPARED"
                await self.broadcast_message({"type": "PBFT_PREPARE", "from": self.node_id, "tx": msg["tx"]})

            elif m_type == "PBFT_PREPARE":
                tx = msg["tx"]
                if tx not in self.pbft_prepare_votes: self.pbft_prepare_votes[tx] = set()
                self.pbft_prepare_votes[tx].add(msg["from"])
                if len(self.pbft_prepare_votes[tx]) >= 3 and self.pbft_stage == "PRE-PREPARED":
                    self.pbft_stage = "PREPARED"
                    await self.broadcast_message({"type": "PBFT_COMMIT", "from": self.node_id, "tx": tx})

            elif m_type == "PBFT_COMMIT":
                tx = msg["tx"]
                if tx not in self.pbft_commit_votes: self.pbft_commit_votes[tx] = set()
                self.pbft_commit_votes[tx].add(msg["from"])
                if len(self.pbft_commit_votes[tx]) >= 3 and self.pbft_stage == "PREPARED":
                    self.pbft_stage = "COMMITTED"
                    self.commit_to_ledger(tx)

    def commit_to_ledger(self, transaction: str):
        if transaction not in self.ledger:
            self.ledger.append(transaction)
            with open(self.log_file, "w") as f:
                json.dump(self.ledger, f)
            print(f"[LEDGER] Node {self.node_id} committed transaction entry: {transaction}")

if __name__ == "__main__":
    node_idx = int(sys.argv[1])
    operation_mode = sys.argv[2] if len(sys.argv) > 2 else "A"
    node = ConsensusNode(node_id=node_idx, mode=operation_mode)
    asyncio.run(node.start_server())