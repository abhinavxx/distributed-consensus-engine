import asyncio
import json
import sys
from node import ConsensusNode

class ByzantineAdversary(ConsensusNode):
    def __init__(self, node_id: int):
        super().__init__(node_id=node_id, total_nodes=5, mode="B")

    async def broadcast_equivocation_attack(self, target_even_tx: str, target_odd_tx: str):
        print(f"[ATTACK] Adversary Node {self.node_id} sending split payloads...")
        for peer_id, hostname in self.peers.items():
            attack_payload = target_even_tx if peer_id % 2 == 0 else target_odd_tx
            payload_msg = {
                "type": "PBFT_PREPARE", "from": self.node_id, "tx": attack_payload,
                "signature": self.crypto.sign_message(attack_payload).hex()
            }
            await self.send_to_peer(peer_id, hostname, payload_msg)

async def main():
    adv_node_id = int(sys.argv[1]) if len(sys.argv) > 1 else 4
    adversary = ByzantineAdversary(node_id=adv_node_id)
    server_task = asyncio.create_task(adversary.start_server())
    await asyncio.sleep(8)
    await adversary.broadcast_equivocation_attack("TX_AUTHENTIC_DATA", "TX_CORRUPTED_INJECTED_DATA")
    await server_task

if __name__ == "__main__":
    asyncio.run(main())