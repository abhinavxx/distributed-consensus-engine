import asyncio
import json
import sys

# Target the exposed gateway port mapping back to node_0 inside Docker
TARGET_PORT = 5005
TARGET_HOST = "127.0.0.1"

async def send_transaction(mode: str):
    # Standard testing transaction entry payload structure
    payload = {
        "type": "TRANSACTION",
        "tx": "M3_BLOCKDATA_TXN_MARKER",
        "mode": mode
    }
    
    print(f"[CLIENT] Attempting connection to Consensus Gateway Node 0 on {TARGET_HOST}:{TARGET_PORT}...")
    
    try:
        # Establish network socket stream to the Docker bridge container
        reader, writer = await asyncio.open_connection(TARGET_HOST, TARGET_PORT)
        
        print(f"[CLIENT] Connection established! Dispatching transaction entry payload...")
        writer.write(json.dumps(payload).encode())
        await writer.drain()
        
        # Gracefully shut down the client socket descriptor
        writer.close()
        await writer.wait_closed()
        print(f"[CLIENT] Transaction dispatched successfully. Connection closed cleanly.")
        
    except ConnectionRefusedError:
        print(f"\n[ERROR] Connection Refused! Node 0 is not responding on port {TARGET_PORT}.")
        print(f"-> Verify your containers are running by typing: docker compose ps")
        print(f"-> Ensure your docker-compose.yml maps node_0 to '5005:5000'.")
        
    except Exception as e:
        print(f"\n[ERROR] Network anomaly encountered: {e}")

if __name__ == "__main__":
    # Default to Phase A (Paxos) mode if no argument is explicitly provided
    operation_mode = sys.argv[1].upper() if len(sys.argv) > 1 else "A"
    
    if operation_mode not in ["A", "B"]:
        print("Usage: python3 src/client.py <A for Paxos / B for PBFT>")
        sys.exit(1)
        
    print(f"[CLIENT] Starting sequence execution for Consensus Mode: {operation_mode}")
    asyncio.run(send_transaction(operation_mode))