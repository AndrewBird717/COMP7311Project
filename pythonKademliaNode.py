import argparse
import asyncio
import json
from pathlib import Path

from KademliaLogger import run_node


async def run_peer(node, args):
    if not await node.bootstrap([(args.bootstrap_ip, args.bootstrap_port)]):
        raise RuntimeError(f"Could not bootstrap node {args.node_id}")

    for key, value in args.held_keys.items():
        if not await node.set(key, value):
            raise RuntimeError(f"Could not publish key {key} from node {args.node_id}")

    if args.ready_file:
        args.ready_file.touch()
    if args.lookup_gate:
        while not args.lookup_gate.exists():
            await asyncio.sleep(0.1)

    pending = list(args.desired_keys)
    for attempt in range(3):
        if not pending:
            break
        if attempt:
            await asyncio.sleep(0.2)
        unresolved = []
        for key in pending:
            if await node.get(key) is None:
                unresolved.append(key)
        pending = unresolved

    node.event_logger.log(
        "NODE_LOOKUPS_DONE", requested_keys=len(args.desired_keys), unresolved_keys=pending,
    )
    if args.done_file:
        args.done_file.touch()
    await asyncio.Future()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Publish and look up Kademlia keys")
    parser.add_argument("node_id")
    parser.add_argument("experiment_id")
    parser.add_argument("ip")
    parser.add_argument("port", type=int)
    parser.add_argument("bootstrap_ip")
    parser.add_argument("bootstrap_port", type=int)
    parser.add_argument("held_keys", type=json.loads)
    parser.add_argument("desired_keys", type=json.loads)
    parser.add_argument("alpha", type=int)
    parser.add_argument("bucket_size", type=int)
    parser.add_argument("log_folder", help="Experiment label retained for CLI compatibility")
    parser.add_argument("--ready-file", type=Path)
    parser.add_argument("--lookup-gate", type=Path)
    parser.add_argument("--done-file", type=Path)
    args = parser.parse_args()
    run_node(args, run_peer, alpha=args.alpha, ksize=args.bucket_size)
