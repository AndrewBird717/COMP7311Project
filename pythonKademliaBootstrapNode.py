import argparse
import asyncio
from pathlib import Path

from KademliaLogger import run_node


async def run_bootstrap(node, args):
    if args.bootstrap_ip:
        if not await node.bootstrap([(args.bootstrap_ip, args.bootstrap_port)]):
            raise RuntimeError(f"Could not bootstrap node {args.node_id}")
    print(f"Bootstrap node {args.node_id} started on port {args.port}", flush=True)
    if args.ready_file:
        args.ready_file.touch()
    await asyncio.Future()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Start a Kademlia bootstrap node")
    parser.add_argument("node_id")
    parser.add_argument("experiment_id")
    parser.add_argument("port", type=int)
    parser.add_argument("bootstrap_ip", nargs="?")
    parser.add_argument("bootstrap_port", nargs="?", type=int)
    parser.add_argument("--ip", default="0.0.0.0")
    parser.add_argument("--ready-file", type=Path)
    args = parser.parse_args()
    if (args.bootstrap_ip is None) != (args.bootstrap_port is None):
        parser.error("bootstrap_ip and bootstrap_port must be supplied together")
    run_node(args, run_bootstrap)
