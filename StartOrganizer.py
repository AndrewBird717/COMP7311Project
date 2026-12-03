import argparse
import hashlib
import json
import math
import random
import signal
import subprocess
import sys
import time
import uuid
from pathlib import Path

from ExperimentAnalysis import analyze
from KademliaLogger import EventLogger
from NetworkTopology import CreateNetwork, enable_packet_loss
from TopologyAnalyzer import TopologyAnalyzer


RPC_PORT = 8000
SCRIPT_DIRECTORY = Path(__file__).resolve().parent


def make_workload(peer_count, held_count, desired_count, key_range, rng):
    held = [rng.sample(range(1, key_range + 1), held_count) for _ in range(peer_count)]
    published = set().union(*held)
    workload = []
    for index, keys in enumerate(held, start=1):
        candidates = sorted(published.difference(keys))
        if len(candidates) < desired_count:
            raise ValueError(
                f"Peer {index} has only {len(candidates)} distinct keys published by other "
                f"peers outside its own held set, but {desired_count} were requested. "
                "Adjust the key counts, key range, peer count, or seed."
            )
        desired = rng.sample(candidates, desired_count)
        workload.append((
            {str(key): hashlib.sha1(str(key).encode()).hexdigest() for key in keys},
            desired,
        ))
    return workload


def verify_reachability(hosts, topology):
    failures = []
    for index, source in enumerate(hosts):
        for destination in hosts[index + 1:]:
            destination_ip = destination.IP()
            rtt_ms = topology.rpc_delay(source.IP(), destination_ip)
            if rtt_ms is None:
                failures.append(f"{source.name} -> {destination.name} (no topology path)")
                continue
            # Allow for the simulated RTT and scheduling or neighbor discovery.
            timeout = math.ceil(rtt_ms / 1000 + 2)
            for _ in range(2):
                _, _, status = source.pexec("ping", "-c", "1", "-W", str(timeout), destination_ip)
                if status == 0:
                    break
            else:
                failures.append(f"{source.name} -> {destination.name} ({timeout}s per probe)")
    if failures:
        raise RuntimeError("Host reachability failed: " + ", ".join(failures[:20]))
    print(f"Verified reachability for {math.comb(len(hosts), 2)} host pairs")


def check_nodes(processes):
    for name, process in processes.items():
        status = process.poll()
        if status is not None:
            raise RuntimeError(f"{name} exited unexpectedly with status {status}")


def wait_for_nodes(files, processes, timeout, phase):
    deadline = time.monotonic() + timeout
    remaining = set(files)
    while remaining:
        check_nodes(processes)
        remaining = {path for path in remaining if not path.exists()}
        if not remaining:
            break
        if time.monotonic() >= deadline:
            missing = ", ".join(sorted(path.name for path in remaining))
            raise TimeoutError(f"Timed out waiting for {phase}: {missing}")
        time.sleep(0.1)
    check_nodes(processes)


def stop_nodes(processes):
    for process in processes.values():
        if process.poll() is None:
            process.terminate()
    for process in processes.values():
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


def fail_peers(hosts, processes, experiment_id):
    for host in hosts:
        process = processes[host.name]
        check_nodes({host.name: process})
        process.kill()
        if process.wait() != -signal.SIGKILL:
            raise RuntimeError(f"{host.name} exited before its simulated failure")
        del processes[host.name]
        logger = EventLogger(experiment_id, host.name, host.IP(), RPC_PORT)
        try:
            logger.log("NODE_STOP", reason="simulated_failure")
        finally:
            logger.close()


def log_lookup_phase(experiment_id, failed_hosts, packet_loss_percent, expected_requesters):
    logger = EventLogger(experiment_id, "organizer", None)
    try:
        logger.log(
            "LOOKUP_PHASE_START",
            failed_peers=[host.name for host in failed_hosts],
            packet_loss_percent=packet_loss_percent,
            expected_requesters=expected_requesters,
        )
    finally:
        logger.close()


def run_experiment(args, workload, rng):
    experiment_id = uuid.uuid4().hex
    directory = Path("ExperimentLogs") / experiment_id
    control = directory / "control"
    control.mkdir(parents=True)
    (directory / "experiment.json").write_text(
        json.dumps(vars(args), indent=2) + "\n", encoding="utf-8"
    )
    print(f"Experiment logs: {directory}", flush=True)

    processes = {}
    net = None
    lookup_timeout = None
    try:
        router_count = 2 * args.host_count
        topology_file = directory / "topology.json"
        net, hosts = CreateNetwork(
            router_count=router_count,
            host_count=args.host_count,
            extra_links=min(5, math.comb(router_count, 2) - router_count),
            seed=args.seed,
            topology_file=topology_file,
        )
        verify_reachability(hosts, TopologyAnalyzer(topology_file))
        python = sys.executable

        bootstrap_hosts = hosts[:args.bootstrap_count]
        for index, host in enumerate(bootstrap_hosts):
            ready = control / f"ready-{host.name}"
            command = [
                python, str(SCRIPT_DIRECTORY / "pythonKademliaBootstrapNode.py"),
                host.name, experiment_id, str(RPC_PORT),
            ]
            if index:
                command.extend([bootstrap_hosts[index - 1].IP(), str(RPC_PORT)])
            command.extend(["--ip", host.IP(), "--ready-file", str(ready)])
            processes[host.name] = host.popen(command, stdout=None, stderr=None)
            wait_for_nodes([ready], processes, args.phase_timeout, "bootstrap readiness")

        lookup_gate = control / "start-lookups"
        ready_files = []
        done_files = {}
        peers = hosts[args.bootstrap_count:]
        for host, (held, desired) in zip(peers, workload, strict=True):
            ready = control / f"ready-{host.name}"
            done = control / f"done-{host.name}"
            bootstrap = rng.choice(bootstrap_hosts)
            command = [
                python, str(SCRIPT_DIRECTORY / "pythonKademliaNode.py"), host.name, experiment_id,
                host.IP(), str(RPC_PORT), bootstrap.IP(), str(RPC_PORT),
                json.dumps(held), json.dumps(desired), str(args.alpha),
                str(args.bucket_size), args.label, "--ready-file", str(ready),
                "--lookup-gate", str(lookup_gate), "--done-file", str(done),
            ]
            processes[host.name] = host.popen(command, stdout=None, stderr=None)
            ready_files.append(ready)
            done_files[host.name] = done

        wait_for_nodes(ready_files, processes, args.phase_timeout, "key publishing")
        failure_rng = random.Random(f"{args.seed}:failures")
        failed_hosts = failure_rng.sample(peers, args.fail_peers)
        fail_peers(failed_hosts, processes, experiment_id)
        if failed_hosts:
            print("Simulated failures: " + ", ".join(host.name for host in failed_hosts), flush=True)
        if args.packet_loss_percent:
            enable_packet_loss([host for host in hosts if host.name in processes], args.packet_loss_percent)
            print(f"Enabled {args.packet_loss_percent:g}% outbound packet loss", flush=True)
        survivor_done_files = [path for name, path in done_files.items() if name in processes]
        log_lookup_phase(experiment_id, failed_hosts, args.packet_loss_percent, len(survivor_done_files))
        lookup_gate.touch()
        try:
            wait_for_nodes(survivor_done_files, processes, args.phase_timeout, "lookups")
        except TimeoutError as exc:
            lookup_timeout = exc
            print("Lookup phase timed out. Analyzing recorded events.", flush=True)
        else:
            print("All surviving peers finished their lookup attempts.")
    except KeyboardInterrupt:
        print("\nStopping experiment and analyzing recorded events.")
    finally:
        try:
            stop_nodes(processes)
        finally:
            if net is not None:
                net.stop()

    if list((directory / "events").glob("node_*.jsonl")):
        print(json.dumps(analyze(directory), indent=2))
        print(f"Analysis written to {directory}")
    if lookup_timeout is not None:
        raise lookup_timeout


def parse_args():
    parser = argparse.ArgumentParser(description="Run and analyze a Mininet Kademlia experiment")
    parser.add_argument("host_count", type=int)
    parser.add_argument("bootstrap_count", type=int)
    parser.add_argument("alpha", type=int)
    parser.add_argument("bucket_size", type=int)
    parser.add_argument("held_keys", type=int)
    parser.add_argument("desired_keys", type=int)
    parser.add_argument("key_range", type=int)
    parser.add_argument("label")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--phase-timeout", type=float, default=300, help="Seconds per phase")
    parser.add_argument("--fail-peers", type=int, default=0, help="Regular peers to kill after publishing")
    parser.add_argument(
        "--packet-loss-percent", type=float, default=0.0,
        help="Outbound packet loss percentage during lookups",
    )
    args = parser.parse_args()
    if not 2 <= args.host_count <= 127:
        parser.error("host_count must be between 2 and 127")
    if not 1 <= args.bootstrap_count < args.host_count:
        parser.error("bootstrap_count must be positive and leave at least one regular peer")
    if args.alpha < 1 or args.bucket_size < 1:
        parser.error("alpha and bucket_size must be positive")
    if not 0 <= args.held_keys <= args.key_range or args.key_range < 1:
        parser.error("held_keys must be between zero and a positive key_range")
    if not 0 <= args.desired_keys <= args.key_range - args.held_keys:
        parser.error("desired_keys must fit within the key range after excluding held keys")
    if not math.isfinite(args.phase_timeout) or args.phase_timeout <= 0:
        parser.error("phase-timeout must be finite and positive")
    if not 0 <= args.fail_peers < args.host_count - args.bootstrap_count:
        parser.error("fail-peers must be nonnegative and leave at least one regular peer")
    if not 0 <= args.packet_loss_percent <= 100:
        parser.error("packet-loss-percent must be between 0 and 100")
    rng = random.Random(args.seed)
    try:
        workload = make_workload(
            args.host_count - args.bootstrap_count,
            args.held_keys, args.desired_keys, args.key_range, rng,
        )
    except ValueError as exc:
        parser.error(str(exc))
    return args, workload, rng


if __name__ == "__main__":
    run_experiment(*parse_args())
