import argparse
import json
from collections import Counter, defaultdict
from pathlib import Path
from statistics import mean

from TopologyAnalyzer import TopologyAnalyzer


def read_events(directory):
    events = []
    for path in sorted((directory / "events").glob("node_*.jsonl")):
        with path.open(encoding="utf-8") as source:
            for line in source:
                events.append(json.loads(line))
    if not events:
        raise ValueError(f"No node events found in {directory}")
    return sorted(events, key=lambda event: event["time_ns"])


def write_json_lines(path, records):
    with path.open("w", encoding="utf-8") as output:
        for record in records:
            output.write(json.dumps(record) + "\n")


def local_endpoint(event):
    return event["ip"], event["port"]


def peer_endpoint(event):
    return event["peer_ip"], event["peer_port"]


def endpoint_record(endpoint):
    return {"ip": endpoint[0], "port": endpoint[1]}


def rpc_records(events, topology, lookup_start=None):
    replies = {}
    timeouts = set()
    for event in events:
        if event["event"] == "RPC_REPLY_RECEIVE" and event["accepted"]:
            replies[event["node"], event["rpc_id"]] = event
        elif event["event"] == "RPC_TIMEOUT":
            timeouts.add((event["node"], event["rpc_id"]))

    for event in events:
        if event["event"] != "RPC_SEND":
            continue
        key = event["node"], event["rpc_id"]
        reply = replies.get(key)
        source, destination = event["ip"], event["peer_ip"]
        route = topology.route(source, destination)
        outcome = "incomplete"
        if reply:
            outcome = "reply"
            if event["method"] == "FIND_VALUE":
                outcome = "value" if "value_hash" in reply else "neighbors"
        elif key in timeouts:
            outcome = "timeout"
        yield {
            "rpc_id": event["rpc_id"],
            "method": event["method"],
            "phase": (
                None if lookup_start is None
                else "lookup" if event["time_ns"] >= lookup_start else "setup"
            ),
            "source_ip": source,
            "source_port": event["port"],
            "destination": endpoint_record(peer_endpoint(event)),
            "lookup_id": event.get("lookup_id"),
            "key_hash": event.get("key_hash"),
            "outcome": outcome,
            "value_hash": reply.get("value_hash") if reply else None,
            "path": route[1] if route else None,
            "one_way_ms": route[0] if route else None,
            "rtt_ms": round(2 * route[0], 6) if route else None,
        }


def lookup_records(events, topology, rpcs):
    completions = {
        event["lookup_id"]: event for event in events if event["event"] == "LOOKUP_END"
    }
    value_rpcs = defaultdict(list)
    for rpc in rpcs:
        if rpc["outcome"] == "value" and rpc["lookup_id"]:
            value_rpcs[rpc["lookup_id"]].append(rpc)

    active = {}
    storage = defaultdict(dict)
    for event in events:
        event_type = event["event"]
        if event_type == "NODE_START":
            active[local_endpoint(event)] = event["time_ns"]
        elif event_type == "NODE_STOP":
            active.pop(local_endpoint(event), None)
        elif event_type == "STORAGE_WRITE":
            storage[event["key_hash"]][event["ip"], event["port"]] = (
                event["value_hash"], event["time_ns"], event["expires_ns"]
            )
        elif event_type == "LOOKUP_START":
            lookup_id = event["lookup_id"]
            completion = completions.get(lookup_id, {})
            record = {
                "lookup_id": lookup_id,
                "requester_ip": event["ip"],
                "key_hash": event["key_hash"],
                "status": completion.get("status", "incomplete"),
            }
            if record["status"] == "remote":
                record.update(compare_providers(
                    event, completion, storage[event["key_hash"]],
                    active, topology, value_rpcs[lookup_id],
                ))
            yield record


def compare_providers(start, end, holders, active, topology, rpcs):
    value_hash = end["value_hash"]
    selected = end["provider_ip"], end["provider_port"]
    selected_record = endpoint_record(selected)
    sources = []
    for endpoint, (stored_value, written_ns, expires_ns) in sorted(holders.items()):
        if (
            endpoint in active
            and active[endpoint] <= written_ns
            and stored_value == value_hash
            and expires_ns > start["time_ns"]
        ):
            sources.append({
                **endpoint_record(endpoint),
                "rtt_ms": topology.rpc_delay(start["ip"], endpoint[0]),
            })

    selected_rpc = next(
        (rpc for rpc in rpcs if rpc["destination"] == selected_record
         and rpc["value_hash"] == value_hash),
        None,
    )
    selected_rtt = topology.rpc_delay(start["ip"], selected[0])
    measured = [provider["rtt_ms"] for provider in sources if provider["rtt_ms"] is not None]
    best_rtt = min(measured, default=None)
    present_at_start = any((source["ip"], source["port"]) == selected for source in sources)
    comparable = present_at_start and selected_rtt is not None and len(measured) == len(sources)
    gap = round(selected_rtt - best_rtt, 6) if comparable else None
    return {
        "value_hash": value_hash,
        "selected_provider": selected_record,
        "selected_rpc_id": selected_rpc["rpc_id"] if selected_rpc else None,
        "responding_providers": end["responding_providers"],
        "providers_at_lookup_start": sources,
        "selected_present_at_lookup_start": present_at_start,
        "selected_rtt_ms": selected_rtt,
        "best_rtt_ms": best_rtt,
        "optimal_providers": [
            provider for provider in sources
            if best_rtt is not None and provider["rtt_ms"] == best_rtt
        ],
        "optimal": gap == 0 if gap is not None else None,
        "latency_gap_ms": gap,
    }


def analyze(directory):
    topology = TopologyAnalyzer(directory / "topology.json")
    events = read_events(directory)
    phase = next((event for event in events if event["event"] == "LOOKUP_PHASE_START"), None)
    rpcs = list(rpc_records(events, topology, phase["time_ns"] if phase else None))
    lookups = list(lookup_records(events, topology, rpcs))
    gaps = [row["latency_gap_ms"] for row in lookups if row.get("latency_gap_ms") is not None]
    suboptimal_gaps = [gap for gap in gaps if gap > 0]
    lookup_statuses = Counter(row["status"] for row in lookups)
    optimal = gaps.count(0)
    summary = {
        "latency_model": "configured symmetric Mininet link delays summed along the path",
        "provider_baseline": "active nodes storing the returned value at lookup start",
        "rpc_count": len(rpcs),
        "rpcs_by_method": dict(Counter(row["method"] for row in rpcs)),
        "rpc_outcomes": dict(Counter(row["outcome"] for row in rpcs)),
        "lookups_by_status": dict(lookup_statuses),
        "comparable_remote_lookups": len(gaps),
        "uncomparable_remote_lookups": lookup_statuses["remote"] - len(gaps),
        "optimal_remote_lookups": optimal,
        "optimal_provider_rate": optimal / len(gaps) if gaps else None,
        "average_latency_gap_ms": round(mean(gaps), 6) if gaps else None,
        "average_suboptimal_latency_gap_ms": (
            round(mean(suboptimal_gaps), 6) if suboptimal_gaps else None
        ),
    }
    if phase:
        finished = [event for event in events if event["event"] == "NODE_LOOKUPS_DONE"]
        requested = sum(event["requested_keys"] for event in finished)
        unresolved = sum(len(event["unresolved_keys"]) for event in finished)
        summary["lookup_phase"] = {
            "failed_peers": phase["failed_peers"],
            "packet_loss_percent": phase["packet_loss_percent"],
            "expected_requesters": phase["expected_requesters"],
            "finished_requesters": len(finished),
            "keys_requested_by_finished_peers": requested,
            "keys_resolved_by_finished_peers": requested - unresolved,
            "key_resolution_rate": (requested - unresolved) / requested if requested else None,
            "rpc_outcomes": dict(Counter(
                row["outcome"] for row in rpcs if row["phase"] == "lookup"
            )),
        }
    write_json_lines(directory / "rpc-analysis.jsonl", rpcs)
    write_json_lines(directory / "lookup-analysis.jsonl", lookups)
    (directory / "summary.json").write_text(json.dumps(summary, indent=2) + "\n", encoding="utf-8")
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Analyze a logged Mininet experiment")
    parser.add_argument("experiment_directory", type=Path)
    args = parser.parse_args()
    print(json.dumps(analyze(args.experiment_directory), indent=2))
