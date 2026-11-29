import json
import os
import random
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, Mock, patch

from kademlia.node import Node
from kademlia.routing import KBucket
from kademlia.utils import digest

from ExperimentAnalysis import analyze, read_events
from KademliaLogger import (
    EventLogger, ExperimentRoutingTable, LoggingServer, LoggingValueCrawl, value_hash,
)
from NetworkTopology import _configure_network
from StartOrganizer import make_workload, verify_reachability
from TopologyAnalyzer import TopologyAnalyzer


class RoutingTests(unittest.TestCase):
    def test_search_continues_left_across_empty_buckets(self):
        for k in (1, 2):
            with self.subTest(k=k):
                contact = Node((5).to_bytes(20, "big"), "127.0.0.1", 8000)
                target = Node((25).to_bytes(20, "big"))
                table = ExperimentRoutingTable(None, k, target)
                table.buckets = [KBucket(0, 10, k), KBucket(10, 20, k), KBucket(20, 30, k)]
                table.buckets[0].add_node(contact)
                self.assertEqual(table.find_neighbors(target), [contact])
                self.assertEqual(table.find_neighbors(target, exclude=contact), [])

    def test_reachability_retries_with_topology_based_timeout(self):
        source, destination = Mock(), Mock()
        source.IP.return_value = "10.0.0.1"
        destination.IP.return_value = "10.0.0.2"
        source.pexec.side_effect = [("", "", 1), ("", "", 0)]
        topology = Mock()
        topology.rpc_delay.return_value = 2777.3
        verify_reachability([source, destination], topology)
        self.assertEqual(source.pexec.call_count, 2)
        source.pexec.assert_called_with("ping", "-c", "1", "-W", "5", "10.0.0.2")


class WorkloadTests(unittest.TestCase):
    def test_desired_keys_are_published_by_another_peer(self):
        workload = make_workload(3, 3, 2, 20, random.Random(42))
        published = set().union(*(held for held, _ in workload))
        for held, desired in workload:
            self.assertEqual(len(desired), 2)
            self.assertLessEqual({str(key) for key in desired}, published.difference(held))

    def test_impossible_workload_fails_before_startup(self):
        with self.assertRaisesRegex(ValueError, "only 0 distinct keys"):
            make_workload(2, 2, 1, 2, random.Random(42))


class AnalysisTests(unittest.TestCase):
    def test_export_uses_the_same_link_delays_as_mininet(self):
        def node(name, **_):
            result = Mock()
            result.name = name
            return result

        net = Mock()
        net.addHost.side_effect = node
        net.addSwitch.side_effect = node
        with tempfile.TemporaryDirectory() as tmp, patch("NetworkTopology.OVSSwitch.setup"):
            path = Path(tmp) / "topology.json"
            _configure_network(net, 6, 3, 5, 42, path)
            topology = json.loads(path.read_text())
            self.assertEqual(len(topology["links"]), 20)
            for call, link in zip(net.addLink.call_args_list, topology["links"], strict=True):
                self.assertEqual([node.name for node in call.args], [link["source"], link["target"]])
                self.assertEqual(call.kwargs["delay"], f'{link["delay_ms"]}ms')
            analyzer = TopologyAnalyzer(path)
            source = topology["hosts"]["h1"]["ip"]
            destination = topology["hosts"]["h2"]["ip"]
            self.assertGreater(analyzer.rpc_delay(source, destination), 0)

    def test_uses_topology_and_storage_at_lookup_start(self):
        requester, near, far, late, expired = [f"10.0.0.{i}" for i in range(1, 6)]
        hosts = dict(zip(("r", "n", "f", "l", "e"), (requester, near, far, late, expired)))
        delays = {"n": 3, "f": 8, "l": 1, "e": 2}
        topology = {
            "hosts": {name: {"ip": ip} for name, ip in hosts.items()},
            "links": [
                {"source": "r", "target": name, "delay_ms": delay}
                for name, delay in delays.items()
            ],
        }
        events = []

        def add(event, ip, **fields):
            events.append({
                "event": event, "ip": ip, "node": ip, "port": 8000,
                "time_ns": len(events) + 1, **fields,
            })

        def write(ip, expires_ns=100):
            add("STORAGE_WRITE", ip, key_hash="key", value_hash="value", expires_ns=expires_ns)

        for ip in hosts.values():
            add("NODE_START", ip)
        write(near)
        write(far)
        write(expired, expires_ns=8)
        add("LOOKUP_START", requester, lookup_id="lookup", key_hash="key")
        write(late)
        add(
            "RPC_SEND", requester, rpc_id="request", lookup_id="lookup",
            method="FIND_VALUE", peer_ip=far, peer_port=8000, key_hash="key",
        )
        add("RPC_REPLY_RECEIVE", requester, rpc_id="request", accepted=True, value_hash="value")
        add(
            "LOOKUP_END", requester, lookup_id="lookup", status="remote",
            provider_ip=far, provider_port=8000, value_hash="value",
            responding_providers=[{"ip": far, "port": 8000}],
        )
        add("RPC_SEND", requester, rpc_id="timeout", method="PING", peer_ip=near, peer_port=8000)
        add("RPC_TIMEOUT", requester, rpc_id="timeout")

        with tempfile.TemporaryDirectory() as tmp:
            run = Path(tmp)
            (run / "topology.json").write_text(json.dumps(topology), encoding="utf-8")
            (run / "events").mkdir()
            (run / "events" / "node_test.jsonl").write_text(
                "".join(json.dumps(event) + "\n" for event in reversed(events)), encoding="utf-8",
            )
            report = analyze(run)
            lookup = json.loads((run / "lookup-analysis.jsonl").read_text())
            rpc, timeout = [
                json.loads(line) for line in (run / "rpc-analysis.jsonl").read_text().splitlines()
            ]

        self.assertEqual(rpc["path"], ["r", "f"])
        self.assertEqual(rpc["one_way_ms"], 8)
        self.assertEqual(rpc["rtt_ms"], 16)
        self.assertEqual(timeout["outcome"], "timeout")
        self.assertEqual(lookup["selected_rpc_id"], "request")
        self.assertEqual({row["ip"] for row in lookup["providers_at_lookup_start"]}, {near, far})
        self.assertEqual(lookup["optimal_providers"][0]["ip"], near)
        self.assertEqual(report["optimal_provider_rate"], 0)
        self.assertEqual(report["average_latency_gap_ms"], 10)


class KademliaLoggingTests(unittest.IsolatedAsyncioTestCase):
    async def test_preserves_crawler_value_selection_and_matching_responders(self):
        peers = [Node(number.to_bytes(20, "big"), "127.0.0.1", number) for number in (1, 2, 3)]
        crawl = LoggingValueCrawl(AsyncMock(), Node(bytes(20)), peers, 3, 3)
        result = await crawl._nodes_found({
            peers[0].id: (True, {"value": "minority"}),
            peers[1].id: (True, {"value": "majority"}),
            peers[2].id: (True, {"value": "majority"}),
        })
        self.assertEqual(result, "majority")
        self.assertEqual(crawl.provider, peers[1])
        self.assertEqual(crawl.matching_responders, (peers[1], peers[2]))

    async def test_udp_rpc_trace_correlates_both_nodes(self):
        with tempfile.TemporaryDirectory() as tmp:
            original = Path.cwd()
            os.chdir(tmp)
            loggers = [EventLogger("test", node, "127.0.0.1") for node in ("boot", "peer")]
            bootstrap, peer = [LoggingServer(logger) for logger in loggers]
            try:
                for server in (bootstrap, peer):
                    await server.listen(0, interface="127.0.0.1")
                    server.event_logger.port = server.transport.get_extra_info("sockname")[1]
                    server.event_logger.log("NODE_START")
                address = bootstrap.transport.get_extra_info("sockname")
                self.assertTrue(await peer.bootstrap([address]))
                self.assertTrue(await peer.set("published", "1"))
                bootstrap.storage[digest("lookup")] = "2"
                self.assertEqual(await peer.get("lookup"), "2")
                self.assertEqual(await bootstrap.get("lookup"), "2")
                self.assertTrue((await peer.protocol.stun(address))[0])
                events = read_events(Path("ExperimentLogs/test"))
            finally:
                bootstrap.stop()
                peer.stop()
                for logger in loggers:
                    logger.close()
                os.chdir(original)

        sends = [event for event in events if event["event"] == "RPC_SEND"]
        self.assertEqual(
            {event["method"] for event in sends}, {"PING", "FIND_NODE", "STORE", "FIND_VALUE", "STUN"},
        )
        for send in sends:
            self.assertEqual(
                {event["event"] for event in events if event.get("rpc_id") == send["rpc_id"]},
                {"RPC_SEND", "RPC_RECEIVE", "RPC_REPLY_SEND", "RPC_REPLY_RECEIVE"},
            )
        find = next(event for event in sends if event["method"] == "FIND_VALUE")
        completion = next(
            event for event in events
            if event["event"] == "LOOKUP_END" and event.get("lookup_id") == find["lookup_id"]
        )
        self.assertEqual(completion["provider_port"], address[1])
        self.assertEqual(completion["value_hash"], value_hash("2"))
        self.assertTrue(any(event.get("status") == "local" for event in events))


class NodeLifecycleTests(unittest.TestCase):
    def test_bootstrap_process_records_graceful_shutdown(self):
        script = Path(__file__).resolve().parents[1] / "pythonKademliaBootstrapNode.py"
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            ready = directory / "ready"
            process = subprocess.Popen(
                [sys.executable, "-B", str(script), "boot", "test", "0",
                 "--ip", "127.0.0.1", "--ready-file", str(ready)],
                cwd=directory, stdout=subprocess.DEVNULL,
            )
            try:
                deadline = time.monotonic() + 5
                while not ready.exists() and process.poll() is None and time.monotonic() < deadline:
                    time.sleep(0.02)
                self.assertTrue(ready.exists(), "Bootstrap did not become ready")
                process.terminate()
                self.assertEqual(process.wait(timeout=5), 0)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.wait()
            events = read_events(directory / "ExperimentLogs" / "test")
        self.assertEqual([event["event"] for event in events], ["NODE_START", "NODE_STOP"])
