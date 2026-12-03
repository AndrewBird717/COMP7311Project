import asyncio
import contextvars
import hashlib
import heapq
import json
import signal
import time
import uuid
from itertools import islice
from pathlib import Path

import umsgpack
from kademlia.crawling import NodeSpiderCrawl, RPCFindResponse, ValueSpiderCrawl
from kademlia.network import Server
from kademlia.node import Node
from kademlia.protocol import KademliaProtocol
from kademlia.routing import RoutingTable, TableTraverser
from kademlia.storage import ForgetfulStorage
from kademlia.utils import digest


current_lookup = contextvars.ContextVar("current_lookup", default=None)
current_lookup_round = contextvars.ContextVar("current_lookup_round", default=None)


def value_hash(value):
    return hashlib.sha256(umsgpack.packb(value)).hexdigest()


class EventLogger:
    def __init__(self, experiment_id, node_id, ip, port=None):
        directory = Path("ExperimentLogs") / str(experiment_id) / "events"
        directory.mkdir(parents=True, exist_ok=True)
        self.node_id = str(node_id)
        self.ip = ip
        self.port = port
        self.file = (directory / f"node_{node_id}.jsonl").open("a", encoding="utf-8")

    def log(self, event, **fields):
        record = {
            "event": event,
            "node": self.node_id,
            "ip": self.ip,
            "port": self.port,
            "time_ns": time.monotonic_ns(),
            **fields,
        }
        self.file.write(json.dumps(record) + "\n")
        self.file.flush()

    def close(self):
        self.file.close()


class LoggingStorage(ForgetfulStorage):
    def __init__(self, logger):
        super().__init__()
        self.logger = logger

    def __setitem__(self, key, value):
        super().__setitem__(key, value)
        stored_at, _ = self.data[key]
        self.logger.log(
            "STORAGE_WRITE",
            key_hash=key.hex(),
            value_hash=value_hash(value),
            expires_ns=int((stored_at + self.ttl) * 1_000_000_000),
        )


class LoggingTransport:
    """Observe rpcudp's request and response sends without changing its wire format."""

    def __init__(self, transport, protocol):
        self.transport = transport
        self.protocol = protocol

    def sendto(self, packet, address):
        self.transport.sendto(packet, address)
        prefix, message_id = packet[:1], packet[1:21].hex()
        if prefix == b"\x00":
            method, args = umsgpack.unpackb(packet[21:])
            fields = self.protocol.rpc_fields(method, args)
            if method == "find_value":
                fields["lookup_id"] = current_lookup.get()
                fields["lookup_round"] = current_lookup_round.get()
                fields["timeout_ms"] = self.protocol._wait_timeout * 1000
            self.protocol.log_rpc("RPC_SEND", message_id, address, **fields)
        elif prefix == b"\x01":
            self.protocol.log_rpc("RPC_REPLY_SEND", message_id, address)


class BucketTraverser(TableTraverser):
    def __next__(self):
        while not self.current_nodes:
            if self.left_buckets and (self.left or not self.right_buckets):
                self.current_nodes = self.left_buckets.pop().get_nodes()
                self.left = False
            elif self.right_buckets:
                self.current_nodes = self.right_buckets.pop(0).get_nodes()
                self.left = True
            else:
                raise StopIteration
        return self.current_nodes.pop()


class ExperimentRoutingTable(RoutingTable):
    def find_neighbors(self, node, k=None, exclude=None):
        # Kademlia 2.2.3 stops scanning if the right side is exhausted while
        # left buckets remain. Keep its candidate order and limit, but scan
        # those remaining buckets when there are too few candidates.
        k = k or self.ksize
        eligible = (
            neighbor for neighbor in BucketTraverser(self, node)
            if neighbor.id != node.id and (exclude is None or not neighbor.same_home_as(exclude))
        )
        return heapq.nsmallest(k, islice(eligible, k), key=node.distance_to)


class LoggingProtocol(KademliaProtocol):
    def __init__(self, node, storage, ksize, logger):
        super().__init__(node, storage, ksize)
        self.router = ExperimentRoutingTable(self, ksize, node)
        self.event_logger = logger

    def connection_made(self, transport):
        super().connection_made(LoggingTransport(transport, self))

    @staticmethod
    def rpc_fields(method, args):
        fields = {"method": method.upper()}
        if method in {"find_node", "find_value", "store"} and len(args) >= 2:
            if isinstance(args[1], bytes):
                fields["key_hash"] = args[1].hex()
        return fields

    async def _accept_request(self, msg_id, data, address):
        if isinstance(data, list) and len(data) == 2:
            method, args = data
            if isinstance(method, str) and isinstance(args, (list, tuple)):
                self.log_rpc(
                    "RPC_RECEIVE", msg_id.hex(), address, **self.rpc_fields(method, args)
                )
        await super()._accept_request(msg_id, data, address)

    def _accept_response(self, msg_id, data, address):
        accepted = msg_id in self._outstanding
        fields = {"accepted": accepted}
        if isinstance(data, dict) and "value" in data:
            fields["value_hash"] = value_hash(data["value"])
        self.log_rpc("RPC_REPLY_RECEIVE", msg_id.hex(), address, **fields)
        super()._accept_response(msg_id, data, address)

    def _timeout(self, msg_id):
        self.event_logger.log("RPC_TIMEOUT", rpc_id=msg_id.hex())
        super()._timeout(msg_id)

    def log_rpc(self, event, message_id, address, **fields):
        self.event_logger.log(
            event, rpc_id=message_id, peer_ip=address[0], peer_port=address[1], **fields
        )


class LoggingValueCrawl(ValueSpiderCrawl):
    provider = None
    matching_responders = ()
    lookup_round = 0

    async def _find(self, rpcmethod):
        self.lookup_round += 1
        token = current_lookup_round.set(self.lookup_round)
        try:
            return await super()._find(rpcmethod)
        finally:
            current_lookup_round.reset(token)

    async def _handle_found_values(self, values):
        value = await super()._handle_found_values(values)
        self.matching_responders = tuple(
            peer for peer, response in self.value_responses if response == value
        )
        self.provider = self.matching_responders[0]
        return value

    async def _nodes_found(self, responses):
        # The upstream crawler picks the most common value and breaks ties by
        # response iteration order. Preserve that order among matching providers.
        self.value_responses = []
        for peer_id, raw_response in responses.items():
            response = RPCFindResponse(raw_response)
            if response.happened() and response.has_value():
                self.value_responses.append(
                    (self.nearest.get_node(peer_id), response.get_value())
                )
        lookup_id = current_lookup.get()
        if self.value_responses and lookup_id is not None:
            # The deciding round is complete. The upstream crawler may still
            # wait for a cache STORE before returning the value to its caller.
            self.protocol.event_logger.log("LOOKUP_VALUE_FOUND", lookup_id=lookup_id)
        return await super()._nodes_found(responses)


class LoggingServer(Server):
    def __init__(self, logger, **kwargs):
        super().__init__(storage=LoggingStorage(logger), **kwargs)
        self.event_logger = logger

    def _create_protocol(self):
        return LoggingProtocol(self.node, self.storage, self.ksize, self.event_logger)

    async def set_digest(self, key_hash, value):
        target = Node(key_hash)
        neighbors = self.protocol.router.find_neighbors(target)
        if not neighbors:
            return False
        crawl = NodeSpiderCrawl(self.protocol, target, neighbors, self.ksize, self.alpha)
        providers = await crawl.find()
        if not providers:
            return False
        if self.node.distance_to(target) < max(peer.distance_to(target) for peer in providers):
            self.storage[key_hash] = value
        replies = await asyncio.gather(
            *(self.protocol.call_store(peer, key_hash, value) for peer in providers)
        )
        return any(received and stored is True for received, stored in replies)

    async def get(self, key):
        lookup_id = uuid.uuid4().hex
        key_hash = digest(key)
        self.event_logger.log("LOOKUP_START", lookup_id=lookup_id, key_hash=key_hash.hex())
        token = current_lookup.set(lookup_id)
        try:
            local_value = self.storage.get(key_hash)
            if local_value is not None:
                self.event_logger.log(
                    "LOOKUP_END", lookup_id=lookup_id, status="local",
                    value_hash=value_hash(local_value),
                )
                return local_value

            target = Node(key_hash)
            neighbors = self.protocol.router.find_neighbors(target)
            crawl = LoggingValueCrawl(self.protocol, target, neighbors, self.ksize, self.alpha)
            value = await crawl.find() if neighbors else None
            if value is None:
                self.event_logger.log("LOOKUP_END", lookup_id=lookup_id, status="missing")
            else:
                self.event_logger.log(
                    "LOOKUP_END", lookup_id=lookup_id, status="remote",
                    provider_ip=crawl.provider.ip, provider_port=crawl.provider.port,
                    responding_providers=[
                        {"ip": peer.ip, "port": peer.port} for peer in crawl.matching_responders
                    ],
                    value_hash=value_hash(value),
                )
            return value
        except Exception as exc:
            self.event_logger.log("LOOKUP_END", lookup_id=lookup_id, status="error", error=str(exc))
            raise
        finally:
            current_lookup.reset(token)


def run_node(args, main, **settings):
    logger = EventLogger(args.experiment_id, args.node_id, args.ip, args.port)
    node = LoggingServer(logger, **settings)

    async def serve():
        loop = asyncio.get_running_loop()
        task = asyncio.current_task()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, task.cancel)
        try:
            await node.listen(args.port, interface=args.ip)
            logger.log("NODE_START")
            await main(node, args)
        finally:
            node.stop()
            logger.log("NODE_STOP")

    try:
        asyncio.run(serve())
    except asyncio.CancelledError:
        pass
    finally:
        logger.close()
