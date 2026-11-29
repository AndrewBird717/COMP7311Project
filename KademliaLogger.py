
import json
import uuid
import contextvars
from pathlib import Path

from kademlia.network import Server
from kademlia.protocol import KademliaProtocol
from kademlia.utils import digest

# Identifies the lookup currently executing in this async task.
current_lookup = contextvars.ContextVar(
    "current_lookup", default=None
)


class EventLogger:
    def __init__(self, experiment_id, node_id, ip):
        directory = (
            Path("ExperimentLogs")
            / str(experiment_id)
            / "events"
        )
        directory.mkdir(parents=True, exist_ok=True)

        self.node_id = str(node_id)
        self.ip = ip
        self.file = (
            directory / f"node_{node_id}.jsonl"
        ).open("a", encoding="utf-8")

    def log(self, event, **fields):
        record = {
            "event": event,
            "node": self.node_id,
            "ip": self.ip,
            **fields
        }

        self.file.write(json.dumps(record) + "\n")
        self.file.flush()

    def close(self):
        self.file.close()


class LoggingProtocol(KademliaProtocol):

    async def call_find_value(
        self, node_to_ask, node_to_find
    ):
        lookup_id = current_lookup.get()
        rpc_id = uuid.uuid4().hex

        target = node_to_ask.ip
        key_hash = node_to_find.id.hex()

        self.event_logger.log(
            "FIND_VALUE_SEND",
            lookup_id=lookup_id,
            rpc_id=rpc_id,
            target_ip=target,
            target_port=node_to_ask.port,
            key_hash=key_hash
        )

        try:
            result = await super().call_find_value(
                node_to_ask, node_to_find
            )

            success, response = result

            if not success:
                status = "TIMEOUT"
            elif (
                isinstance(response, dict)
                and "value" in response
            ):
                status = "VALUE"
            else:
                status = "NODES"

            self.event_logger.log(
                "FIND_VALUE_RESULT",
                lookup_id=lookup_id,
                rpc_id=rpc_id,
                target_ip=target,
                key_hash=key_hash,
                status=status
            )

            return result

        except Exception as exc:
            self.event_logger.log(
                "FIND_VALUE_RESULT",
                lookup_id=lookup_id,
                rpc_id=rpc_id,
                target_ip=target,
                key_hash=key_hash,
                status="ERROR",
                error=str(exc)
            )
            raise

    def rpc_find_value(self, sender, nodeid, key):
        # Capture storage state when the RPC arrives.
        has_value = self.storage.get(key) is not None

        self.event_logger.log(
            "FIND_VALUE_RECEIVED",
            source_ip=sender[0],
            source_port=sender[1],
            key_hash=key.hex(),
            has_value=has_value
        )

        return super().rpc_find_value(
            sender, nodeid, key
        )

    def rpc_store(self, sender, nodeid, key, value):
        result = super().rpc_store(
            sender, nodeid, key, value
        )

        self.event_logger.log(
            "STORE_RECEIVED",
            source_ip=sender[0],
            key_hash=key.hex()
        )

        return result


class LoggingServer(Server):
    protocol_class = LoggingProtocol

    def __init__(self, logger, **kwargs):
        super().__init__(**kwargs)
        self.event_logger = logger

    def _create_protocol(self):
        protocol = super()._create_protocol()
        protocol.event_logger = self.event_logger
        return protocol

    async def get(self, key):
        key = str(key)
        lookup_id = uuid.uuid4().hex

        token = current_lookup.set(lookup_id)

        self.event_logger.log(
            "LOOKUP_START",
            lookup_id=lookup_id,
            key=key,
            key_hash=digest(key).hex()
        )

        try:
            local = (
                self.storage.get(digest(key)) is not None
            )

            if local:
                self.event_logger.log(
                    "LOCAL_HIT",
                    lookup_id=lookup_id,
                    key_hash=digest(key).hex()
                )

            value = await super().get(key)

            self.event_logger.log(
                "LOOKUP_END",
                lookup_id=lookup_id,
                found=value is not None,
                local=local
            )

            return value

        except Exception as exc:
            self.event_logger.log(
                "LOOKUP_END",
                lookup_id=lookup_id,
                found=False,
                error=str(exc)
            )
            raise

        finally:
            current_lookup.reset(token)
