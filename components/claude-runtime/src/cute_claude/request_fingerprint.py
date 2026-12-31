"""Compare Anthropic request structure without retaining content or credentials."""
from __future__ import annotations

import hashlib
import json
import time
from collections import OrderedDict
from dataclasses import dataclass


def wire_json(value) -> bytes:
    # Match httpx's JSON encoding, including insertion order and UTF-8.
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode()


def cache_breakpoints(body: dict) -> list[list]:
    positions = []
    for section in ("tools", "system"):
        blocks = body.get(section)
        if isinstance(blocks, list):
            positions.extend([section, index] for index, block in enumerate(blocks)
                             if isinstance(block, dict) and "cache_control" in block)
    for index, message in enumerate(body["messages"]):
        content = message.get("content")
        if isinstance(content, list):
            positions.extend(["messages", index, block_index] for block_index, block in enumerate(content)
                             if isinstance(block, dict) and "cache_control" in block)
    if "cache_control" in body:
        positions.append(["request"])
    return positions


@dataclass
class Shape:
    tools: str
    system: str
    messages: list[bytes]
    message_offsets: list[int]
    started: float


class RequestFingerprints:
    """Bounded, in-process comparison against the previous request on a route."""

    def __init__(self):
        self.previous: OrderedDict[tuple[str, str], Shape] = OrderedDict()

    def observe(self, thread_id: str, body: dict) -> dict:
        started = time.monotonic()
        key = (thread_id, body["model"])
        previous = self.previous.pop(key, None)
        tools = wire_json(body.get("tools"))
        system = wire_json(body.get("system"))
        tools_hash = hashlib.sha256(tools).hexdigest()
        system_hash = hashlib.sha256(system).hexdigest()
        offsets: list[int] = []
        hashes: list[bytes] = []
        rolling = hashlib.sha256()
        offset = len(tools) + len(system)
        for message in body["messages"]:
            encoded = wire_json(message)
            if len(hashes) < 4096:
                hashes.append(hashlib.sha256(encoded).digest())
                offsets.append(offset)
            rolling.update(len(encoded).to_bytes(8, "big"))
            rolling.update(encoded)
            offset += len(encoded)
        first_field = first_index = first_offset = None
        if previous is not None:
            if previous.tools != tools_hash:
                first_field, first_offset = "tools", 0
            elif previous.system != system_hash:
                first_field, first_offset = "system", len(tools)
            else:
                for index in range(max(len(hashes), len(previous.messages))):
                    if hashes[index:index + 1] != previous.messages[index:index + 1]:
                        first_field, first_index = "messages", index
                        first_offset = offsets[index] if index < len(offsets) else previous.message_offsets[index]
                        break
        self.previous[key] = Shape(tools_hash, system_hash, hashes, offsets, started)
        if len(self.previous) > 16:
            self.previous.popitem(last=False)
        return {
            "version": 1,
            "scope": "anthropic_messages_request",
            "toolsSha256": tools_hash,
            "systemSha256": system_hash,
            "messagesRollingSha256": rolling.hexdigest(),
            "messageCount": len(body["messages"]),
            "firstDiffField": first_field,
            "firstDiffIndex": first_index,
            "firstDiffOffset": first_offset,
            "offsetUnit": "serialized_prefix_section_bytes",
            "messageComparisonLimit": 4096,
            "cacheBreakpoints": cache_breakpoints(body),
            "idleGapMs": int((started - previous.started) * 1000) if previous else None,
        }
