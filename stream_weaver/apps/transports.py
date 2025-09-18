"""In-memory transport used by the producer/consumer sample apps."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Dict, List


@dataclass
class InMemoryTransport:
    """Stores messages that would otherwise be handed off to Kafka."""

    messages: List[Dict[str, Any]] = field(default_factory=list)

    def send(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        message_id = len(self.messages) + 1
        record = {"id": message_id, "payload": payload}
        self.messages.append(record)
        return {"message_id": message_id, "stored": len(self.messages)}

    def drain(self) -> List[Dict[str, Any]]:
        drained = list(self.messages)
        self.messages.clear()
        return drained


TRANSPORT = InMemoryTransport()
