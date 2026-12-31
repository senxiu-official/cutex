"""Project Claude's summarized thinking blocks into one turn's reasoning items."""
from __future__ import annotations

from .store import identifier


def _identity(value) -> str | None:
    return value if isinstance(value, str) and value else None


class TurnReasoning:
    """Own all identity state for a single main or side turn.

    StreamEvent.uuid identifies one event. The stream's message.id and raw
    block index identify a block across stream restarts. AssistantMessage.uuid
    identifies a canonical SDK message; count visible thinking blocks within
    it because the SDK omits redacted blocks. With a new UUID and no stream
    position, treat a single block as a cumulative snapshot only when its
    text repeats or extends the last confirmed summary in that message.
    """

    def __init__(self, store, emit, thread_id: str, turn_id: str):
        self.store = store
        self.emit = emit
        self.turn_id = turn_id
        self.context = {'threadId': thread_id, 'turnId': turn_id}
        self.live: dict[int, dict] = {}
        self.awaiting: dict[str | None, dict[str, dict]] = {}
        self.message_id: str | None = None
        self.streams: dict[tuple[str, int, bool], dict] = {}
        self.visible: dict[str, list[dict]] = {}
        self.confirmed: dict[tuple[str, str, int], tuple[str | None, dict]] = {}
        self.last_confirmed: dict[str, dict] = {}
        self.redacted: set[str] = set()
        self.replays: dict[str, list[str]] = {}

    async def _publish(self, method: str, item: dict) -> None:
        self.store.put_item(self.turn_id, item)
        await self.emit(self.context['threadId'], method, {**self.context, 'item': item})

    async def _new(self) -> dict:
        item = {'type': 'reasoning', 'id': identifier(), 'summary': [], 'content': []}
        await self._publish('item/started', item)
        return item

    async def message_start(self, message_id) -> None:
        await self.close_open()
        self.awaiting.pop(None, None)  # Anonymous blocks cannot be matched across messages.
        self.message_id = _identity(message_id)

    async def start(self, index: int, *, redacted: bool = False) -> None:
        if index in self.live:
            await self.stop(index)
        key = (self.message_id, index, redacted) if self.message_id else None
        item = self.streams.get(key) if key else None
        if item is None:
            item = await self._new()
            if key:
                self.streams[key] = item
                if not redacted:
                    self.visible.setdefault(self.message_id, []).append(item)
            if redacted:
                self.redacted.add(item['id'])
        else:
            # A replay may split the same summary at different boundaries.
            # Reconcile at stop rather than appending the old prefix twice.
            self.replays[item['id']] = []
        self.live[index] = item

    async def _append(self, item: dict, chunk: str) -> None:
        params = {**self.context, 'itemId': item['id'], 'summaryIndex': 0}
        if not item['summary']:
            item['summary'].append('')
            await self.emit(self.context['threadId'], 'item/reasoning/summaryPartAdded', params, durable=False)
        item['summary'][0] += chunk
        await self.emit(self.context['threadId'], 'item/reasoning/summaryTextDelta',
                        {**params, 'delta': chunk}, durable=False)

    async def delta(self, index: int, chunk: str) -> None:
        if index not in self.live:
            await self.start(index)
        item = self.live[index]
        if item['id'] in self.redacted or not isinstance(chunk, str) or not chunk:
            return
        replay = self.replays.get(item['id'])
        if replay is None:
            await self._append(item, chunk)
        else:
            replay.append(chunk)

    async def _finish(self, item: dict, text: str = '', *, completed: bool = False) -> None:
        # Only compare text after resolving the source identity. A canonical
        # correction replaces the same item; a pure extension emits its suffix.
        previous = item['summary'][0] if item['summary'] else ''
        if text.strip() and text != previous:
            if completed and text.startswith(previous):
                await self._append(item, text[len(previous):])
            else:
                item['summary'] = [text]
        elif completed:
            return
        await self._publish('item/completed', item)

    async def stop(self, index: int) -> None:
        item = self.live.pop(index, None)
        if item is None:
            return
        replay = self.replays.pop(item['id'], None)
        if replay is None:
            await self._finish(item)
        elif item['id'] not in self.redacted:
            text = ''.join(replay)
            # A retry can be cut short before it catches up with the first stream.
            if not item['summary'] or not item['summary'][0].startswith(text):
                await self._finish(item, text, completed=True)
        if item['id'] not in self.redacted:
            self.awaiting.setdefault(self.message_id, {})[item['id']] = item

    async def close_open(self) -> None:
        for index in list(self.live):
            await self.stop(index)

    async def confirm(self, uuid, message_id, ordinal: int, text: str, *, single: bool) -> None:
        uuid, message_id = _identity(uuid), _identity(message_id)
        key = (('uuid', uuid, ordinal) if uuid else
               ('message', message_id, ordinal) if message_id else None)
        known_message, item = self.confirmed.get(key, (None, None)) if key else (None, None)
        # A replay may omit message_id, but two explicit IDs are distinct.
        if message_id and known_message and message_id != known_message:
            item = None
        # A delayed confirmation can follow another stream's message_start.
        current = not message_id or not self.message_id or message_id == self.message_id
        waiting = self.awaiting.get(self.message_id if current else message_id, {})
        pending = next(iter(waiting.values()), None)
        if current and pending is None:
            pending = next((self.live[i] for i in sorted(self.live)
                            if self.live[i]['id'] not in self.redacted), None)

        # Whole-message snapshots count visible positions, skipping redactions.
        visible = self.visible.get(message_id, ()) if message_id else ()
        if not single and ordinal < len(visible):
            item = visible[ordinal]
        elif item is None:
            item = pending
            if single and message_id and item is None:
                # A fresh UUID can also be an independent, unstreamed block.
                last = self.last_confirmed.get(message_id)
                if last is not None and text.startswith(last['summary'][0] if last['summary'] else ''):
                    item = last
        elif single and message_id and pending is not None and visible:
            # A late replay of A must leave B available for B's own UUID.
            # Some SDK variants omit or reuse UUIDs for per-block callbacks.
            # Only rebind a previous confirmation when the callback matches
            # a different, independently streamed block in this same message.
            if pending['summary'] == [text] and (not uuid or item['summary'] != [text]):
                item = pending

        completed = item is not None
        if item is None:
            item = await self._new()
        else:
            waiting.pop(item['id'], None)
            active = next((i for i, block in self.live.items() if block is item), None)
            if active is not None:
                self.live.pop(active)
                completed = self.replays.pop(item['id'], None) is not None
        if key:
            self.confirmed[key] = (message_id or known_message, item)
        # Replaying an older UUID is not a new position in the message.
        if message_id and (not completed or item is pending or message_id not in self.last_confirmed):
            self.last_confirmed[message_id] = item
        await self._finish(item, text, completed=completed)
