"""Claude Code safety checks under full access: record, escalate, grant once.

Under ``bypassPermissions`` Claude Code still calls ``can_use_tool`` for the
safety checks permission rules never skip (an ``rm`` on a possibly empty
variable, an ``rm`` inside an unparsable ``sh -c``). The adapter declines them
at once (the turn never waits) and records a *safety block*: the exact tool
call and the CLI reason. ``thread/safetyCheck/blocked`` tells the clients;
cutex shows it to the owner as a "needs you" item.

The owner may grant one exact retry (``thread/safetyCheck/grant``): the next
``can_use_tool`` call on the same thread with the same tool and the same
significant input within :data:`GRANT_SECONDS` is allowed and uses the grant
up. Anything else is declined as before. Grants live in the adapter state
database, so they survive an adapter restart, and are never reusable.

Only an interactive controller (cutex Management, which relays the owner's
decision from its owner-only route, or the attached TUI) may grant or
dismiss, and it must say the owner decided (``decidedBy.kind == "owner"``).
"""
from __future__ import annotations

import hashlib
import json
import time

from .errors import RpcError, require, text
from .store import dump, identifier

GRANT_SECONDS = 30 * 60
GRANT_HARD_CAP_SECONDS = 2 * 60 * 60
METHODS = {'thread/safetyCheck/list', 'thread/safetyCheck/grant', 'thread/safetyCheck/dismiss'}
BLOCKED_EVENT = 'thread/safetyCheck/blocked'
UPDATED_EVENT = 'thread/safetyCheck/updated'
STATES = {'blocked', 'granted', 'used', 'dismissed', 'expired'}
# Presentation-only fields of a tool input; a retry may word them differently.
COSMETIC_KEYS = {'description'}
SHELL_TOOLS = {'Bash', 'PowerShell'}
SHELL_RETRY_KEYS = COSMETIC_KEYS | {'timeout', 'run_in_background'}
MAX_INPUT_BYTES = 65536
HARD_STALE = ('superseded', 'sameCommandSucceeded')


def significant_input(name: str, arguments: dict) -> dict:
    ignored = SHELL_RETRY_KEYS if name in SHELL_TOOLS else COSMETIC_KEYS
    result = {k: v for k, v in arguments.items() if k not in ignored}
    if name in SHELL_TOOLS and result.get('dangerouslyDisableSandbox') is False:
        del result['dangerouslyDisableSandbox']
    return result


def shell_cwd(name: str, cwd: object) -> str | None:
    return cwd if name in SHELL_TOOLS and isinstance(cwd, str) and cwd else None


def grant_key(name: str, arguments: dict, *, cwd: str | None = None, legacy: bool = False) -> str:
    raw = dump({'tool': name, 'input': significant_input(name, arguments),
                **({'shellCwd': shell_cwd(name, cwd), 'legacyCwd': legacy} if name in SHELL_TOOLS else {})})
    return hashlib.sha256(raw.encode('utf-8')).hexdigest()


def completed_result(result, *, shell):
    return not (shell and isinstance(result, dict) and any(result.get(key) for key in (
        'interrupted', 'backgroundTaskId', 'task_id', 'background_task_id')))


def iso(seconds: float | None) -> str | None:
    if seconds is None:
        return None
    return time.strftime('%Y-%m-%dT%H:%M:%S', time.gmtime(seconds)) + f'.{int(seconds * 1000) % 1000:03d}Z'


class SafetyGrants:
    def __init__(self, server):
        self.server = server
        self.db = server.store.db
        self.db.execute('''CREATE TABLE IF NOT EXISTS safety_blocks(
            id TEXT PRIMARY KEY, thread_id TEXT NOT NULL, turn_id TEXT, item_id TEXT,
            tool_name TEXT NOT NULL, tool_input TEXT NOT NULL, grant_key TEXT NOT NULL,
            command TEXT NOT NULL, reason TEXT NOT NULL, source TEXT,
            state TEXT NOT NULL, created REAL NOT NULL,
            decided REAL, decided_by TEXT, expires REAL, used REAL, used_call_id TEXT)''')
        columns = {row[1] for row in self.db.execute('PRAGMA table_info(safety_blocks)')}
        for name, kind in [('notice_input_id', 'TEXT'), ('notice_read', 'REAL'), ('hard_expires', 'REAL'),
                           ('stale_at', 'REAL'), ('stale_reason', 'TEXT')]:
            if name not in columns:
                self.db.execute(f'ALTER TABLE safety_blocks ADD COLUMN {name} {kind}')
        if 'hook_cwd' not in columns:
            with self.server.store.transaction():
                self.db.execute('ALTER TABLE safety_blocks ADD COLUMN hook_cwd TEXT')
                rows = self.db.execute("SELECT id,tool_name,tool_input FROM safety_blocks "
                                       "WHERE tool_name IN ('Bash','PowerShell')").fetchall()
                self.db.executemany('UPDATE safety_blocks SET grant_key=? WHERE id=?',
                                    ((grant_key(row['tool_name'], json.loads(row['tool_input']), legacy=True), row['id'])
                                     for row in rows))
        self.db.execute('CREATE INDEX IF NOT EXISTS safety_blocks_notices ON safety_blocks(thread_id,notice_input_id)')
        self.db.execute('CREATE INDEX IF NOT EXISTS safety_blocks_grants ON safety_blocks(thread_id, grant_key, state)')

    # ---------------------------------------------------------------- wire

    def wire(self, row) -> dict:
        state = row['state']
        now = time.time()
        if state == 'granted' and row['expires'] is not None and row['expires'] <= now:
            state = 'expired'
        return {'blockId': row['id'], 'threadId': row['thread_id'], 'turnId': row['turn_id'],
                'itemId': row['item_id'], 'toolName': row['tool_name'],
                'toolInput': json.loads(row['tool_input']), 'command': row['command'],
                'reason': row['reason'], 'source': json.loads(row['source']) if row['source'] else None,
                'state': state, 'blockedAt': iso(row['created']), 'decidedAt': iso(row['decided']),
                'decidedBy': json.loads(row['decided_by']) if row['decided_by'] else None,
                'expiresAt': iso(row['expires']), 'usedAt': iso(row['used']),
                'grantSeconds': GRANT_SECONDS, 'noticeInputId': row['notice_input_id'],
                'noticeReadAt': iso(row['notice_read']), 'hardExpiresAt': iso(row['hard_expires']),
                **({'hookCwd': row['hook_cwd']} if row['hook_cwd'] is not None else {}),
                **({'staleAt': iso(row['stale_at']), 'staleReason': row['stale_reason']}
                   if row['stale_reason'] else {})}

    def row(self, tid: str, block_id: str):
        row = self.db.execute('SELECT * FROM safety_blocks WHERE id=? AND thread_id=?', (block_id, tid)).fetchone()
        if row is None:
            raise RpcError(-32004, 'no such safety block on this thread', {'code': 'safety_block_not_found'})
        return row

    # ------------------------------------------------------------ runtime

    async def record(self, tid: str, turn_id: str | None, item_id: str | None, name: str, arguments: dict,
                     command: str, reason: str, *, cwd: str | None = None) -> dict:
        """A declined safety check: store it and return its wire form."""
        block_id = 'sb-' + identifier()
        source = self.server.store.turn_source(turn_id) if turn_id else None
        with self.server.store.transaction():
            now = time.time()
            cwd = shell_cwd(name, cwd)
            key = grant_key(name, arguments, cwd=cwd)
            changed = self._retire_matching(tid, key, 'superseded', now)
            self.db.execute('INSERT INTO safety_blocks(id,thread_id,turn_id,item_id,tool_name,tool_input,grant_key,command,'
                            'reason,source,state,created,hook_cwd) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)',
                            (block_id, tid, turn_id, item_id, name, dump(arguments), key,
                             command, reason, dump(source) if source else None, 'blocked', now, cwd))
        await self.publish_stale(tid, changed)
        return self.wire(self.row(tid, block_id))

    def _retire_matching(self, tid, key, reason, now):
        return self.db.execute("""UPDATE safety_blocks SET stale_at=?, stale_reason=?
            WHERE thread_id=? AND grant_key=? AND state='blocked'
            AND (stale_reason IS NULL OR stale_reason='turnMovedOn') RETURNING id""",
            (now, reason, tid, key)).fetchall()

    async def tool_succeeded(self, tid, key):
        if not self.db.execute("SELECT 1 FROM safety_blocks WHERE thread_id=? AND grant_key=? AND state='blocked' LIMIT 1",
                               (tid, key)).fetchone():
            return
        rows = self._retire_matching(tid, key, 'sameCommandSucceeded', time.time())
        await self.publish_stale(tid, rows)

    def reconcile_stale(self, tid):
        """Backfill durable evidence visible to this adapter, including after a restart."""
        if not self.db.execute("SELECT 1 FROM safety_blocks WHERE thread_id=? AND state='blocked' AND stale_reason IS NULL LIMIT 1",
                               (tid,)).fetchone():
            return []
        now = time.time()
        with self.server.store.transaction():
            duplicates = self.db.execute("""UPDATE safety_blocks AS older SET stale_at=?, stale_reason='superseded'
                WHERE older.thread_id=? AND older.state='blocked'
                AND (older.stale_reason IS NULL OR older.stale_reason='turnMovedOn')
                AND EXISTS (SELECT 1 FROM safety_blocks newer WHERE newer.thread_id=older.thread_id
                    AND newer.grant_key=older.grant_key AND newer.rowid>older.rowid) RETURNING id""", (now, tid)).fetchall()
            moved = self.db.execute("""UPDATE safety_blocks AS block SET stale_at=?, stale_reason='turnMovedOn'
                WHERE block.thread_id=? AND block.state='blocked' AND block.stale_reason IS NULL
                AND EXISTS (SELECT 1 FROM turns original JOIN turns later ON later.thread_id=original.thread_id
                    WHERE original.id=block.turn_id AND original.thread_id=block.thread_id
                    AND original.completed IS NOT NULL AND later.rowid>original.rowid
                    AND later.state='completed' AND later.completed IS NOT NULL AND later.reverted=0)
                RETURNING id""", (now, tid)).fetchall()
        return duplicates + moved

    async def publish_stale(self, tid, rows):
        for row in rows:
            block = self.wire(self.row(tid, row['id']))
            await self.server.engine.emit(tid, UPDATED_EVENT, {'threadId': tid, 'block': block})

    def consume(self, tid: str, name: str, arguments: dict, call_id: str | None, *,
                cwd: str | None = None) -> dict | None:
        """Use up a live grant for exactly this call; the used block or None."""
        cwd = shell_cwd(name, cwd)
        if name in SHELL_TOOLS and cwd is None:
            return None
        key, now = grant_key(name, arguments, cwd=cwd), time.time()
        legacy_key = grant_key(name, arguments, legacy=True) if name in SHELL_TOOLS else None
        with self.server.store.transaction():
            row = self.db.execute("SELECT * FROM safety_blocks WHERE thread_id=? AND state='granted' AND expires>? "
                                  'AND grant_key IN (?,?) '
                                  'ORDER BY (grant_key=?) DESC, decided LIMIT 1',
                                  (tid, now, key, legacy_key, key)).fetchone()
            if row is None:
                return None
            self.db.execute("UPDATE safety_blocks SET state='used',used=?,used_call_id=? WHERE id=? AND state='granted'",
                            (now, call_id, row['id']))
        return self.wire(self.row(tid, row['id']))

    def record_notice_read(self, tid: str, message_id: str) -> dict | None:
        """Only the native external-input receipt path calls this. Offering is not reading."""
        now = time.time()
        with self.server.store.transaction():
            row = self.db.execute("SELECT * FROM safety_blocks WHERE thread_id=? AND notice_input_id=? AND state='granted' AND notice_read IS NULL AND hard_expires>?", (tid, message_id, now)).fetchone()
            if row is None:
                return
            self.db.execute('UPDATE safety_blocks SET notice_read=?,expires=? WHERE id=?',
                            (now, min(now + GRANT_SECONDS, row['hard_expires']), row['id']))
        return self.wire(self.row(tid, row['id']))

    async def notice_read(self, tid: str, message_id: str) -> None:
        block = self.record_notice_read(tid, message_id)
        if block is not None:
            await self.server.engine.emit(tid, UPDATED_EVENT, {'threadId': tid, 'block': block})

    # ----------------------------------------------------------- protocol

    async def dispatch(self, peer, method: str, params: dict) -> dict:
        tid = text(params.get('threadId'), 'threadId', limit=256)
        self.server.store.thread(tid)
        if method == 'thread/safetyCheck/list':
            require(set(params) <= {'threadId', 'state'}, 'only threadId and state are accepted')
            state = params.get('state')
            require(state is None or state in STATES, 'unknown state')
            self.reconcile_stale(tid)
            rows = self.db.execute('SELECT * FROM safety_blocks WHERE thread_id=? ORDER BY created DESC LIMIT 200', (tid,)).fetchall()
            blocks = [self.wire(r) for r in rows]
            return {'data': [b for b in blocks if state is None or b['state'] == state]}
        require(set(params) <= {'threadId', 'blockId', 'decidedBy', 'noticeInputId'}, 'only threadId, blockId, decidedBy and noticeInputId are accepted')
        block_id = text(params.get('blockId'), 'blockId', limit=128)
        decided_by = params.get('decidedBy')
        # Only a controller that relays human decisions, and only for the owner.
        if not peer.interactive or not isinstance(decided_by, dict) or decided_by.get('kind') != 'owner':
            raise RpcError(-32003, 'only the owner can decide on a safety block',
                           {'code': 'owner_required'})
        require(set(decided_by) <= {'kind', 'id'} and (decided_by.get('id') is None or isinstance(decided_by['id'], str)),
                'decidedBy must be {kind: "owner", id?}')
        notice = params.get('noticeInputId')
        require(notice is None or (isinstance(notice, str) and notice.startswith('alarm-approval-') and len(notice) <= 200),
                'noticeInputId must name an approval notice')
        with self.server.store.transaction():
            row = self.row(tid, block_id)
            if row['state'] != 'blocked':
                raise RpcError(-32009, f'safety block already {self.wire(row)["state"]}',
                               {'code': 'safety_block_closed', 'block': self.wire(row)})
            now = time.time()
            if method == 'thread/safetyCheck/grant':
                if row['stale_reason'] in HARD_STALE:
                    raise RpcError(-32009, 'a later attempt made this safety block stale',
                                   {'code': 'safety_block_stale', 'block': self.wire(row)})
                # A block from a previously loaded adapter may predate the
                # additive stale columns. Check newer occurrences atomically.
                if self.db.execute('''SELECT 1 FROM safety_blocks newer JOIN safety_blocks older ON older.id=?
                    WHERE newer.thread_id=older.thread_id AND newer.grant_key=older.grant_key
                    AND newer.rowid>older.rowid LIMIT 1''', (block_id,)).fetchone():
                    block = self.wire(row)
                    block.update(staleReason='superseded', staleAt=iso(now))
                    raise RpcError(-32009, 'a later attempt made this safety block stale',
                                   {'code': 'safety_block_stale', 'block': block})
                cap = now + GRANT_HARD_CAP_SECONDS if notice else None
                self.db.execute("UPDATE safety_blocks SET state='granted',decided=?,decided_by=?,expires=?,notice_input_id=?,hard_expires=? WHERE id=?",
                                (now, dump(decided_by), cap or now + GRANT_SECONDS, notice, cap, block_id))
            else:
                self.db.execute("UPDATE safety_blocks SET state='dismissed',decided=?,decided_by=? WHERE id=?",
                                (now, dump(decided_by), block_id))
        block = self.wire(self.row(tid, block_id))
        await self.server.engine.emit(tid, UPDATED_EVENT, {'threadId': tid, 'block': block})
        return {'block': block}
