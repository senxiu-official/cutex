#!/usr/bin/env python3
"""OFFLINE test process. Not Claude, not an SDK, never contacts a network.

A tiny line-protocol peer lets the real adapter/owner tests observe OS process
lifetimes and native-like session persistence, rather than asserting fake PIDs.
"""
import json
import os
from pathlib import Path
import sys
import uuid

sid, home, resume = sys.argv[1:]
store = Path(home) / '.fixture-sessions'
store.mkdir(parents=True, exist_ok=True)
path = store / (sid + '.json')
if resume == 'yes' and not path.exists():
    raise SystemExit(31)
data = json.loads(path.read_text()) if path.exists() else {'sid': sid, 'prompts': []}
path.write_text(json.dumps(data))
pending = None

def emit(value):
    print(json.dumps(value), flush=True)

def reply(text, *, interrupted=False):
    global pending
    if not interrupted:
        emit({'type': 'assistant', 'session_id': sid, 'content': [{'type': 'text', 'text': '[FIXTURE] ' + text}]})
    emit({'type': 'result', 'session_id': sid, 'subtype': 'success', 'is_error': interrupted,
          'terminal_reason': 'aborted_tools' if interrupted else 'completed', 'num_turns': 1,
          'usage': {'input_tokens': 2, 'output_tokens': 3}})
    pending = None

emit({'type': 'system', 'subtype': 'init', 'data': {'session_id': sid}})
# Like Claude Code, a query arriving while an autonomous turn runs is queued
# and answered after that turn's Result.
autonomous_open = False
queued = []
lines = iter(sys.stdin)
while True:
    if queued and not autonomous_open:
        command = queued.pop(0)
    else:
        line = next(lines, None)
        if line is None:
            break
        command = json.loads(line)
    if command['type'] == 'query' and autonomous_open:
        queued.append(command)
    elif command['type'] == 'query':
        prompt = command['prompt']
        data['prompts'].append(prompt)
        path.write_text(json.dumps(data))
        pending = str(uuid.uuid4())
        if prompt == 'CRASH':
            os._exit(17)
        elif prompt == 'HANG':
            pass
        elif prompt.startswith('TOOL:'):
            name = prompt[5:]
            args = {'path': 'hello.txt'} if name == 'read_file' else {}
            emit({'fixture_tool': True, 'session_id': sid, 'call_id': pending, 'name': name, 'args': args})
        elif prompt == 'HISTORY':
            reply('|'.join(data['prompts']))
        elif prompt.startswith('USAGE:'):
            # One model request with usage, as Claude Code streams it: `message_start`, then the
            # assistant message (`parent` frames it as a subagent's request).
            spec = json.loads(prompt[6:])
            for frame in spec.get('frames', [spec]):
                parent = {'parent_tool_use_id': frame['parent']} if frame.get('parent') else {}
                emit({'type': 'stream_event', 'session_id': sid, 'uuid': str(uuid.uuid4()), **parent,
                      'event': {'type': 'message_start', 'message': {'id': frame['id'], 'usage': frame['usage']}}})
                emit({'type': 'assistant', 'session_id': sid, 'message_id': frame['id'], 'usage': frame['usage'], **parent,
                      'content': [{'type': 'text', 'text': '[FIXTURE] usage'}]})
            reply('done')
        else:
            reply(prompt)
    elif command['type'] == 'tool_result':
        if command['call_id'] == pending:
            reply(command['text'])
    elif command['type'] == 'interrupt':
        if not command.get('drop') and pending:
            reply('', interrupted=True)
    elif command['type'] == 'autonomous':
        # A turn Claude Code starts by itself (a background task finished): its
        # frames, then its Result only if `finish`. No adapter query is involved.
        emit({'type': 'assistant', 'session_id': sid, 'content': [{'type': 'text', 'text': '[FIXTURE] ' + command['text']}]})
        # `hold: false`: a turn whose Result the adapter never sees.
        autonomous_open = command.get('hold', True) and not command.get('finish')
        if command.get('finish'):
            emit({'type': 'result', 'session_id': sid, 'subtype': 'success', 'is_error': False,
                  'terminal_reason': 'completed', 'num_turns': 1, 'usage': {'input_tokens': 2, 'output_tokens': 3}})
    elif command['type'] == 'idle_event':
        emit({'type': 'TaskNotificationMessage', 'session_id': sid, 'status': 'completed', 'message': 'not public log content'})
