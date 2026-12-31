"""Adapt historical Cutex calls to the announced catalog, never to a broader one."""
from copy import deepcopy


_RENAMED = {'profile_list': 'account_list', 'pa_profile_quota': 'pa_account_quota',
            'pa_profile_suggest': 'pa_account_suggest'}
_PATHS = {
    'agent_create': ('profile',),
    'member_replace': ('successor', 'profile'),
    'workflow_start': ('default_profile',),
    'pa_account_quota': ('profileId',),
    'pa_account_suggest': ('profileId',),
    'pa_reset_credit_list': ('profileId',),
    'pa_reset_credit_request': ('profileId',),
}


def announced_name(name, catalog):
    target = _RENAMED.get(name)
    return target if target and target in catalog else name


def current_name(name, registry):
    if name not in _RENAMED:
        return name
    target = _RENAMED[name]
    return target if getattr(registry.tools.get(target), 'mcp_server', None) == 'cutex' else name


def account_arguments(name, args, schema):
    """Only known argument positions. Preserve opaque payloads and the original invocation."""
    if not isinstance(args, dict):
        return args
    path = _PATHS.get(name)
    operation = args.get('operation')
    if isinstance(operation, dict):
        kind = operation.get('kind')
        if name == 'pa_project_manage':
            if kind == 'createProject':
                path = ('operation', 'setup', 'director', 'profile')
            elif kind == 'createHelper':
                path = ('operation', 'spec', 'profile')
        elif name == 'pa_self_action' and kind in ('profile', 'account'):
            path = ('operation', 'profile')
    if not path:
        return args
    # A new adapter can start on the old host. Only translate if this tool's
    # schema already has the new property at the expected path.
    old = path[-1]
    new = old.replace('profile', 'account')
    value = args
    for key in path[:-1]:
        value = value.get(key)
        if not isinstance(value, dict):
            return args
        schema = schema.get('properties', {}).get(key, {})
        if 'oneOf' in schema:
            kind = 'account' if name == 'pa_self_action' else operation.get('kind')
            schema = next((v for v in schema['oneOf']
                           if v.get('properties', {}).get('kind', {}).get('const') == kind), {})
    if new not in schema.get('properties', {}):
        return args
    result = deepcopy(args)
    target = result
    for key in path[:-1]:
        target = target[key]
    if name == 'pa_self_action':
        target['kind'] = 'account'
    # Both spellings together must fail the schema's additionalProperties check.
    if old in target and new not in target:
        target[new] = target.pop(old)
    return result
