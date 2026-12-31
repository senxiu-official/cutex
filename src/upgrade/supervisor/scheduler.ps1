# $payload is base64-encoded JSON. No path, account or XML is parsed as code.
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false)
$request = [Text.Encoding]::UTF8.GetString([Convert]::FromBase64String($payload)) | ConvertFrom-Json
$sid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
function Resolve-Sid([string]$user) {
    if ($user.StartsWith('S-1-')) { return $user }
    return ([Security.Principal.NTAccount]$user).Translate([Security.Principal.SecurityIdentifier]).Value
}
function Missing($exception) {
    while ($exception.InnerException) { $exception = $exception.InnerException }
    return $exception.HResult -in @(-2147024894, -2147024893)
}
$scheduler = New-Object -ComObject Schedule.Service
$scheduler.Connect()
$privateHost = (Test-Path Env:RUNTIME_HOST_STATE_DIR) -or (Test-Path -LiteralPath (Join-Path $env:LOCALAPPDATA 'runtime-host'))
if ($privateHost -and $request.action -ne 'inspect') { throw 'Private controller present' }
$found = @()
foreach ($candidate in $request.names) {
    try { $task = $scheduler.GetFolder((Split-Path -Parent $candidate)).GetTask((Split-Path -Leaf $candidate)) }
    catch { if (Missing $_.Exception) { continue } else { throw } }
    $definition = $task.Definition
    if ($definition.Actions.Count -ne 1 -or $definition.Triggers.Count -ne 1) { throw 'Unexpected task actions or triggers' }
    $action = $definition.Actions.Item(1)
    $trigger = $definition.Triggers.Item(1)
    $principal = $definition.Principal
    if ($action.Type -ne 0 -or $trigger.Type -ne 9 -or !$trigger.Enabled -or
        $trigger.EndBoundary -or $trigger.Repetition.Interval -or
        $principal.RunLevel -ne 0 -or $principal.LogonType -ne 3 -or
        $definition.Settings.MultipleInstances -ne 2 -or !$definition.Settings.AllowDemandStart) {
        throw 'Unrecognized supervisor task policy'
    }
    # Keep the exact XML fingerprint for each write. The run receipt also
    # compares the definition across Enabled changes, retaining trigger state.
    $xml = $task.Xml
    $hash = [Security.Cryptography.SHA256]::Create().ComputeHash([Text.Encoding]::UTF8.GetBytes($xml))
    [xml]$copy = $xml
    $setting = $copy.SelectSingleNode('/*[local-name()="Task"]/*[local-name()="Settings"]/*[local-name()="Enabled"]')
    if ($null -ne $setting) { $null = $setting.ParentNode.RemoveChild($setting) }
    $stable = [Security.Cryptography.SHA256]::Create().ComputeHash([Text.Encoding]::UTF8.GetBytes($copy.OuterXml))
    $instances = $task.GetInstances(0)
    if ($instances.Count -gt 1 -or $task.State -notin @(1,3,4)) { throw 'Uncertain task state' }
    $found += @{
        name=$task.Path; sid=(Resolve-Sid $principal.UserId); trigger=(Resolve-Sid $trigger.UserId)
        description=$definition.RegistrationInfo.Description; command=$action.Path
        arguments=$action.Arguments; base=$action.WorkingDirectory; enabled=$task.Enabled
        running=($instances.Count -gt 0 -or $task.State -eq 4)
        fingerprint=[Convert]::ToBase64String($hash)
        definition=[Convert]::ToBase64String($stable)
    }
}
if ($request.action -eq 'inspect') {
    @{ sid=$sid; tasks=$found; private=$privateHost } | ConvertTo-Json -Depth 4 -Compress
    return
}
if ($request.sid -cne $sid -or $request.name -cnotin $request.names) { throw 'Task identity changed' }
$folderPath = Split-Path -Parent $request.name
$leaf = Split-Path -Leaf $request.name
if ($request.action -eq 'create') {
    if ($found.Count -ne 0) { throw 'Task already registered' }
    try { $folder = $scheduler.GetFolder($folderPath) }
    catch {
        if (!(Missing $_.Exception)) { throw }
        $folder = $scheduler.GetFolder('\').CreateFolder($folderPath, $null)
    }
    # TASK_CREATE | TASK_DISABLE, TASK_LOGON_INTERACTIVE_TOKEN. Never update.
    $null = $folder.RegisterTask($leaf, $request.xml, 10, $sid, $null, 3, $null)
    return
}
if ($found.Count -ne 1 -or $found[0].name -cne $request.name -or
    $found[0].fingerprint -cne $request.fingerprint) { throw 'Task registration changed' }
$folder = $scheduler.GetFolder($folderPath)
$target = $folder.GetTask($leaf)
$current = [Security.Cryptography.SHA256]::Create().ComputeHash([Text.Encoding]::UTF8.GetBytes($target.Xml))
if ([Convert]::ToBase64String($current) -cne $request.fingerprint) { throw 'Task changed before operation' }
switch ($request.action) {
    'disable' { $target.Enabled = $false }
    'enable'  { $target.Enabled = $true }
    'run'     { if ($target.Enabled -and $target.State -eq 3) { $null = $target.Run($null) } else { throw 'Task no longer ready' } }
    'delete'  {
        if ($target.Enabled -or $target.State -ne 1 -or $target.GetInstances(0).Count -ne 0) { throw 'Task no longer stopped' }
        $folder.DeleteTask($leaf, 0)
    }
    default { throw 'Unknown scheduler action' }
}
