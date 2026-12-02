<#
.SYNOPSIS
Per-user Windows Task Scheduler installer for Mnemo Sync v2 (non-elevated, logon trigger, single instance).
Does NOT modify Antigravity/MCP configs or delete queued data on uninstall.
#>
param(
    [ValidateSet('install', 'status', 'uninstall')]
    [string]$Action = 'status',
    [string]$PythonExe = 'pythonw.exe',
    [string]$TaskName = 'MnemoSyncV2',
    [int]$IntervalSeconds = 300
)
$ErrorActionPreference = 'Stop'

if ($Action -eq 'status') {
    $task = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if (-not $task) {
        Write-Output '{"installed": false}'
        exit 0
    }
    $info = Get-ScheduledTaskInfo -TaskName $TaskName
    @{
        installed = $true
        state = [string]$task.State
        last_run = [string]$info.LastRunTime
        last_result = $info.LastTaskResult
    } | ConvertTo-Json
    exit 0
}

if ($Action -eq 'uninstall') {
    $task = Get-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
    if ($task) {
        Stop-ScheduledTask -TaskName $TaskName -ErrorAction SilentlyContinue
        Unregister-ScheduledTask -TaskName $TaskName -Confirm:$false
    }
    Write-Output '{"installed": false, "state_preserved": true}'
    exit 0
}

$act = New-ScheduledTaskAction -Execute $PythonExe -Argument "-m ai_memory.client_sync.cli daemon --interval $IntervalSeconds"
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $env:USERNAME
$settings = New-ScheduledTaskSettingsSet -MultipleInstances IgnoreNew -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 2) -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -Hidden
Register-ScheduledTask -TaskName $TaskName -Action $act -Trigger $trigger -Settings $settings -Description 'Mnemo Sync v2 per-user background uploader' -Force | Out-Null
Write-Output (@{ installed = $true; task_name = $TaskName; interval_seconds = $IntervalSeconds } | ConvertTo-Json)
