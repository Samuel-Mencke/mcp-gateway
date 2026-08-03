$ErrorActionPreference = "Stop"
$base = Join-Path $env:USERPROFILE ".samuel-mcp-runner"
New-Item -ItemType Directory -Force -Path $base,(Join-Path $base "jobs"),(Join-Path $base "results") | Out-Null
$source = Join-Path $env:USERPROFILE "windows-runner.py"
$dest = Join-Path $base "runner.py"
if (Test-Path $source) { Move-Item -Force $source $dest }
$pythonw = (Get-Command pythonw.exe -ErrorAction SilentlyContinue).Source
if (-not $pythonw) { $pythonw = "C:\Users\User\AppData\Local\Programs\Python\Python311\pythonw.exe" }
$identity = [System.Security.Principal.WindowsIdentity]::GetCurrent().Name
$action = New-ScheduledTaskAction -Execute $pythonw -Argument ('"' + $dest + '"')
$trigger = New-ScheduledTaskTrigger -AtLogOn -User $identity
$principal = New-ScheduledTaskPrincipal -UserId $identity -LogonType Interactive -RunLevel Limited
$settings = New-ScheduledTaskSettingsSet -AllowStartIfOnBatteries -DontStopIfGoingOnBatteries -ExecutionTimeLimit ([TimeSpan]::Zero) -RestartCount 3 -RestartInterval (New-TimeSpan -Minutes 1)
Register-ScheduledTask -TaskName "Samuel MCP Desktop Runner" -Action $action -Trigger $trigger -Principal $principal -Settings $settings -Force | Out-Null
Start-ScheduledTask -TaskName "Samuel MCP Desktop Runner"
Start-Sleep -Seconds 4
Get-ScheduledTaskInfo -TaskName "Samuel MCP Desktop Runner" | Select-Object LastRunTime,LastTaskResult,NextRunTime | ConvertTo-Json
Get-Content (Join-Path $base "status.json") -ErrorAction SilentlyContinue
