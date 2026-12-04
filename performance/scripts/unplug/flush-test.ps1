# Checks whether a device keeps what FlushFileBuffers has confirmed, independently of dfs.
# DESIGN-DURABILITY-001 assumes that it does. Runs in Windows PowerShell.
#
#   flush-test.ps1 -Drive E: [-PullAfter 10]      write until the device is pulled
#   flush-test.ps1 -Drive E: -NoPull [-Seconds 5] write for a while, then check
#   flush-test.ps1 -Drive E: -Check               check after the device is back
#
# The writer appends 4 KiB blocks to <drive>\dfs-flush-test.bin. Every block names its own index.
# After each block it calls FlushFileBuffers, and only after that returns it records the index in
# .local/unplug/flush-ack.txt on the system drive. The check then expects every recorded block on
# the device, intact. A missing, zeroed or wrong block that was recorded means that the device or
# its driver confirmed a flush that did not reach the medium.
#
# Appending covers the file system's metadata as well: the file grows, so the flush also has to
# make its new size durable.
param(
  [Parameter(Mandatory = $true)][string]$Drive,
  [int]$PullAfter = 10,
  [switch]$NoPull,
  [int]$Seconds = 5,
  [switch]$Check
)
$ErrorActionPreference = 'Stop'
$blockSize = 4096
$root = (Resolve-Path "$PSScriptRoot\..\..\..").Path
$state = Join-Path $root '.local\unplug'
$file = Join-Path "$Drive\" 'dfs-flush-test.bin'
$ackFile = Join-Path $state 'flush-ack.txt'

# The content of block $index as text: a line naming the index, repeated to fill the block.
function Get-BlockText([long]$index) {
  $line = ('dfs flush test block {0:D10}' -f $index) + "`n"
  return ($line * [Math]::Ceiling($blockSize / $line.Length)).Substring(0, $blockSize)
}

function Get-Block([long]$index) {
  return , [System.Text.Encoding]::ASCII.GetBytes((Get-BlockText $index))
}

# Shows a window on top of every other window, after a sound, from a separate process.
function Show-Window([string]$text, [string]$icon, [int]$delay) {
  $script = "Start-Sleep -Seconds $delay; Add-Type -AssemblyName System.Windows.Forms; " +
    "[System.Media.SystemSounds]::Hand.Play(); " +
    "[void][System.Windows.Forms.MessageBox]::Show('$text', 'dfs flush test', 'OK', '$icon', " +
    "'Button1', 'DefaultDesktopOnly')"
  $encoded = [Convert]::ToBase64String([System.Text.Encoding]::Unicode.GetBytes($script))
  Start-Process powershell.exe -WindowStyle Hidden `
    -ArgumentList '-NoProfile', '-EncodedCommand', $encoded
}

if ($Check) {
  $lines = @(Get-Content $ackFile | Where-Object { $_ -ne '' })
  $acked = $lines.Count
  $bytes = [System.IO.File]::ReadAllBytes($file)
  $present = [Math]::Floor($bytes.Length / $blockSize)
  $zeroed = 0; $wrong = 0; $missing = 0; $first = -1
  for ($index = 0; $index -lt $acked; $index++) {
    if ($index -ge $present) { $missing++; if ($first -lt 0) { $first = $index }; continue }
    $actual = [System.Text.Encoding]::ASCII.GetString($bytes, $index * $blockSize, $blockSize)
    if ($actual -cne (Get-BlockText $index)) {
      if ($actual.Trim([char]0) -eq '') { $zeroed++ } else { $wrong++ }
      if ($first -lt 0) { $first = $index }
    }
  }
  "confirmed blocks: $acked, blocks on the device: $present, file size: $($bytes.Length) bytes"
  "confirmed but missing: $missing, zeroed: $zeroed, wrong: $wrong"
  if ($missing + $zeroed + $wrong -eq 0) {
    'PASS: every confirmed block is on the device'
    exit 0
  }
  "FAIL: the first confirmed block that is not on the device is $first"
  exit 1
}

New-Item -ItemType Directory -Force $state | Out-Null
if (Test-Path $file) { Remove-Item $file }
$ack = New-Object System.IO.StreamWriter($ackFile, $false)
$ack.AutoFlush = $true
$stream = New-Object System.IO.FileStream($file, 'CreateNew', 'Write', 'None', $blockSize)
if (-not $NoPull) {
  Show-Window 'Get ready: the flush test writes now. Pull when the next window says so.' 'Warning' 0
  Show-Window 'PULL THE DEVICE NOW' 'Error' $PullAfter
}
$limit = if ($NoPull) { $Seconds } else { $PullAfter + 60 }
$clock = [System.Diagnostics.Stopwatch]::StartNew()
$index = 0
$stopped = 'the time limit ran out'
while ($clock.Elapsed.TotalSeconds -lt $limit) {
  $block = Get-Block $index
  try {
    $stream.Write($block, 0, $blockSize)
    $stream.Flush($true)
  } catch {
    $stopped = "the device failed: $($_.Exception.Message)"
    break
  }
  $ack.WriteLine($index)
  $index++
}
$ack.Close()
try { $stream.Close() } catch { }
$rate = [Math]::Round($index / $clock.Elapsed.TotalSeconds)
$elapsed = [Math]::Round($clock.Elapsed.TotalSeconds, 1)
"wrote and confirmed $index blocks in $elapsed s ($rate per s); $stopped"
