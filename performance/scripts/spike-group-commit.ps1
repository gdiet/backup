# SPIKE, throwaway (branch spike/group-commit-sync): runs ingest.ps1 once per mode of the spike's
# group commit, interleaving the modes within every run, so that order effects such as operating
# system write-back left over from the previous ingest spread evenly over the modes.
#
#   spike-group-commit.ps1 -SourceRoot <dir> -RepoBase <dir> [-Runs 5] [-SmallCount 4000] [-LargeCount 100]
#
# Modes: baseline (one commit per operation), nosync (group commit without store sync), sync (store
# sync before every group commit), nosync-secs1 and sync-secs1 (as nosync and sync, with groups of at
# most one second, which separates the cost of a commit from the cost of a sync).

param(
    [Parameter(Mandatory = $true)][string]$SourceRoot,
    [Parameter(Mandatory = $true)][string]$RepoBase,
    [int]$Runs = 5,
    [int]$SmallCount = 4000,
    [int]$LargeCount = 100
)

$ErrorActionPreference = "Stop"
$ingest = Join-Path $PSScriptRoot "ingest.ps1"

$modes = @(
    @{ Name = "baseline"; Group = $null; Secs = $null },
    @{ Name = "nosync"; Group = "nosync"; Secs = $null },
    @{ Name = "sync"; Group = "sync"; Secs = $null },
    @{ Name = "nosync-secs1"; Group = "nosync"; Secs = "1" },
    @{ Name = "sync-secs1"; Group = "sync"; Secs = "1" }
)
$workloads = @(
    @{ Workload = "file100b"; Count = $SmallCount },
    @{ Workload = "file10mb"; Count = $LargeCount }
)

function Set-OrClear([string]$name, $value) {
    if ($null -eq $value) { Remove-Item "Env:$name" -ErrorAction SilentlyContinue }
    else { Set-Item "Env:$name" $value }
}

foreach ($w in $workloads) {
    for ($run = 1; $run -le $Runs; $run++) {
        foreach ($m in $modes) {
            Set-OrClear "DFS_SPIKE_GROUP" $m.Group
            Set-OrClear "DFS_SPIKE_GROUP_SECS" $m.Secs
            "=== {0} -Count {1} run {2} mode {3}" -f $w.Workload, $w.Count, $run, $m.Name
            & $ingest -Workload $w.Workload -Count $w.Count -SourceRoot $SourceRoot -RepoBase $RepoBase -Runs 1
        }
    }
}
Set-OrClear "DFS_SPIKE_GROUP" $null
Set-OrClear "DFS_SPIKE_GROUP_SECS" $null
