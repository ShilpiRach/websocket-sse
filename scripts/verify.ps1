#Requires -Version 7.2
<#
.SYNOPSIS
    Verifies the websocket-sse realtime sample against a running deployment.
.DESCRIPTION
    Default: fast suite (health, version, hook header, chunked stream timing, SSE heartbeat and
    Last-Event-ID resume, long poll, WebSocket upgrade/echo/broadcast/close-uptime, connection counts).
    -IdleTest: proves a silent SSE stream is cut by the proxy idle timeout while a heartbeat SSE stream survives.
    -SoakMinutes N: keeps a WebSocket and a heartbeat SSE stream open for N minutes and reports if/when they drop.
.EXAMPLE
    pwsh -NoProfile -File ./scripts/verify.ps1 -BaseUrl https://<app>.<region>.builder.example
.EXAMPLE
    pwsh -NoProfile -File ./scripts/verify.ps1 -BaseUrl https://<app-url> -IdleTest
.EXAMPLE
    pwsh -NoProfile -File ./scripts/verify.ps1 -BaseUrl https://<app-url> -SoakMinutes 40
#>
param(
    [Parameter(Mandatory = $true)]
    [ValidatePattern("^https?://")]
    [string]$BaseUrl,

    [switch]$IdleTest,

    [ValidateRange(1, 3600)]
    [int]$IdleSeconds = 100,

    [ValidateRange(0, 1440)]
    [int]$SoakMinutes = 0
)

$ErrorActionPreference = "Stop"
$base = $BaseUrl.TrimEnd("/")
$baseUri = [Uri]$base
$origin = $baseUri.GetLeftPart([UriPartial]::Authority)
$wsUrl = ($base -replace "^http", "ws") + "/ws"

$handler = [System.Net.Http.SocketsHttpHandler]::new()
$handler.AllowAutoRedirect = $false
$client = [System.Net.Http.HttpClient]::new($handler)
$client.Timeout = [System.Threading.Timeout]::InfiniteTimeSpan

function Assert-Response {
    param(
        [string]$Path,
        [int]$ExpectedStatus,
        [string]$ExpectedContent,
        [hashtable]$ExpectedHeaders = @{}
    )

    try {
        $response = Invoke-WebRequest -Uri "$base$Path" -SkipHttpErrorCheck -TimeoutSec 30
    }
    catch {
        throw "Request to $Path failed: $($_.Exception.Message)"
    }

    if ($response.StatusCode -ne $ExpectedStatus) {
        throw "$Path returned $($response.StatusCode); expected $ExpectedStatus."
    }

    if ($ExpectedContent -and $response.Content -notmatch [regex]::Escape($ExpectedContent)) {
        throw "$Path did not contain expected content: $ExpectedContent"
    }

    foreach ($header in $ExpectedHeaders.GetEnumerator()) {
        $actual = $response.Headers[$header.Key] -join ","
        if ($actual -ne $header.Value) {
            throw "$Path header $($header.Key) was '$actual'; expected '$($header.Value)'."
        }
    }

    Write-Host "PASS $Path ($ExpectedStatus)"
}

function Open-Stream {
    param([string]$Path, [hashtable]$Headers = @{})

    $request = [System.Net.Http.HttpRequestMessage]::new([System.Net.Http.HttpMethod]::Get, "$base$Path")
    $request.Headers.TryAddWithoutValidation("Accept", "text/event-stream") | Out-Null
    foreach ($header in $Headers.GetEnumerator()) {
        $request.Headers.TryAddWithoutValidation($header.Key, $header.Value) | Out-Null
    }
    $watch = [System.Diagnostics.Stopwatch]::StartNew()
    $response = $client.SendAsync($request, [System.Net.Http.HttpCompletionOption]::ResponseHeadersRead).GetAwaiter().GetResult()
    if ([int]$response.StatusCode -ne 200) {
        throw "$Path returned $([int]$response.StatusCode); expected 200."
    }
    $contentType = $response.Content.Headers.ContentType.MediaType
    $stream = $response.Content.ReadAsStreamAsync().GetAwaiter().GetResult()
    [pscustomobject]@{
        Path        = $Path
        Response    = $response
        ContentType = $contentType
        Reader      = [System.IO.StreamReader]::new($stream)
        Watch       = $watch
        Lines       = [System.Collections.Generic.List[object]]::new()
    }
}

# Reads SSE lines until $Done returns true, the stream ends (EOF or reset), or $TimeoutSeconds elapses
# measured from when the stream was opened. Returns "done", "ended", or "timeout".
function Read-SseUntil {
    param($Sse, [scriptblock]$Done, [double]$TimeoutSeconds)

    while ($true) {
        $remainingMs = [int]($TimeoutSeconds * 1000 - $Sse.Watch.ElapsedMilliseconds)
        if ($remainingMs -le 0) { return "timeout" }
        $cts = [System.Threading.CancellationTokenSource]::new($remainingMs)
        try {
            $line = $Sse.Reader.ReadLineAsync($cts.Token).AsTask().GetAwaiter().GetResult()
        }
        catch [System.OperationCanceledException] {
            return "timeout"
        }
        catch {
            $Sse | Add-Member -Force -NotePropertyName EndError -NotePropertyValue $_.Exception.Message
            $Sse | Add-Member -Force -NotePropertyName EndedAtMs -NotePropertyValue $Sse.Watch.ElapsedMilliseconds
            return "ended"
        }
        finally {
            $cts.Dispose()
        }
        if ($null -eq $line) {
            $Sse | Add-Member -Force -NotePropertyName EndedAtMs -NotePropertyValue $Sse.Watch.ElapsedMilliseconds
            return "ended"
        }
        $Sse.Lines.Add([pscustomobject]@{ AtMs = $Sse.Watch.ElapsedMilliseconds; Text = $line })
        if (& $Done $Sse.Lines) { return "done" }
    }
}

function Close-Stream {
    param($Sse)
    $Sse.Reader.Dispose()
    $Sse.Response.Dispose()
}

function Count-Heartbeats {
    param($Lines)
    @($Lines | Where-Object { $_.Text -like ": heartbeat*" }).Count
}

function Connect-Ws {
    param([string]$Query = "")
    $ws = [System.Net.WebSockets.ClientWebSocket]::new()
    $ws.Options.SetRequestHeader("Origin", $origin)
    try {
        $null = $ws.ConnectAsync([Uri]"$wsUrl$Query", [System.Threading.CancellationToken]::None).GetAwaiter().GetResult()
    }
    catch {
        throw "WebSocket upgrade to $wsUrl$Query failed: $($_.Exception.GetBaseException().Message)"
    }
    $ws
}

function Send-Ws {
    param($Ws, [hashtable]$Message)
    $bytes = [System.Text.Encoding]::UTF8.GetBytes(($Message | ConvertTo-Json -Compress))
    $null = $Ws.SendAsync([ArraySegment[byte]]::new($bytes), [System.Net.WebSockets.WebSocketMessageType]::Text, $true, [System.Threading.CancellationToken]::None).GetAwaiter().GetResult()
}

# Returns the next text message, or a close result object. Timeout cancellation aborts the socket,
# so only use it where a timeout already means failure.
function Receive-Ws {
    param($Ws, [int]$TimeoutSeconds = 10)
    $buffer = [byte[]]::new(65536)
    $text = [System.Text.StringBuilder]::new()
    $cts = [System.Threading.CancellationTokenSource]::new([TimeSpan]::FromSeconds($TimeoutSeconds))
    try {
        do {
            $result = $Ws.ReceiveAsync([ArraySegment[byte]]::new($buffer), $cts.Token).GetAwaiter().GetResult()
            if ($result.MessageType -eq [System.Net.WebSockets.WebSocketMessageType]::Close) {
                return [pscustomobject]@{ type = "__close"; status = [int]$result.CloseStatus; reason = $result.CloseStatusDescription }
            }
            $text.Append([System.Text.Encoding]::UTF8.GetString($buffer, 0, $result.Count)) | Out-Null
        } while (-not $result.EndOfMessage)
    }
    catch [System.OperationCanceledException] {
        throw "WebSocket receive timed out after $TimeoutSeconds s."
    }
    finally {
        $cts.Dispose()
    }
    $text.ToString() | ConvertFrom-Json
}

function Wait-WsMessage {
    param($Ws, [scriptblock]$Match, [string]$Description, [int]$TimeoutSeconds = 10)
    $deadline = [DateTime]::UtcNow.AddSeconds($TimeoutSeconds)
    while ([DateTime]::UtcNow -lt $deadline) {
        $remaining = [Math]::Max(1, [int]($deadline - [DateTime]::UtcNow).TotalSeconds)
        $message = Receive-Ws -Ws $Ws -TimeoutSeconds $remaining
        if (& $Match $message) { return $message }
        if ($message.type -eq "__close") { throw "WebSocket closed ($($message.status) $($message.reason)) while waiting for $Description." }
    }
    throw "Timed out waiting for $Description."
}

function Close-Ws {
    param($Ws)
    if ($Ws.State -eq [System.Net.WebSockets.WebSocketState]::Open -or $Ws.State -eq [System.Net.WebSockets.WebSocketState]::CloseReceived) {
        try {
            $cts = [System.Threading.CancellationTokenSource]::new([TimeSpan]::FromSeconds(5))
            $null = $Ws.CloseOutputAsync([System.Net.WebSockets.WebSocketCloseStatus]::NormalClosure, "verify done", $cts.Token).GetAwaiter().GetResult()
        }
        catch { }
    }
    $Ws.Dispose()
}

function Test-FastSuite {
    Assert-Response -Path "/" -ExpectedStatus 200 -ExpectedContent "WebSocket and SSE realtime sample is running"
    Assert-Response -Path "/api/health" -ExpectedStatus 200 -ExpectedContent '"status":"ok"'
    Assert-Response -Path "/api/version" -ExpectedStatus 200 -ExpectedContent '"app":"websocket-sse"'
    Assert-Response -Path "/middleware-check" -ExpectedStatus 200 -ExpectedContent "Middleware check reached the app" -ExpectedHeaders @{
        "x-builder-apps-proxy" = "active"
    }
    Assert-Response -Path "/assets/app.js" -ExpectedStatus 200 -ExpectedContent "EventSource"

    # /api/stream: 5 chunks 500 ms apart must arrive incrementally (buffered = FAIL).
    $stream = Open-Stream -Path "/api/stream"
    $raw = $stream.Reader.BaseStream
    $buffer = [byte[]]::new(4096)
    $body = [System.Text.StringBuilder]::new()
    $firstMs = $null
    while (($read = $raw.ReadAsync($buffer, 0, $buffer.Length).GetAwaiter().GetResult()) -gt 0) {
        if ($null -eq $firstMs) { $firstMs = $stream.Watch.ElapsedMilliseconds }
        $body.Append([System.Text.Encoding]::UTF8.GetString($buffer, 0, $read)) | Out-Null
    }
    $doneMs = $stream.Watch.ElapsedMilliseconds
    Close-Stream $stream
    if ($body.ToString() -notmatch "chunk 5 of 5") { throw "/api/stream did not return all 5 chunks: $body" }
    if (($doneMs - $firstMs) -lt 1000) {
        throw "/api/stream looks buffered: first bytes at $firstMs ms, complete at $doneMs ms."
    }
    Write-Host "PASS /api/stream streamed incrementally (first bytes $firstMs ms, complete $doneMs ms)"

    # SSE heartbeat: interval=2 must yield >= 3 heartbeat comments within 8 s.
    $sse = Open-Stream -Path "/sse/heartbeat?interval=2"
    if ($sse.ContentType -ne "text/event-stream") { throw "/sse/heartbeat content type was $($sse.ContentType)." }
    $outcome = Read-SseUntil -Sse $sse -TimeoutSeconds 8 -Done { param($lines) (Count-Heartbeats $lines) -ge 3 }
    $beats = Count-Heartbeats $sse.Lines
    $hasRetry = [bool]($sse.Lines | Where-Object Text -match "^retry: \d+$")
    $hasId = [bool]($sse.Lines | Where-Object Text -match "^id: \d+$")
    Close-Stream $sse
    if ($outcome -ne "done") { throw "/sse/heartbeat?interval=2 delivered $beats heartbeats within 8 s ($outcome); expected >= 3." }
    if (-not ($hasRetry -and $hasId)) { throw "/sse/heartbeat did not send retry: and id: fields." }
    Write-Host "PASS /sse/heartbeat?interval=2 delivered $beats heartbeats within $([int]($sse.Watch.Elapsed.TotalSeconds)) s with retry: and id:"

    # Last-Event-ID resume.
    $sse = Open-Stream -Path "/sse/heartbeat?interval=30" -Headers @{ "Last-Event-ID" = "41" }
    $outcome = Read-SseUntil -Sse $sse -TimeoutSeconds 10 -Done { param($lines) [bool]($lines | Where-Object Text -like "data:*") }
    $text = ($sse.Lines.Text) -join "`n"
    Close-Stream $sse
    if ($outcome -ne "done" -or $text -notmatch "id: 42\nevent: ready\ndata: .*""resumedFrom"":41") {
        throw "/sse/heartbeat did not resume from Last-Event-ID 41: $text"
    }
    Write-Host "PASS /sse/heartbeat honors Last-Event-ID (41 -> 42)"

    # Long poll held for the requested time.
    $watch = [System.Diagnostics.Stopwatch]::StartNew()
    $poll = Invoke-RestMethod -Uri "$base/api/long-poll?wait=2" -TimeoutSec 30
    $watch.Stop()
    if ($poll.reason -notin @("timeout", "broadcast") -or ($poll.reason -eq "timeout" -and $watch.ElapsedMilliseconds -lt 1800)) {
        throw "/api/long-poll?wait=2 returned $($poll | ConvertTo-Json -Compress) after $($watch.ElapsedMilliseconds) ms."
    }
    Write-Host "PASS /api/long-poll?wait=2 held $($watch.ElapsedMilliseconds) ms (reason $($poll.reason))"

    # WebSocket: upgrade, echo, broadcast to a second client, connection counts, uptime on close.
    $a = Connect-Ws
    $b = Connect-Ws
    try {
        $welcomeA = Wait-WsMessage -Ws $a -Description "welcome" -Match { param($m) $m.type -eq "welcome" }
        $null = Wait-WsMessage -Ws $b -Description "welcome" -Match { param($m) $m.type -eq "welcome" }
        Write-Host "PASS /ws upgrade succeeded ($wsUrl, id $($welcomeA.id), server ping $($welcomeA.pingSeconds) s)"

        $nonce = [Guid]::NewGuid().ToString("n")
        Send-Ws -Ws $a -Message @{ type = "echo"; text = "echo-$nonce" }
        $null = Wait-WsMessage -Ws $a -Description "echo" -Match { param($m) $m.type -eq "echo" -and $m.text -eq "echo-$nonce" }
        Write-Host "PASS /ws echo round-trip"

        Send-Ws -Ws $a -Message @{ type = "broadcast"; text = "broadcast-$nonce" }
        $null = Wait-WsMessage -Ws $b -Description "broadcast" -Match { param($m) $m.type -eq "broadcast" -and $m.text -eq "broadcast-$nonce" }
        Write-Host "PASS /ws broadcast received by a second client"

        $connections = Invoke-RestMethod -Uri "$base/api/connections" -TimeoutSec 30
        if ($connections.websocket.count -lt 2) {
            throw "/api/connections reported $($connections.websocket.count) WebSocket connections; expected >= 2 (set Maximum replicas = 1)."
        }
        Write-Host "PASS /api/connections reports $($connections.websocket.count) WebSocket connection(s) with uptime"

        Send-Ws -Ws $a -Message @{ type = "bye" }
        $close = Wait-WsMessage -Ws $a -Description "server close" -Match { param($m) $m.type -eq "__close" }
        if ($close.status -ne 1000 -or $close.reason -notmatch "^uptimeMs=\d+$") {
            throw "/ws close was $($close.status) '$($close.reason)'; expected 1000 'uptimeMs=<n>'."
        }
        Write-Host "PASS /ws server reported uptime on close ($($close.reason))"
    }
    finally {
        Close-Ws $a
        Close-Ws $b
    }
}

function Test-Idle {
    $silentAfter = $IdleSeconds + 20
    # Heartbeat interval must be below the idle timeout: 15 s on Builder (100 s), smaller for short local runs.
    $heartbeat = [Math]::Max(1, [Math]::Min(15, [int][Math]::Floor($IdleSeconds / 2)))
    Write-Host "Idle test: idle timeout $IdleSeconds s, silent gap $silentAfter s, heartbeat every $heartbeat s (data events disabled). Takes ~$($silentAfter + 5) s."

    $pollTask = $client.GetAsync("$base/api/long-poll?wait=$silentAfter")
    $pollWatch = [System.Diagnostics.Stopwatch]::StartNew()
    $silent = Open-Stream -Path "/sse/silent?after=$silentAfter"
    $beat = Open-Stream -Path "/sse/heartbeat?interval=$heartbeat&dataInterval=0"

    try {
        $outcome = Read-SseUntil -Sse $silent -TimeoutSeconds ($silentAfter + 15) -Done { param($lines) [bool]($lines | Where-Object Text -eq "event: second") }
        $sawFirst = [bool]($silent.Lines | Where-Object Text -eq "event: first")
        if (-not $sawFirst) { throw "/sse/silent never delivered its first event." }
        if ($outcome -eq "done") {
            throw "/sse/silent?after=$silentAfter delivered its second event: the stream was NOT cut by a $IdleSeconds s idle timeout."
        }
        if ($outcome -ne "ended") { throw "/sse/silent?after=$silentAfter neither ended nor delivered the second event ($outcome)." }
        $cutSeconds = [Math]::Round($silent.EndedAtMs / 1000, 1)
        Write-Host "PASS /sse/silent?after=$silentAfter was cut after $cutSeconds s of silence, before the second event$(if ($silent.EndError) { " ($($silent.EndError))" })"

        $outcome = Read-SseUntil -Sse $beat -TimeoutSeconds $silentAfter -Done { param($lines) $false }
        $beats = Count-Heartbeats $beat.Lines
        if ($outcome -ne "timeout") {
            throw "/sse/heartbeat?interval=$heartbeat dropped after $([Math]::Round($beat.EndedAtMs / 1000, 1)) s ($($beat.EndError)); expected it to survive $silentAfter s."
        }
        Write-Host "PASS /sse/heartbeat?interval=$heartbeat survived $silentAfter s ($beats heartbeats)"
    }
    finally {
        Close-Stream $silent
        Close-Stream $beat
    }

    # Informational only: the local simulator starts its idle timer after response headers, so it cannot model this.
    if ($pollTask.Wait([TimeSpan]::FromSeconds(30))) {
        $poll = $pollTask.Result
        Write-Host "INFO /api/long-poll?wait=$silentAfter returned $([int]$poll.StatusCode) after $([Math]::Round($pollWatch.Elapsed.TotalSeconds, 1)) s"
        $poll.Dispose()
    }
    elseif ($pollTask.IsFaulted) {
        Write-Host "INFO /api/long-poll?wait=$silentAfter failed after $([Math]::Round($pollWatch.Elapsed.TotalSeconds, 1)) s: $($pollTask.Exception.GetBaseException().Message)"
    }
    else {
        Write-Host "INFO /api/long-poll?wait=$silentAfter still pending after $([Math]::Round($pollWatch.Elapsed.TotalSeconds, 1)) s"
    }
}

function Test-Soak {
    Write-Host "Soak: holding a WebSocket (server pings only) and /sse/heartbeat?interval=15 for $SoakMinutes min. No other requests are sent."
    $ws = Connect-Ws
    $sse = Open-Stream -Path "/sse/heartbeat?interval=15"
    $watch = [System.Diagnostics.Stopwatch]::StartNew()
    $limit = [TimeSpan]::FromMinutes($SoakMinutes)
    $buffer = [byte[]]::new(65536)
    $wsTask = $ws.ReceiveAsync([ArraySegment[byte]]::new($buffer), [System.Threading.CancellationToken]::None)
    $sseTask = $sse.Reader.ReadLineAsync()
    $wsFrames = 0; $sseBeats = 0; $sseEvents = 0
    $wsDrop = $null; $sseDrop = $null
    $nextReport = [TimeSpan]::FromMinutes(1)

    try {
        while ($watch.Elapsed -lt $limit -and ($null -eq $wsDrop -or $null -eq $sseDrop)) {
            $pending = @(@($wsTask, $sseTask) | Where-Object { $null -ne $_ })
            [System.Threading.Tasks.Task]::WaitAny([System.Threading.Tasks.Task[]]$pending, 1000) | Out-Null
            $at = $watch.Elapsed.ToString("hh\:mm\:ss")

            if ($wsTask -and $wsTask.IsCompleted) {
                if ($wsTask.IsFaulted) {
                    $wsDrop = "$at (error: $($wsTask.Exception.GetBaseException().Message))"; $wsTask = $null
                }
                elseif ($wsTask.Result.MessageType -eq [System.Net.WebSockets.WebSocketMessageType]::Close) {
                    $wsDrop = "$at (close $([int]$wsTask.Result.CloseStatus) '$($wsTask.Result.CloseStatusDescription)')"; $wsTask = $null
                }
                else {
                    $wsFrames++
                    $wsTask = $ws.ReceiveAsync([ArraySegment[byte]]::new($buffer), [System.Threading.CancellationToken]::None)
                }
                if ($wsDrop) { Write-Host "SOAK WebSocket dropped at $wsDrop" }
            }

            if ($sseTask -and $sseTask.IsCompleted) {
                if ($sseTask.IsFaulted -or $null -eq $sseTask.Result) {
                    $reason = if ($sseTask.IsFaulted) { "error: $($sseTask.Exception.GetBaseException().Message)" } else { "end of stream" }
                    $sseDrop = "$at ($reason)"; $sseTask = $null
                    Write-Host "SOAK SSE heartbeat dropped at $sseDrop"
                }
                else {
                    if ($sseTask.Result -like ": heartbeat*") { $sseBeats++ }
                    if ($sseTask.Result -like "event:*") { $sseEvents++ }
                    $sseTask = $sse.Reader.ReadLineAsync()
                }
            }

            if ($watch.Elapsed -ge $nextReport) {
                Write-Host ("SOAK {0} ws={1} (frames {2}) sse={3} (heartbeats {4}, events {5})" -f $at,
                    $(if ($wsDrop) { "dropped" } else { "open" }), $wsFrames,
                    $(if ($sseDrop) { "dropped" } else { "open" }), $sseBeats, $sseEvents)
                $nextReport += [TimeSpan]::FromMinutes(1)
            }
        }
    }
    finally {
        Close-Ws $ws
        Close-Stream $sse
    }

    Write-Host "SOAK result after $($watch.Elapsed.ToString("hh\:mm\:ss")): WebSocket $(if ($wsDrop) { "dropped at $wsDrop" } else { "stayed open" }); SSE $(if ($sseDrop) { "dropped at $sseDrop" } else { "stayed open" })."
}

try {
    Test-FastSuite
    if ($IdleTest) { Test-Idle }
    if ($SoakMinutes -gt 0) { Test-Soak }
}
finally {
    $client.Dispose()
}

Write-Host "All websocket-sse realtime checks passed."
