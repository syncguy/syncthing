param([Parameter(Mandatory=$true)][string]$Candidate,[Parameter(Mandatory=$true)][string]$Receiver)
$ErrorActionPreference = 'Stop'
function Assert($condition, $message) { if (-not $condition) { throw $message } }
$base = Join-Path $env:RUNNER_TEMP ('nfc-e2e-' + [guid]::NewGuid())
New-Item -ItemType Directory -Path $base -Force | Out-Null
Assert ((Get-Volume -DriveLetter ([IO.Path]::GetPathRoot($base).Substring(0,1))).FileSystem -eq 'NTFS') 'NTFS required'
$rawName = 'Онла' + [char]0x0438 + [char]0x0306 + 'н-выписка здание.pdf'
$key = $rawName.Normalize([Text.NormalizationForm]::FormC)
$srcDir = Join-Path $base 'source'
$dstDir = Join-Path $base 'receiver'
$offDir = Join-Path $base 'off'
foreach ($dir in @($srcDir,$dstDir,$offDir)) {
    New-Item -ItemType Directory -Path (Join-Path $dir '.stfolder') -Force | Out-Null
}
$raw = Join-Path $srcDir $rawName
$canonicalSrc = Join-Path $srcDir $key
$canonicalDst = Join-Path $dstDir $key
$rawDst = Join-Path $dstDir $rawName
$bytes = [byte[]]::new(1048576)
[Random]::new(42).NextBytes($bytes)
[IO.File]::WriteAllBytes($raw,$bytes)
[IO.File]::WriteAllBytes((Join-Path $srcDir 'control.pdf'),[byte[]](0..255))
[IO.File]::WriteAllBytes((Join-Path $offDir $rawName),[byte[]](0..255))
$sid = [Security.Principal.WindowsIdentity]::GetCurrent().User.Value
function Protect([string]$path,[string]$dir) {
    & icacls.exe $path /deny ("*{0}:(DE,WD,AD,WEA,WA)" -f $sid)
    Assert ($LASTEXITCODE -eq 0) 'file ACL setup failed'
    & icacls.exe $dir /deny ("*{0}:(DC)" -f $sid)
    Assert ($LASTEXITCODE -eq 0) 'directory ACL setup failed'
}
function Unprotect([string]$path,[string]$dir) {
    & icacls.exe $path /remove:d ("*{0}" -f $sid)
    Assert ($LASTEXITCODE -eq 0) 'file ACL restoration failed'
    & icacls.exe $dir /remove:d ("*{0}" -f $sid)
    Assert ($LASTEXITCODE -eq 0) 'directory ACL restoration failed'
}
Protect $raw $srcDir
$denied=$false
try { Rename-Item -LiteralPath $raw -NewName $key -ErrorAction Stop } catch { $denied=$true }
Assert ($denied -and [IO.File]::Exists($raw) -and -not [IO.File]::Exists($canonicalSrc)) 'Real ACL negative control failed'
Protect (Join-Path $offDir $rawName) $offDir
function Hash($path) { (Get-FileHash -LiteralPath $path -Algorithm SHA256).Hash }
function Evidence {
    @{ hash=(Hash $raw); time=[IO.File]::GetLastWriteTimeUtc($raw); acl=(Get-Acl -LiteralPath $raw).Sddl; fileid=((& fsutil.exe file queryfileid $raw) -join ' ') }
}
function Unchanged($old) {
    $now = Evidence
    Assert ([IO.File]::Exists($raw) -and -not [IO.File]::Exists($canonicalSrc)) 'Source name modified'
    foreach ($k in @('hash','time','acl','fileid')) { Assert ($old[$k] -ceq $now[$k]) "Source $k changed" }
}
$evidence = Evidence
$nodes = @(
    @{ name='candidate'; exe=$Candidate; home=(Join-Path $base 'a'); gui=18384; tcp=18385; dir=$srcDir; type='sendonly'; project='true' },
    @{ name='receiver-rc7'; exe=$Receiver; home=(Join-Path $base 'b'); gui=18387; tcp=18386; dir=$dstDir; type='receiveonly'; project='false' }
)
foreach ($n in $nodes) {
    New-Item -ItemType Directory -Path $n.home -Force | Out-Null
    & $n.exe --home $n.home generate --no-port-probing
    Assert ($LASTEXITCODE -eq 0) "Generate failed: $($n.name)"
    [xml]$x = Get-Content -LiteralPath (Join-Path $n.home 'config.xml') -Raw
    $n.xml=$x; $n.cfg=$x.configuration; $n.self=$n.cfg.SelectSingleNode('device').GetAttribute('id')
    $n.api=[guid]::NewGuid().ToString('N')
    $n.headers=@{'X-API-Key'=$n.api}
    $n.url="http://127.0.0.1:$($n.gui)/rest"
}
function Set-XmlValue($xml,$parent,[string]$name,[string]$value) {
    $node=$parent.SelectSingleNode($name)
    if ($null -eq $node) { $node=$xml.CreateElement($name); [void]$parent.AppendChild($node) }
    $node.InnerText=$value
}
function Add-Folder($n,$peer,[string]$id,[string]$dir,[string]$type,[string]$enabled,[string]$auto,[bool]$share) {
    $x=$n.xml; $cfg=$n.cfg
    $folder=$cfg.SelectSingleNode('defaults/folder')
    if ($null -eq $folder) { $folder=$x.CreateElement('folder') }
    $folder=$folder.CloneNode($true)
    foreach ($d in @($folder.SelectNodes('device'))) { [void]$folder.RemoveChild($d) }
    $member=$x.CreateElement('device'); $member.SetAttribute('id',$n.self); [void]$folder.AppendChild($member)
    if ($share) {
        $member=$x.CreateElement('device'); $member.SetAttribute('id',$peer.self); [void]$folder.AppendChild($member)
    }
    $folder.SetAttribute('id',$id)
    $folder.SetAttribute('label',$id)
    $folder.SetAttribute('path',$dir)
    $folder.SetAttribute('type',$type)
    $folder.SetAttribute('autoNormalize',$auto)
    $folder.SetAttribute('fsWatcherEnabled','false')
    $folder.SetAttribute('rescanIntervalS','0')
    $folder.SetAttribute('normalizeNamesOnSend',$enabled)
    [void]$cfg.AppendChild($folder)
}
foreach ($n in $nodes) {
    $peer=@($nodes | Where-Object {$_.name -ne $n.name})[0]
    $x=$n.xml; $cfg=$n.cfg
    foreach ($folder in @($cfg.SelectNodes('folder'))) { [void]$cfg.RemoveChild($folder) }
    $dev=$x.CreateElement('device')
    $dev.SetAttribute('id',$peer.self)
    $dev.SetAttribute('name',$peer.name)
    Set-XmlValue $x $dev 'address' "tcp://127.0.0.1:$($peer.tcp)"
    [void]$cfg.AppendChild($dev)
    Add-Folder $n $peer 'nfc-lab' $n.dir $n.type $n.project 'true' $true
    if ($n.name -eq 'candidate') { Add-Folder $n $peer 'default-off' $offDir 'sendonly' 'false' 'false' $false }
    $gui=$cfg.SelectSingleNode('gui'); $gui.SetAttribute('tls','false')
    Set-XmlValue $x $gui 'address' "127.0.0.1:$($n.gui)"
    Set-XmlValue $x $gui 'apikey' $n.api
    $opts=$cfg.SelectSingleNode('options')
    foreach ($node in @($opts.SelectNodes('listenAddress'))) { [void]$opts.RemoveChild($node) }
    Set-XmlValue $x $opts 'listenAddress' "tcp://127.0.0.1:$($n.tcp)"
    foreach ($option in @('globalAnnounceEnabled','localAnnounceEnabled','relaysEnabled','natEnabled','startBrowser','crashReportingEnabled')) { Set-XmlValue $x $opts $option 'false' }
    Set-XmlValue $x $opts 'urAccepted' '-1'
    Set-XmlValue $x $opts 'autoUpgradeIntervalH' '0'
    $x.Save((Join-Path $n.home 'config.xml'))
}
function API($n,[string]$path,[string]$method='Get') {
    Invoke-RestMethod -Uri ($n.url + '/' + $path) -Headers $n.headers -Method $method -TimeoutSec 15
}
function Start-Node($n) {
    $n.proc=Start-Process -FilePath $n.exe -ArgumentList @('--home',('"' + $n.home + '"'),'serve','--no-browser','--no-restart','--no-upgrade','--no-port-probing') -PassThru -RedirectStandardOutput (Join-Path $base ($n.name+'.out.txt')) -RedirectStandardError (Join-Path $base ($n.name+'.err.txt'))
    for ($i=0;$i -lt 60;$i++) {
        try { if ((API $n 'system/ping').ping -eq 'pong') { return } } catch {}
        Start-Sleep -Milliseconds 500
    }
    throw "API unavailable: $($n.name)"
}
function Stop-Node($n) {
    if ($null -eq $n.proc -or $n.proc.HasExited) { return }
    try { API $n 'system/shutdown' 'Post' | Out-Null } catch {}
    if (-not $n.proc.WaitForExit(10000)) { Stop-Process -Id $n.proc.Id -Force -ErrorAction SilentlyContinue }
}
function Scan($n,[string]$id,[string]$sub='') {
    $suffix=''
    if ($sub) { $suffix='&sub='+[Uri]::EscapeDataString($sub) }
    API $n ('db/scan?folder='+$id+$suffix) 'Post' | Out-Null
}
function Index($n,[string]$id,[string]$name) {
    try { API $n ('db/file?folder='+$id+'&file='+[Uri]::EscapeDataString($name)) }
    catch { if ($_.Exception.Response.StatusCode.value__ -eq 404) { return $null }; throw }
}
function Wait-For([scriptblock]$condition,[string]$message) {
    for ($i=0;$i -lt 180;$i++) {
        if (& $condition) { return }
        Start-Sleep -Milliseconds 500
    }
    throw $message
}
$a=$nodes[0]; $b=$nodes[1]
try {
    Start-Node $a
    Start-Node $b
    Scan $a 'nfc-lab'
    Wait-For { [IO.File]::Exists($canonicalDst) -and (Hash $canonicalDst) -eq $evidence.hash } 'NFC PDF did not arrive'
    Assert (-not [IO.File]::Exists($rawDst)) 'Receiver got raw spelling'
    Assert ((Index $a 'nfc-lab' $key).local.name -ceq $key) 'Candidate did not index NFC'
    Unchanged $evidence
    Write-Host 'NFC LAB delivery PASS'
    Scan $a 'default-off'
    Assert ($null -eq (Index $a 'default-off' $key)) 'Default OFF behavior changed'
    Assert ((API $a 'folder/errors?folder=default-off').errors[0].error -match 'not in the correct UTF8 normalization form') 'Default OFF expected error missing'
    Write-Host 'NFC LAB default OFF PASS'

    Scan $a 'nfc-lab' $rawName
    Scan $a 'nfc-lab' $key
    Unchanged $evidence
    Assert (-not (Index $a 'nfc-lab' $key).local.deleted) 'False deletion at targeted scan'
    Stop-Node $a
    Start-Node $a
    Scan $a 'nfc-lab'
    Unchanged $evidence
    Assert (-not (Index $a 'nfc-lab' $key).local.deleted) 'False deletion after restart'
    Write-Host 'NFC LAB targeted scan and restart PASS'

    $old = (Index $a 'nfc-lab' $key).local
    [IO.File]::WriteAllBytes($canonicalSrc,[byte[]](9..100))
    Scan $a 'nfc-lab'
    $errText = ((API $a 'folder/errors?folder=nfc-lab').errors | ForEach-Object { $_.error }) -join '; '
    Assert ($errText -match 'multiple physical names match the normalized name') "Collision not detected: $errText"
    $now = (Index $a 'nfc-lab' $key).local
    Assert (-not $now.deleted -and $now.sequence -eq $old.sequence -and $now.size -eq $old.size) 'Collision modified existing index'
    Assert ((Hash $canonicalDst) -eq $evidence.hash) 'Collision replaced received file'
    Remove-Item -LiteralPath $canonicalSrc
    Scan $a 'nfc-lab'
    Wait-For { -not (API $a 'folder/errors?folder=nfc-lab').errors } 'Collision error did not clear'
    Unchanged $evidence
    Write-Host 'NFC LAB collision and recovery PASS'

    Unprotect $raw $srcDir
    [Random]::new(43).NextBytes($bytes)
    [IO.File]::WriteAllBytes($raw,$bytes)
    Protect $raw $srcDir
    $changed=Evidence
    Scan $a 'nfc-lab' $rawName
    Wait-For { [IO.File]::Exists($canonicalDst) -and (Hash $canonicalDst) -eq $changed.hash } 'Changed PDF did not arrive'
    Unchanged $changed
    Write-Host 'NFC LAB update PASS'

    Unprotect $raw $srcDir
    Remove-Item -LiteralPath $raw
    Scan $a 'nfc-lab'
    Wait-For { -not [IO.File]::Exists($canonicalDst) } 'Real deletion did not arrive'
    Assert ((Index $a 'nfc-lab' $key).local.deleted) 'Missing deletion index'
    Assert ([IO.File]::Exists((Join-Path $dstDir 'control.pdf'))) 'Unrelated file deleted'
    Write-Host 'NFC LAB actual deletion PASS'
    Write-Host 'NFC SENDONLY TCP LAB 6/6 PASS'
} finally {
    foreach ($n in $nodes) {
        Stop-Node $n
        foreach ($ext in @('.out.txt','.err.txt')) {
            $p=Join-Path $base ($n.name+$ext)
            if (Test-Path $p) { Get-Content -LiteralPath $p -Tail 100 }
        }
    }
}
