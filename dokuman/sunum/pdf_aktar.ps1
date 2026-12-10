# Sunum PPTX'ini PowerPoint ile PDF'e aktarır (SABIS'e PDF yüklenir).
# Kullanım: powershell -NoProfile -ExecutionPolicy Bypass -File dokuman/sunum/pdf_aktar.ps1 <girdi.pptx> <cikti.pdf>
param([Parameter(Mandatory = $true)][string]$Girdi, [Parameter(Mandatory = $true)][string]$Cikti)
$ErrorActionPreference = "Stop"
$girdi = (Resolve-Path $Girdi).Path
$cikti = [System.IO.Path]::GetFullPath($Cikti)
$ppt = New-Object -ComObject PowerPoint.Application
try {
    # Open(dosya, salt okunur, başlıksız, pencere yok)
    $sunum = $ppt.Presentations.Open($girdi, $true, $false, $false)
    try { $sunum.SaveAs($cikti, 32) }   # 32 = ppSaveAsPDF
    finally { $sunum.Close() }
}
finally {
    $ppt.Quit()
    [System.Runtime.InteropServices.Marshal]::ReleaseComObject($ppt) | Out-Null
}
Write-Output "Yazildi: $cikti"
