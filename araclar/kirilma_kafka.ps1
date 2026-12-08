param(
    [Parameter(Mandatory)] [ValidatePattern('^[a-z0-9][a-z0-9-]{0,39}$')] [string] $Deney,
    [ValidateRange(5, 120)] [int] $KesintiSaniye = 20
)

$ErrorActionPreference = 'Stop'
$kanitYolu = Join-Path $PSScriptRoot "..\kanit\kirilma-deneyi-$Deney.txt"
$konu = "satislar-$Deney"
Push-Location (Join-Path $PSScriptRoot '..')
try {
    if ((docker compose ps --status running --services kafka) -notcontains 'kafka') {
        throw 'Kafka çalışırken ve deney üreticisi veri gönderirken deney başlatılmalı.'
    }
    function Kaydet([string] $Mesaj) {
        "$(Get-Date -Format o) $Mesaj" | Tee-Object -FilePath $kanitYolu -Append
    }
    function OfsetleriKaydet {
        docker compose exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:29092 --topic $konu |
            Tee-Object -FilePath $kanitYolu -Append
        if ($LASTEXITCODE -ne 0) { throw "Kafka ofsetleri alınamadı: $konu" }
    }
    Kaydet 'Kesinti öncesi bölüm ofsetleri'
    OfsetleriKaydet
    $sure = [Diagnostics.Stopwatch]::StartNew()
    try {
        Kaydet 'Kafka durduruluyor'
        docker compose stop kafka
        if ($LASTEXITCODE -ne 0) { throw 'Kafka durdurulamadı.' }
        Start-Sleep -Seconds $KesintiSaniye
    } finally {
        Kaydet 'Kafka başlatılıyor'
        docker compose start --wait --wait-timeout 120 kafka
        if ($LASTEXITCODE -ne 0) { throw 'Kafka yeniden başlatılamadı.' }
        $sure.Stop()
        Kaydet "Kafka durdurma ve servisin hazır oluşu toplamı $($sure.Elapsed.TotalSeconds.ToString('F2')) saniye"
    }
    Kaydet 'Servis hazır olduktan sonraki bölüm ofsetleri'
    OfsetleriKaydet
    Kaydet 'Üretici teslim özeti ve Spark ilerlemesiyle birlikte değerlendirilecek.'
} finally {
    Pop-Location
}
