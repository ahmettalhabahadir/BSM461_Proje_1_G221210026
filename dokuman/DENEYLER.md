# Şablon 2 deney kılavuzu (grup G221210026)

Komutlar proje kökünde çalıştırılır. `.sh` betikleri Git Bash, Linux ya da macOS ister; `.ps1` betiği PowerShell ister. Her akış deneyi yeni bir kimlikle yürür: aynı kimlik Kafka konusunu, Delta yollarını, MongoDB belgelerini ve checkpoint'leri yeniden kullanır. Raporun bütün sayıları aşağıdaki koşulardan gelir; ölçümler `kanit/` altında, ham koşu günlükleri `kanit/ciktilar/` altındadır.

## Ortam ve ön ölçüm

```bash
docker compose --profile servis up -d --build --wait
docker compose exec -T araclar python araclar/dogrula.py
docker compose exec -T spark spark-submit is/dogrula_spark.py
docker compose exec -T spark spark-submit is/dogrula_satis.py
docker compose exec -T araclar python araclar/senaryo.py --grup G221210026 --sablon satis > kanit/senaryo.txt
docker compose exec -T araclar python araclar/on_olcum.py > kanit/on-olcum.json
```

Kafka'nın tek bölüm kapasitesi `kafka-producer-perf-test.sh` (`acks=all` + idempotent ve `acks=1`, 1 milyon kayıt, 154 baytlık kayıt, 3 tekrar) ve `kafka-consumer-perf-test.sh` ile ölçülür; sonuçlar `kanit/olcumler.csv` içindedir.

## Toplu hat, dosya düzeni ve Delta (Z2, Z4, Z5, Z7, Z10)

```bash
docker compose exec -T araclar python araclar/uretici.py --grup G221210026 --sablon satis --toplu 3000000 --gun 14
docker compose exec -T spark spark-submit --driver-memory 2g is/toplu_satis.py --deney rapor --kanit kanit/toplu --kiyasla --ui-bekle 240
docker compose exec -T araclar python analiz/grafikler.py --kanit kanit/toplu
```

- 3 milyon olayda Spark sürücüsü varsayılan 1 GB bellekle `OutOfMemoryError` verir; toplu komutlarda `--driver-memory 2g` kullanılır.
- `--kiyasla` aynı temiz olayları aynı tarih düzeniyle JSON ve üç Parquet kodekinde yazar, aynı sorguyu üçer kez çalıştırır, sonuçların eşitliğini denetler. İki toplu sorunun broadcast ve sort-merge planları `explain-z5-*.txt` olarak kaydedilir; ölçüm sırasında AQE ve otomatik broadcast kapalıdır.
- `--ui-bekle` süresince [localhost:4040](http://localhost:4040) açık kalır. Stages sayfası ve temizleme shuffle'ının görev özeti `kanit/toplu/spark-ui-*.png` ve `spark-ui-asama5-gorev-ozeti.json` olarak kaydedildi.
- Delta geçmişi ve zaman yolculuğu `kanit/toplu/delta-gecmis.txt` içindedir.

### Yazmanın yarıda kesilmesi (Z4, Z7)

Kontrollü görev arızası:

```bash
docker compose exec -T spark spark-submit --driver-memory 2g is/delta_kesinti.py --deney kesinti-g --kanit kanit/atomik
```

Sürücüyü yazmanın ortasında öldürme. Kesme anı sabit bir beklemeye değil, S3'te ilk yeni veri dosyasının görünmesine bağlıdır:

```bash
docker compose exec -T spark spark-submit --driver-memory 2g is/kesme_deneyi.py hazirla --deney kesme-g
# her biçim için: yazmayı arka planda başlat, ilk veri dosyası görününce sürücüyü öldür
docker compose exec -T spark spark-submit --driver-memory 2g is/kesme_deneyi.py yaz --deney kesme-g --bicim delta &
docker compose exec -T araclar python araclar/kesme_bekle.py --onek satis-kesme/kesme-g/delta/
docker compose exec -T spark sh -c 'pkill -9 -f "[k]esme_deneyi.py yaz"'
# aynısını --bicim parquet ve --onek satis-kesme/kesme-g/parquet/ ile tekrarlayın, sonra:
docker compose exec -T spark spark-submit --driver-memory 2g is/kesme_deneyi.py oku --deney kesme-g
```

Sonuçlar `kanit/atomik/` altındadır.

## Kafka bölüm anahtarı (Z3)

Aynı 10.000 olay 8 bölümlü üç konuya `urun`, `magaza` ve `magaza-urun` anahtarlarıyla yazılır; bölüm numaraları Kafka'nın teslim onaylarından alınır:

```bash
docker compose exec -T araclar python araclar/bolum_olc.py --kimlik z3-g
```

Çıktı: `kanit/kafka-bolum-olcumu.json`.

## Akış hattı (Z6, Z8, Z9)

Akış işi üç sorgu çalıştırır:

| Sorgu | Tetik | Checkpoint | Ne yapar |
| --- | --- | --- | --- |
| `satis-stok` | 1 s | `file:///durum/satis-checkpoint/<deney>/stok` (`spark-durum` volume'u) | watermark + tekilleştirme → ürün başına net stok farkı → MongoDB `stok` |
| `satis-ciro` | 1 s | `file:///durum/satis-checkpoint/<deney>/ciro` | watermark + tekilleştirme → 1 sa pencere, mağaza başına net ciro → `saatlik_ciro` |
| `satis-ham` | 10 s | `s3a://islenmis/satis-checkpoint/<deney>/ham` | ham Delta (idempotent) + `siparis_id` MERGE ile olay günlüğü |

Varsayılanlar: `--watermark-dakika 32`, `--tetik-s 1`, `--denetim-tetik-s 10`, `--durum-deposu hdfs` (Spark varsayılanı; `rocksdb` denendi, tepe yükte fark yaratmadı). Durumlu sorguların checkpoint'i S3'te olursa yığınlar 6–10 s sürer (`kanit/akis/s3-checkpoint-denemesi.txt`); bu yüzden yerel volume kullanılır.

Bir akış deneyi tek betikle yürür: konu kurulur, Spark başlar, üretici `<hız>` olay/s ile `<süre>` saniye yazar, üç sorgunun onaylanan bütün kayıtları okuması beklenir, Spark durdurulur ve `is/olcum_akis.py` özet çıkarır. `DOGRULA=1` verilirse MongoDB'deki bütün ciro pencereleri ve stoklar Delta'daki tekil olaylardan sıfırdan hesaplanıp karşılaştırılır.

```bash
DOGRULA=1 ./araclar/akis_kosusu.sh wm32 200 180                            # kart koşulu
./araclar/akis_kosusu.sh wm12g 200 180 --spark "--watermark-dakika 12"     # kısa watermark
DOGRULA=1 ./araclar/akis_kosusu.sh tepe-g 1800 60                          # kartın tepesi
DOGRULA=1 ./araclar/akis_kosusu.sh stres-g 7200 30                         # tepenin 4 katı
DOGRULA=1 ./araclar/akis_kosusu.sh gec30-g 200 180 --uretici "--gec-orani 0.3"                              # %30 geç veri
./araclar/akis_kosusu.sh gec30w12-g 200 180 --spark "--watermark-dakika 12" --uretici "--gec-orani 0.3"
```

Uçtan uca gecikme (Kafka → panonun API'si): tepe yük koşusu sürerken ayrı terminalde, Spark "Akış hazır" yazdıktan sonra `uctan_uca.py` 15 stok ve 15 ciro denemesi gönderir. Stok denemesi 100.000 adetlik satıştır, ürünü kritik listeye sokar; ciro denemesi 1 milyar TL'lik satıştır. Araç her denemenin Kafka LogAppendTime'ını ve `GET /api/pano` yanıtında göründüğü anı kaydeder. Tepe yük tekrarları: `uctan-g` (ciro düzeltmesi), `uctan2-g` (FAIR zamanlayıcıyla, sonra geri alındı), `uctan3-g` (`--durum-deposu rocksdb`, uçtan uca ölçüm). `kanit/ciktilar/uctan-uca-uctan-g.txt` ve `uctan-uca-uctan2-g.txt` geçersiz denemelerdir: ilkinde denemeler yük ve Spark bittikten sonra gönderildi; ikincisinde deneme kimlikleri (`Q…`) kusur kuralına takılıp ayıklandı ve 10^6 TL'lik ciro denemesi tepe yükteki normal ciro artışından ayırt edilemedi. Raporda yalnız `uctan3-g` ölçümü kullanıldı.

```bash
DOGRULA=1 ./araclar/akis_kosusu.sh uctan3-g 1800 90 --spark "--durum-deposu rocksdb" &
docker compose exec -T araclar python araclar/uctan_uca.py --deney uctan3-g --bekle 5 --adet 15 --aralik 0.5 \
    --cikti kanit/akis/uctan-uca-uctan3-g.json
```

Özetler `kanit/akis/ozet-<deney>.json`, ölçüm satırları `kanit/akis/olcumler.csv` içindedir. Uyarı gecikmesi (üst sınır) her veri yığını için `yazıldı(yığın k) − başladı(yığın k−1)` olarak ilerleme günlüğünden hesaplanır. Watermark kaybı, ciro sorgusunun kabul ettiği tekil olay ile MongoDB'de sayılan olayın farkıdır; Spark'ın `numRowsDroppedByWatermark` sayacı da operatör başına kaydedilir.

Geç olayların gecikme dağılımı:

```bash
docker compose exec -T spark spark-submit analiz/gecikme_dagilimi.py --deney wm12g
docker compose exec -T spark spark-submit analiz/gecikme_dagilimi.py --deney gec30-g
```

Pano [localhost:8050](http://localhost:8050/?deney=tepe-g) adresindedir; `kanit/pano/pano-tepe.png` tepe koşusundan sonra alındı.

## Kırılma deneyleri (Z11)

**Çökme ve yeniden başlatma.** Üretici 150 s boyunca 50 olay/s yazar; veri içeren 3 ham yığından sonra Spark sürücüsü `kill -9` ile öldürülür ve 20 s sonra aynı checkpoint'lerle yeniden başlatılır. Üretici bitip birikim tükenince Spark durdurulur ve denetimli ölçüm alınır.

```bash
./araclar/cokme_deneyi.sh cokme-g
docker compose exec -T spark spark-submit is/olcum_akis.py --deney cokme-g --uretim kanit/ciktilar/uretici-cokme-g.txt \
    --kanit kanit/akis --ilerleme kanit/ciktilar/akis-cokme-g.jsonl --dogrula
```

Günlük: `kanit/kirilma-deneyi-cokme.txt`.

**Kafka kesintisi.** Spark ve 50 olay/s'lik üretici çalışırken broker 20 s durdurulur, yeniden başlatılır; iki taraftaki ofsetler kaydedilir (PowerShell):

```powershell
./araclar/kirilma_kafka.ps1 -Deney kesinti-g -KesintiSaniye 20
```

Günlük: `kanit/kirilma-deneyi-kesinti-g.txt`; sayım `kanit/akis/ozet-kesinti-g.json`.

**Canlı demo (tekrar eden olay).** Aynı satış iki kez, sonra bir iade ve bir stok girişi gönderilir; her adımda MongoDB okunur:

```bash
docker compose exec -T araclar python araclar/kafka_deney.py konu --deney demo-g
docker compose exec -T spark spark-submit is/akis_satis.py --deney demo-g        # ayrı terminal, "Akış hazır" beklenir
docker compose exec -T araclar python araclar/kafka_deney.py dogrula --deney demo-g
```

Çıktı: `kanit/demo-kafka-dogrulama.txt`.

## Rapor grafikleri ve PDF

```bash
docker compose exec -T araclar python analiz/rapor_grafikleri.py
python dokuman/pdf_olustur.py
```

Grafikler `kanit/grafikler/` altına, PDF'ler `dokuman/teslim/` altına yazılır.
