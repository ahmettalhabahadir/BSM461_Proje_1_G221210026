# BSM 461 — Gerçek zamanlı satış ve stok takibi

BSM 461 Büyük Veriye Giriş · 2026–2027 Güz · 1. öğretim, A grubu · `B231210038` · Şablon 2

Proje Kafka, Spark ve SeaweedFS ile satış olaylarını işler. Delta Lake geçmiş analizi ve doğrudan olay denetimini destekler. MongoDB üzerinde kritik stok ile mağaza cirosu sunulur. Grup kartı `kanit/senaryo.txt`, bellek içi ilk boyut ve bölümleme hesabı `kanit/on-olcum.json` dosyasındadır.

| Akış | Toplu |
| --- | --- |
| Zincir genelinde hangi ürünler kritik stok eşiğinin altında? | Seçilen dönemde en çok satan ilk 10 ürün hangileri? |
| Her mağazanın saatlik net cirosu ne kadar? | Mağazaların iade adedi / satış adedi oranı nedir? |

## Kurulum ve ilk gösterim

Komutları bu klasörde PowerShell ile çalıştırın. Docker Desktop ve Compose v2 gerekir. İlk kurulumda imajlar ve Spark bağlayıcıları indirilir. Çekirdek kit için Docker’a en az 5 GB ayırın. Kaynak kısıtlıysa toplu işi bitirip akışa öyle geçin.

```powershell
docker compose --profile servis up -d --build --wait
docker compose ps -a
docker compose exec -T araclar python araclar/dogrula.py
docker compose exec -T spark spark-submit is/dogrula_spark.py
docker compose exec -T spark spark-submit is/dogrula_satis.py
```

`s3-kur` servisinin `Exited (0)` görünmesi kovaları kurduğunu gösterir. Doğrulama çıktısının ekran görüntüsünü `kanit/ortam.png` olarak saklayın. İlk gösterimden önce toplu veriyi ve stok eşiği tablosunu üretin.

```powershell
docker compose exec -T araclar python araclar/uretici.py --grup B231210038 --sablon satis --toplu 30000 --gun 3
docker compose exec -T spark spark-submit is/toplu_satis.py --ui-bekle 60
docker compose exec -T araclar python analiz/grafikler.py
docker compose exec -T araclar python araclar/kafka_deney.py konu --deney demo
```

Bir terminalde akışı başlatın ve `Akış hazır` mesajını bekleyin. Aynı `demo` kimliğiyle Spark’ı tekrar başlatmak checkpoint’ten devam eder.

```powershell
docker compose exec spark spark-submit is/akis_satis.py --deney demo
```

İkinci terminalde üreticiyi çalıştırın. Pano [localhost:8050](http://localhost:8050/?deney=demo) adresinden açılır ve her 10 saniyede yeniden okur. Çalıştırma kimliği ile mağaza seçilebilir.

```powershell
docker compose exec -T araclar python araclar/uretici.py --grup B231210038 --sablon satis --konu satislar-demo --satis-anahtari magaza-urun --hiz 50 --sure 120
```

Her yeni üretici çalıştırmasına yeni bir deney kimliği ve yeni konu verin. Kitte `siparis_id` her üretici başlangıcında sıfırlanır. Aynı deneye yalnızca Spark’ı kaldığı yerden sürdürmek için dönün. Yeni toplu üretim aynı S3 ortamındaki önceki `ham/satis/` verisini yeniler. Akış deneyleri sırasında başlangıç stoku ve eşik tablosunu sabit tutun.

## Veri akışı

```mermaid
flowchart LR
    U[Kit Python üreticisi] --> K[Kafka 4.0.0]
    U --> H[SeaweedFS 4.48 ham JSON]
    H --> B[Spark 3.5.3 toplu iş]
    B --> P[Parquet]
    B --> D[Delta Lake 3.2.1]
    B --> E[Ürün stok eşikleri]
    K --> A[Spark Structured Streaming]
    H --> A
    E --> A
    A --> J[Delta olay günlüğü ve S3 checkpoint]
    A --> M[MongoDB 7.0]
    M --> W[Python satış ve stok panosu]
```

- **Stok:** Kitin `satis_baslangic_stok.csv` dosyası ürün başına tek satır içerir. Canlı stok bu değere satış, iade ve stok girişi hareketlerinin zincir geneli net farkını ekler. Eski toplu olaylar canlı açılış stoğuna tekrar uygulanmaz. Kritik eşik, ürünün geçmişte net satışın pozitif olduğu 10 dakikalık dilimlerdeki net satış adedinin 95. yüzdeliğidir. Örneği olmayan ürünlerin eşiği 1 adettir.
- **Ciro:** Spark her mağaza ve olay saati için satış tutarından iadeleri çıkarır. Stok girişi tutara sıfır ekler. Hesap tam sayı kuruşla tutulur. Spark zaman dilimi UTC, pano ve toplu analiz tarihleri Türkiye saatidir. 12 dakikalık watermark saatlik ciro pencerelerinde kullanılır. Kabul edilen geç olay stokta uygulanır. Kapanmış ciro penceresinden atılanlar denetimde ayrıca görünür.
- **Teslim davranışı:** Kafka ofseti ve Spark checkpoint yeniden işlemeyi yönetir. Ham Delta yazısı yığın kimliğiyle idempotenttir. Temiz Delta tablo her deneyde `siparis_id` üzerinden yalnızca yeni kimlikleri ekler. MongoDB aynı belgeye mutlak stok veya ciro yazar. Deneyde tekrar oynatma sonrası sonuç eşitliği kontrol edilir. Yerel broker ve nesne deposu tek düğümlüdür.
- **Servis:** `stok` koleksiyonu kritik eşik altındaki ürünleri, `saatlik_ciro` koleksiyonu mağaza ve saat aralıklarını indeksle sunar. Pano `GET /api/pano?deney=demo&magaza_id=7` arayüzünü kullanır. Yazmalar `mongo:27017` üzerinden Compose ağına gider. Dış portlar localhost ile sınırlandırılmıştır.

## Ölçüm ve teslim

Tam deney günlüğü [DENEYLER.md](dokuman/DENEYLER.md) dosyasındadır. Z0–Z12 eşleştirmesi, rapor ve sunum akışı [PLAN.md](dokuman/PLAN.md) dosyasındadır. Kitin özgün README’si [BASLANGIC_KITI.md](dokuman/BASLANGIC_KITI.md) olarak saklanır. Compose değişiklikleri Spark imajına PyMongo ekler, profil altında Python panosunu çalıştırır ve yayınlanan portları yerel makineyle sınırlar.

Docker üzerinde Kafka, SeaweedFS, Spark, Delta ve MongoDB doğrulandı. İlk 30.000 grup olayından 29.874 geçerli ve tekil kayıt toplu sorgulara girdi. Canlı demodaki dört Kafka kaydının üçü tekil olay olarak ciroya yansıdı. [Ortam doğrulaması](kanit/ortam.txt), [pano kanıtı](kanit/ilk-docker/pano-demo.png) ve [ölçüm özeti](kanit/ilk-docker/ozet-demo.json) depodadır.

19 Kasım–2 Aralık aralığındaki 3 milyon kayıtlık rapor koşusunda 2.988.087 temiz ve tekil olay kaldı. Aynı temiz verinin JSON boyutu 422,27 MB, Gzip Parquet boyutu 37,97 MB ölçüldü. Her iki toplu soruda broadcast join ortalaması sort-merge join ortalamasından daha kısaydı. Deney kapsamı, tekil tekrar ölçümleri ve ekran kanıtı [rapor koşusu klasöründedir](kanit/rapor-docker/).

Toplu hat, Kafka bölümleme, geç veri ve kesinti sonuçları [birleşik ölçüm tablosunda](kanit/olcumler.csv) toplanmıştır. Raporun ana bulguları:

- **Watermark:** Senaryo kartı koşullarında (%5 ve %30 geç veri, en fazla 10 dk) 12 dakikalık watermark hiçbir olayı kaçırmadı. Geç olaylar 120 dakikaya uzayınca kayıp %14,04 oldu (841 / 5.992 olay); 130 dakikalık watermark kaybı sıfırladı. Spark'ın `numRowsDroppedByWatermark` sayacı aynı koşuda yalnız 175 gösterdi, çünkü kısmi toplamadan sonraki satırları sayıyor. [Özetler](kanit/akis-docker/)
- **Çökme:** Akış işi veri gelirken `kill -9` ile öldürülüp 20 s sonra aynı checkpoint'ten başlatıldı. 7.512 Kafka onayı = 7.512 ham Delta kaydı; 7.490 tekil olayın hepsi ciroda; 469 ürün stoku Delta'dan bağımsız hesapla eşleşti. [Kayıt](kanit/kirilma-deneyi-cokme.txt)
- **Tepe yük:** Üretici 30 s boyunca 7.198,8 olay/s yazdı. Spark bu makinede yığın başına en çok 9.712 olay/s işledi; 215.591 tekil olayın hepsi sayıldı. [Özet](kanit/akis-docker/ozet-tepe.json)
- **Atomik yazma:** 2.988.087 satırlık tabloya yazarken sürücü öldürüldüğünde Delta sürüm 0'da kaldı; çıplak Parquet klasörü okunamaz oldu. [Kayıt](kanit/kirilma-deneyi-yazma-kesme.txt)

| Çıktı | Konum |
| --- | --- |
| Toplu sorgu sonuçları ve grafikler | `kanit/ilk10-urun.csv`, `kanit/magaza-iade.csv`, `kanit/grafik-*.png` |
| Sorgu planları ve Spark UI | `kanit/explain-*.txt`, `kanit/spark-ui-*.png` |
| Deneyler ve ölçümler | `kanit/olcumler.csv`, `kanit/ozet-*.json`, `kanit/kirilma-deneyi-*.txt` |
| Büyük geçici akış günlükleri | `kanit/ciktilar/` |
| Akış deneylerinin özetleri | `kanit/akis-docker/ozet-*.json` |
| 3 milyon satırlık atomik yazma deneyleri | `kanit/atomik-3m/`, `kanit/kirilma-deneyi-yazma-*.txt` |
| Rapor grafikleri ve pano görüntüsü | `kanit/grafikler/`, `kanit/pano/` |

## Kit üzerindeki değişiklikler

- `araclar/uretici.py`: satış şablonuna `--satis-anahtari {urun,magaza,magaza-urun}` seçeneği eklendi. Kitin varsayılanı `urun` olarak kalır; deneylerde `magaza-urun` (anahtar `magaza_id:urun_id`) kullanılır.
- `docker-compose.yml`: Spark imajına PyMongo eklendi, Python panosu `servis` profilinde çalışır, yayınlanan portlar `127.0.0.1` ile sınırlandı.
- 3 milyon olaylık toplu koşularda sürücü belleği 1 GB'ta `OutOfMemoryError` verir. Bu koşularda `spark-submit --driver-memory 2g` kullanın; genel `spark-defaults.conf` değiştirilmedi.

## Rapor ve sunum

Rapor ve sunumun kaynağı `dokuman/rapor/rapor.html` ve `dokuman/rapor/sunum.html` dosyalarıdır. Üye adları, numaraları, katkıları ve onayları `dokuman/uyeler.json` dosyasına yazılır. PDF'ler Edge ya da Chrome ile üretilir; kapaktaki commit kimliği `teslim` etiketinden okunur:

```powershell
python dokuman/pdf_olustur.py
```

Çıktılar `dokuman/teslim/BSM461_Proje_1_B231210038.pdf` ve `dokuman/teslim/BSM461_Proje_1_B231210038_sunum.pdf` olarak yazılır. `pdftotext` (Poppler) kuruluysa betik raporun Eklerden önce en fazla 25 sayfa olduğunu da denetler.

Son teslim **11 Aralık 2026, 23.59**. Rapor ve sunum SABIS’e, kod ve kanıtlar açık GitHub deposuna teslim edilir. Rapor kapağına üç üyenin bilgileri, senaryo kartı, depo bağlantısı ve son `teslim` commit kimliği eklenir. `teslim` etiketini temiz kurulum ve gerçek deney kanıtları doğrulandıktan sonra oluşturun.
