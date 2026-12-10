# BSM 461 — Gerçek zamanlı satış ve stok takibi

BSM 461 Büyük Veriye Giriş · 2026–2027 Güz · 1. öğretim, A grubu · `G221210026` · Şablon 2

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
docker compose exec -T araclar python araclar/uretici.py --grup G221210026 --sablon satis --toplu 30000 --gun 3
docker compose exec -T spark spark-submit is/toplu_satis.py --ui-bekle 60
docker compose exec -T araclar python analiz/grafikler.py
docker compose exec -T araclar python araclar/kafka_deney.py konu --deney demo
```

Bir terminalde akışı başlatın ve `Akış hazır` mesajını bekleyin. Aynı `demo` kimliğiyle Spark’ı tekrar başlatmak checkpoint’ten devam eder.

```powershell
docker compose exec spark spark-submit is/akis_satis.py --deney demo
```

İkinci terminalde üreticiyi çalıştırın. Pano [localhost:8050](http://localhost:8050/?deney=demo) adresinden açılır ve her saniye yeniden okur. Özet kutuları, kritik stok ve son saatin mağaza cirosu grafikleri ile katlanır tablolar gösterir. Açılışta en son yazılan çalıştırmayı seçer; çalıştırma ve mağaza açılır listeden seçilir. Sağ üstteki şerit son yazma 15 s'den yeniyse "Canlı", değilse "Akış durmuş" der: değerler yalnız üretici ve Spark işi çalışırken değişir.

```powershell
docker compose exec -T araclar python araclar/uretici.py --grup G221210026 --sablon satis --konu satislar-demo --satis-anahtari magaza-urun --hiz 50 --sure 120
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
    A --> J[Ham Delta ve olay günlüğü, 10 s]
    A --> L[Durum checkpoint'i, spark-durum volume'u]
    A --> M[MongoDB 7.0]
    M --> W[Python satış ve stok panosu]
```

- **Stok:** Kitin `satis_baslangic_stok.csv` dosyası ürün başına tek satır içerir. Canlı stok bu değere satış, iade ve stok girişi hareketlerinin zincir geneli net farkını ekler. Eski toplu olaylar canlı açılış stoğuna tekrar uygulanmaz. Kritik eşik, ürünün geçmişte net satışın pozitif olduğu 10 dakikalık dilimlerdeki net satış adedinin 95. yüzdeliğidir. Örneği olmayan ürünlerin eşiği 1 adettir.
- **Ciro:** Spark her mağaza ve olay saati için satış tutarından iadeleri çıkarır. Stok girişi tutara sıfır ekler. Hesap tam sayı kuruşla tutulur. Spark zaman dilimi UTC, pano ve toplu analiz tarihleri Türkiye saatidir.
- **Akış sorguları:** Stok ve ciro 1 saniyelik tetikle çalışan durumlu sorgulardır: Kafka → kusur ayıklama → `withWatermark(olay_zamani, 32 dk)` + `dropDuplicates(siparis_id, olay_zamani)` → ürün başına net stok farkı ya da 1 saatlik mağaza cirosu → MongoDB'ye mutlak değer. Durum checkpoint'leri `spark-durum` Docker volume'undadır (`/durum`); S3'te her yığın 6–10 s sürdüğü için 5 s'lik uyarı sınırı tutmuyordu. Üçüncü sorgu 10 s'de bir ham olayları ve tekil olay günlüğünü Delta'ya yazar; checkpoint'i S3'tedir. 32 dakikadan geç olaylar stoktan ve cirodan düşer, ham Delta'da kalır.
- **Teslim davranışı:** Kafka ofseti ve Spark checkpoint yeniden işlemeyi yönetir. Ham Delta yazısı yığın kimliğiyle idempotenttir. Olay günlüğü her deneyde `siparis_id` üzerinden MERGE ile yalnızca yeni kimlikleri ekler. Durumlu sorgularda ofset ve durum aynı checkpoint'te sürümlenir. MongoDB aynı belgeye mutlak stok veya ciro yazar. Deneyde tekrar oynatma sonrası sonuç eşitliği kontrol edilir. Yerel broker ve nesne deposu tek düğümlüdür.
- **Servis:** `stok` koleksiyonu kritik eşik altındaki ürünleri, `saatlik_ciro` koleksiyonu mağaza ve saat aralıklarını indeksle sunar. Pano `GET /api/pano?deney=demo&magaza_id=7` arayüzünü kullanır. Yazmalar `mongo:27017` üzerinden Compose ağına gider. Dış portlar localhost ile sınırlandırılmıştır.

## Ölçüm ve teslim

Tam deney günlüğü [DENEYLER.md](dokuman/DENEYLER.md) dosyasındadır. Z0–Z12 eşleştirmesi, rapor ve sunum akışı [PLAN.md](dokuman/PLAN.md) dosyasındadır. Kitin özgün README’si [BASLANGIC_KITI.md](dokuman/BASLANGIC_KITI.md) olarak saklanır. Compose değişiklikleri Spark imajına PyMongo ekler, profil altında Python panosunu çalıştırır ve yayınlanan portları yerel makineyle sınırlar.

Bütün ölçümler [birleşik ölçüm tablosunda](kanit/olcumler.csv) toplanmıştır. Ana sonuçlar (grup kartı G221210026):

- **Toplu hat:** 24 Kasım–7 Aralık aralığındaki 3.000.000 ham satırdan 2.988.181 temiz ve tekil olay kaldı (2.913 eksik alan, 3.011 boş değer, 5.895 tekrar). Olay başına 153,72 bayt → 4,36 TB/yıl JSON, gzip Parquet ile 0,39 TB/yıl. Aynı sorgu JSON'da 1,699 s, gzip Parquet'te 0,314 s. Broadcast join sort-merge'den 1,89 ve 2,64 kat hızlı. [Toplu kanıtlar](kanit/toplu/)
- **5 s uyarı:** Kartın tepesinde (1.800 olay/s) bir satışın Kafka'ya yazılmasından panonun API'sinde görünmesine kadar stok uyarısı ortanca 3,21 s, en çok 4,90 s (15 deneme); pano 1 s'de bir yenilenir. Gecikme üst sınırı aynı yükte 4,40 s ile 7,26 s arasında değişti; 7.200 olay/s'de 8,13 s ile sınır aşılıyor. Durum checkpoint'i S3'teyken stok yığını ortanca 9,22 s, yerel diskte 0,86 s. [Akış özetleri](kanit/akis/)
- **Watermark:** Kart koşulunda (%1 geç, ≤ 30 dk) 12 dk watermark 35.929 tekil olaydan 206'sını (%0,57) ciroya almadı; %30 geç veride 6.525'ini (%18,16). 32 dk iki oranda da kaybı sıfırladı.
- **Çökme:** Akış işi veri gelirken `kill -9` ile öldürülüp 20 s sonra aynı checkpoint'lerle başlatıldı. 7.513 Kafka onayı = 7.513 ham Delta kaydı; 7.485 tekil olayın hepsi ciroda; 39 ciro penceresi ve 466 stok Delta'dan bağımsız hesapla eşleşti. [Kayıt](kanit/kirilma-deneyi-cokme.txt)
- **Kafka kesintisi:** Broker durdurulup başlatıldı, sağlıklı hâle dönüş 50,04 s. 6.010 onay = 6.010 ham kayıt, 5.986 tekil olayın hepsi ciroda. [Kayıt](kanit/kirilma-deneyi-kesinti-g.txt)
- **Atomik yazma:** 2.988.181 satırlık tabloya yazarken sürücü öldürüldüğünde Delta sürüm 0'da kaldı; çıplak Parquet okunamaz oldu. [Kayıt](kanit/atomik/kesme-deneyi.txt)

| Çıktı | Konum |
| --- | --- |
| Toplu sorgu sonuçları, grafikleri, sorgu planları, Spark UI, Delta geçmişi | `kanit/toplu/` |
| Atomik yazma deneyleri | `kanit/atomik/` |
| Akış koşularının özetleri ve gecikme dağılımları | `kanit/akis/` |
| Kırılma deneyleri ve canlı demo | `kanit/kirilma-deneyi-*.txt`, `kanit/demo-kafka-dogrulama.txt` |
| Rapor grafikleri ve pano görüntüsü | `kanit/grafikler/`, `kanit/pano/` |
| Ham koşu günlükleri | `kanit/ciktilar/` |

## Kit üzerindeki değişiklikler

- `araclar/uretici.py`: satış şablonuna `--satis-anahtari {urun,magaza,magaza-urun}` seçeneği eklendi. Kitin varsayılanı `urun` olarak kalır; deneylerde `magaza-urun` (anahtar `magaza_id:urun_id`) kullanılır.
- `docker-compose.yml`: Spark imajına PyMongo eklendi, Spark servisine durum checkpoint'leri için `spark-durum` volume'u bağlandı, Python panosu `servis` profilinde çalışır, yayınlanan portlar `127.0.0.1` ile sınırlandı.
- 3 milyon olaylık toplu koşularda sürücü belleği 1 GB'ta `OutOfMemoryError` verir. Bu koşularda `spark-submit --driver-memory 2g` kullanın; genel `spark-defaults.conf` değiştirilmedi.

## Rapor ve sunum

Raporun kaynağı `dokuman/rapor/rapor.html`, sunumunki `dokuman/sunum/sunum_olustur.js` (PowerPoint sunumu üretir). Üye adları, numaraları, katkıları ve onayları `dokuman/uyeler.json` dosyasına yazılır. Rapor PDF'i Edge ya da Chrome ile, sunum PDF'i PowerPoint ile (yoksa LibreOffice ile) üretilir; kapaktaki ve son slayttaki commit kimliği `teslim` etiketinden okunur:

```powershell
cd dokuman/sunum; npm install; cd ../..   # bir kez
python dokuman/pdf_olustur.py
```

Çıktılar `dokuman/teslim/BSM461_Proje_1_G221210026.pdf`, `dokuman/teslim/BSM461_Proje_1_G221210026_sunum.pptx` (sunarken, konuşma notlarıyla) ve `dokuman/teslim/BSM461_Proje_1_G221210026_sunum.pdf` (SABIS) olarak yazılır. `pdftotext` (Poppler) kuruluysa betik raporun Eklerden önce en fazla 25 sayfa olduğunu da denetler.

Son teslim **11 Aralık 2026, 23.59**. Rapor ve sunum SABIS’e, kod ve kanıtlar açık GitHub deposuna teslim edilir. Rapor kapağına üç üyenin bilgileri, senaryo kartı, depo bağlantısı ve son `teslim` commit kimliği eklenir. `teslim` etiketini temiz kurulum ve gerçek deney kanıtları doğrulandıktan sonra oluşturun.
