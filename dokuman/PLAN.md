# BSM 461 — Uygulamanın rapor ve sunum eşleştirmesi

Grup kodu B231210038. Şube 1. Şablon 2. Teslim 11 Aralık 2026 saat 23.59. Üç üyenin adı, numarası, onayı ve katkısı grup tarafından kapakta ve raporun son sayfasında tamamlanır.

## Rapor başlıkları

| Başlık | Yönerge | Kullanılacak kanıt ve içerik |
| --- | --- | --- |
| Kapak | Bölüm 5 | Grup kartı, açık GitHub bağlantısı, teslim commit’i, üyeler |
| Özet | Bölüm 6 | İki akış ve iki toplu soru, sonuçlar tamamlanınca üç ölçülmüş bulgu |
| Mimari | Z0 | README omurgası, ürün sürümleri, aşağıdaki garanti tablosu |
| Ölçek | Z1 | 900 olay/s ortalama, 7.200 olay/s tepe, 365 gün. 3 milyon ham satırda ölçülen 154,24 bayt/olay ile 4,38 TB/yıl ham JSON, gzip Parquet oranı 0,0899 ile 0,39 TB/yıl. 10× ve 100× için 43,8 ve 437,8 TB/yıl JSON. |
| Depolama | Z2, Z4, Z7 | JSON–Parquet, kodek karşılaştırması, S3 dosya sayısı ve sıralı tarihler, Delta geçmişi, kesinti deneyi |
| Bölümleme | Z3 | Ürün, mağaza ve bileşik anahtar için ölçülen sıcak bölüm payı, tekrarların etkisi ve üretim tutarlılığı |
| Toplu hat | Z5 | Fiziksel planlar, Spark UI, iki join stratejisinin üçer koşusu, iki sorgu |
| Akış hattı | Z8 | Kafka bölüm sayısı, watermark, checkpoint, geç veri ve yeniden başlatma kanıtı |
| Servis ve pano | Z6, Z9 | Kritik stok sorgusu ve mağaza/saat sorgusu, MongoDB indeksleri, her sorgunun 200 tekrar p99 ölçümü, pano görüntüsü |
| Veri kalitesi | Z10 | Eksik alan, boş değer, geçersiz veri ve tekrar sayaçları, iki grafik, KVKK değerlendirmesi |
| Kırılma | Z11 | Aşağıdaki üç aday, en az bir gerçek kesinti, belirtiler ve toparlanma zamanı |
| YZ kullanım beyanı | Z12 | Codex ile planlama, Spark/Python/pano kodu ve ilk doküman taslakları. Claude Code ile teslim öncesi deneyler, ölçüm aracı düzeltmeleri, rapor grafikleri ve rapor/sunum metni. Grup, doğrulanan değişiklikleri ve kullanım kapsamını `dokuman/uyeler.json` içinde onaylar. |
| Katkı beyanı | Bölüm 6 | Üç üyenin gerçekleştirdiği iş, doğrulama ve imza/onay |
| Ekler | Bölüm 6–7 | Ortam doğrulaması, veri sözlüğü, uzun planlar ve ham deney çıktıları |

## Mimari garanti tablosu

| Bağlantı | Yerel kopya ve sıra | Kesintide davranış ve üretim tasarımı |
| --- | --- | --- |
| Üretici → Kafka | Broker tek kopya. Kafka bölümü kendi yazma sırasını korur. Olay zamanı farklı sırada gelebilir. | Broker erişilemezse üretici kuyruk, tekrar ve teslim hatası üretir. Üretimde 3 kopya, `min.insync.replicas=2` ve `acks=all` hedeflenir. |
| Üretici → SeaweedFS | Nesne deposu tek düğümlü. Günlük dosyalarda sürüm sırası Delta kayıt defterine aittir. | Üretici yazamazsa ham partinin tamamlanması beklenir. Üretimde birden çok arıza alanı ve sürümleme/saklama kuralı değerlendirilir. |
| Kafka → Spark | Ofset bölüm başına tutulur. Spark yerel motor, kaynak Kafka tek broker. | Checkpoint ile kaldığı yerden tekrar okunur. Saklama süresi aşıldığında Spark veri kaybı hatasıyla durur. |
| Spark → Delta | S3 üzerinde tek düğüm. Tablo sürümleri atomik log commit’iyle sıralanır. | Yazma kesilirse son commit okunabilir. Örnek ortamda tablo başına tek yazıcı kullanılır. |
| Spark → MongoDB | Tek MongoDB düğümü. Belge anahtarı ve mutlak değerle yinelenen yazı güvenli. | Bağlantı hatasında mikro yığın başarısız olur. Yeniden başlatıldığında checkpoint ve sabit belge anahtarı kullanılır. Üretimde çoğunluk onaylı replica set değerlendirilir. |
| MongoDB → Pano | Tek yerel servis. İndeks sırası stok ve saat sorgularında sabittir. | Pano erişim hatasını ve son okuma zamanını gösterir. Üretimde okuma eskiliği ve failover ölçülür. |

Üretim taslağında stok ve para yazısı için ağ bölünmesinde tutarlılığa öncelik verilir. Normal durumda çoğunluk onayı için ek gecikme kabul edilir. Z3’te bu yazma yolunu PACELC açısından PC/EC olarak tartışın. Pano okumalarının eskilik ve erişilebilirlik hedefini ayrı değerlendirip yerel tek düğümün sınırlarını açıkça yazın.

## Veri sözlüğü ve kalite

| Alan | Tip | Anlam |
| --- | --- | --- |
| `olay_zamani` | ISO-8601 UTC → Spark timestamp | Olayın meydana geldiği an |
| `siparis_id` | string | Kitte tek üretim koşusundaki olay kimliği, örnek `S000000001` |
| `magaza_id` | int | 1–20 aralığında mağaza kimliği |
| `urun_id` | int | 1–500 aralığında ürün kimliği |
| `adet` | int | Pozitif ürün adedi |
| `birim_fiyat` | decimal(12,2) | Birim fiyat, TL |
| `tur` | string | `satis`, `iade` veya `stok_girisi` |

Kit sentetik mağaza, ürün ve sipariş kimliği üretir. Doğrudan kişisel alan bulunmaz. Gerçek müşteri verisi eklenirse sipariş numarası dış tablolarla eşleştirilebilir. Açık depoya ham satış verisi yüklemeyin.

## Kırılma deneyleri

| Tetikleyici | Bakılacak belirti | Üretim müdahalesi |
| --- | --- | --- |
| Tek Kafka broker durur | Üretici teslim hatası veya bekleme, ofset ilerlemesinin durması, Spark yığın süreleri | Dağıtılmış kopyalar, ISR sınırı, gecikme alarmı |
| Delta ve çıplak Parquet yazısı yarıda kesilir | Delta son sürümü okur. Parquet’in okuma sonucu kontrollü deneyden alınır. | Delta commit kontrolü, tek yazıcı, başarısız işin kontrollü tekrarı |
| Tepe yük veya aşırı geç kayıt | Yığın süresi, işlenen hız, bölüm çarpıklığı, watermark nedeniyle atılan kayıtlar | Tüketim ve bölüm kapasitesini artırma, uyarı tazeliği ile geç kayıt sınırını yeniden ölçme |

## Sunum akışı

1. **0–2 dk:** Doldurulmuş mimari ve veri akışı.
2. **2–5 dk:** Bileşik Kafka anahtarı ve watermark/çıktı kararı. Ölçümleri sunun.
3. **5–7 dk:** Pano, bir stok düşüşü, tekrar kaydının etkisiz kalması ve saatlik ciro.
4. **7–9 dk:** Akış işinin `kill -9` ile çökertilmesi, Kafka kesintisi ve yarıda kesilen Delta/Parquet yazması.
5. **9–10 dk:** Bulgu: Spark'ın watermark sayacı kaybı 5 kat az gösteriyor (175'e karşı 841 olay).
6. **10–12 dk:** Sorular.

`BSM461_Proje_1_B231210038.pdf` ve `BSM461_Proje_1_B231210038_sunum.pdf` dosyaları `python dokuman/pdf_olustur.py` ile `dokuman/rapor/` kaynaklarından ve `dokuman/uyeler.json` bilgilerinden üretilir. Katkı beyanı ve YZ beyanı rapora eklenir.

## Docker koşusunun doğruladığı sonuçlar

- **Toplu analiz.** 19 Kasım–2 Aralık dönemindeki 3.000.000 ham satırın 2.988.087’si geçerli ve tekildir. Ürün 1, 1.510.442 adetle ilk sıradadır. Mağaza 4, %4,55 ile en yüksek iade oranına sahiptir. Temiz JSON 422,27 MB, Gzip Parquet 37,97 MB yer kapladı. Gzip okuma süresi ortalama 0,348 s, Zstd 0,358 s. Fark küçük olduğu için Gzip tercihini dosya boyutu da destekler. [Toplu ölçümler](../kanit/rapor-docker/olcumler.csv)
- **Spark planı.** Tarih filtresi bölümleri eler. Parquet okuyucusu satış filtresini uygular ve mağaza sayımında yalnızca `magaza_id`, `adet` ve `tur` sütunlarını okur. Toplama öncesindeki hash exchange aynı mağazanın ara toplamlarını birleştirir. Son range exchange mağaza sıralamasını sağlar. Broadcast planı küçük boyut tablosunu yayar. Sort-merge planı birleşim anahtarına göre iki girişi de yeniden bölümler ve sıralar. [Parquet sorgu planı](../kanit/rapor-docker/explain-parquet.txt)
- **Bölümleme.** Aynı 10.000 olay gerçek Kafka’da sekiz bölüme yazıldı. En dolu bölüm / ortalama oranı ürün anahtarında 2,009, mağaza anahtarında 1,436, bileşik anahtarda 1,085 çıktı. 7.200 olay/s tepe yükünü bu dağılımla ölçeklersek en yoğun bölüm yaklaşık 976 olay/s alır. %70 kullanım hedefi için o bölümün en az 1.395 olay/s sürdürebilmesi gerekir. Bu değer tepe yükte ölçülecek kapasite hedefidir. [Kafka bölüm ölçümü](../kanit/kafka-bolum-olcumu.json)
- **Canlı demo ve kesinti.** Dört Kafka kaydından üç tekil olay işlendi. Son stok 8 adet, mağaza 7 net cirosu 960 TL. Demo aynı checkpoint ile yeniden başladığında ciro ve tekil olay sayısı korundu. Ayrı yazma arızasında Delta sürüm 0 okundu ve 29.874 satır korundu. Çıplak Parquet klasörü aynı arızadan sonra okunamadı. [Demo ölçümü](../kanit/ilk-docker/ozet-demo.json) · [Kesinti kanıtı](../kanit/ilk-docker/delta-kesinti-ilk-docker.txt)
- **Watermark.** 50 olay/s hızda, 60’ar saniye ve 10 dakika azami gecikmeyle iki koşu yapıldı. %5 geç veri koşusunda 2.995, %30 koşusunda 2.996 geçerli tekil olayın tamamı ciroda sayıldı. İki koşuda da watermark kaybı sıfır. Bu sonuç ölçülen yükü kapsar. [Geç veri ölçümleri](../kanit/akis-docker/olcumler.csv)
- **Kafka kesintisi.** 10 saniyelik planlı bekleme dahil durdurma ve yeniden sağlıklı duruma gelme 34,79 saniye sürdü. Üreticide bağlantı hataları göründü. Yeniden bağlantıdan sonra Kafka 2.504 kaydı onayladı ve hepsi ham Delta’ya ulaştı. Dört geçersiz ve dört tekrar çıkarılınca 2.496 geçerli tekil olayın tamamı MongoDB ciro sayımına girdi. İlerleme günlüğünde bir bozuk satır tespit edildi ve eşzamanlı günlük yazımı için kilit eklendi. Teslim sayıları kaynak ve çıktı üzerinden karşılaştırıldı. [Kafka kesinti kaydı](../kanit/kirilma-deneyi-kesinti1.txt) · [Sayım](../kanit/akis-docker/ozet-kesinti1.json)
