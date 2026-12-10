# BSM 461 — Uygulamanın rapor ve sunum eşleştirmesi

Grup kodu G221210026 (üyelerin en küçük öğrenci numarası). Şube 1. öğretim, A grubu. Şablon 2. Teslim 11 Aralık 2026 saat 23.59. Üyeler: Ahmet Talha Bahadır (B231210038), Mehmet Can Bayar (B231210042), Semih Alıcı (G221210026). Ad, numara, onay ve katkı `dokuman/uyeler.json` dosyasından kapağa ve raporun son sayfasına yazılır.

Senaryo kartı (`kanit/senaryo.txt`): ortalama 900 olay/s, tepe 2× = 1.800 olay/s, uyarı ≤ 5 s, %1 geç olay ≤ 30 dk, kayıp ≤ %0,1, ham veri 365 gün, servis p99 ≤ 2.000 ms.

## Rapor başlıkları

| Başlık | Yönerge | Kullanılacak kanıt ve içerik |
| --- | --- | --- |
| Kapak | Bölüm 5 | Grup kartı, açık GitHub bağlantısı, teslim commit’i, üyeler |
| Özet | Bölüm 6 | İki akış ve iki toplu soru, sonuçlar tamamlanınca üç ölçülmüş bulgu |
| Mimari | Z0 | README omurgası, ürün sürümleri, aşağıdaki garanti tablosu |
| Ölçek | Z1 | 900 olay/s ortalama, 1.800 olay/s tepe, 365 gün. 3 milyon ham satırda ölçülen 153,72 bayt/olay ile 4,36 TB/yıl ham JSON, gzip Parquet oranı 0,0902 ile 0,39 TB/yıl. 10× ve 100× için 43,6 ve 436 TB/yıl JSON. Tekilleştirme durumu 235 bayt/anahtar. |
| Depolama | Z2, Z4, Z7 | JSON–Parquet, kodek karşılaştırması, S3 dosya sayısı ve sıralı tarihler, Delta geçmişi, kesinti deneyi |
| Bölümleme | Z3 | Ürün, mağaza ve bileşik anahtar için ölçülen sıcak bölüm payı, tekrarların etkisi ve üretim tutarlılığı |
| Toplu hat | Z5 | Fiziksel planlar, Spark UI, iki join stratejisinin üçer koşusu, iki sorgu |
| Akış hattı | Z8 | Kafka bölüm sayısı, 1 s tetikli durumlu sorgular ve 5 s uyarı ölçümü, yerel ve S3 durum checkpoint'i, 12 ve 32 dk watermark, yeniden başlatma kanıtı |
| Servis ve pano | Z6, Z9 | Kritik stok sorgusu ve mağaza/saat sorgusu, MongoDB indeksleri, her sorgunun 200 tekrar p99 ölçümü, pano görüntüsü |
| Veri kalitesi | Z10 | Eksik alan, boş değer, geçersiz veri ve tekrar sayaçları, iki grafik, KVKK değerlendirmesi |
| Kırılma | Z11 | Aşağıdaki adaylar; çökme, Kafka kesintisi, yazma kesme, stres yükü ve S3 checkpoint'i gerçekten denendi |
| YZ kullanım beyanı | Z12 | Codex ile planlama, Spark/Python/pano kodu ve ilk doküman taslakları. Claude Code ile teslim öncesi deneyler, ölçüm aracı düzeltmeleri, pano arayüzünün grafikleri, rapor grafikleri ve rapor/sunum metni. Grup, doğrulanan değişiklikleri ve kullanım kapsamını `dokuman/uyeler.json` içinde onaylar. |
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

Yönergenin 8.2'deki 12 dakikalık akışı; her slaytın konuşma notu PPTX'te, anlatan üye slaytta yazar.

1. **0–2 dk (Ahmet):** Doldurulmuş omurga şeması (ilk slayt), senaryo kartı ve dört soru.
2. **2–5 dk (Ahmet, Mehmet Can):** İki karar ve ölçümü: yerel durum checkpoint'i (S3'te 9,22 s, yerelde 0,86 s; tepe yükte uçtan uca uyarı ≤ 4,90 s, sınırda) ve watermark 32 dk (12 dk'da %1 geç veride %0,57, %30'da %18,16 kayıp).
3. **5–7 dk (Mehmet Can):** Canlı gösterim: aynı satış iki kez gönderilir, stok ve ciro değişmez; pano "Canlı" şeridiyle her saniye güncellenir.
4. **7–9 dk (Mehmet Can, Semih):** Kırılma: `kill -9` sonrası tam bir kez sonuç; 50 s'lik Kafka kesintisi ve yarıda kesilen Delta/Parquet yazması.
5. **9–10 dk (Semih):** Analizden bulgu: ürün 1 ikinci ürünün 2,14 katı satıyor; bu yüzden Kafka anahtarı mağaza:ürün (2,04 → 1,05).
6. **10–12 dk:** Sorular (ek slayt: biçim ve join ölçümleri).

`BSM461_Proje_1_G221210026.pdf` ve `BSM461_Proje_1_G221210026_sunum.pdf` (ile sunarken kullanılan `.pptx`) dosyaları `python dokuman/pdf_olustur.py` ile `dokuman/rapor/rapor.html`, `dokuman/sunum/sunum_olustur.js` ve `dokuman/uyeler.json` bilgilerinden üretilir. Katkı beyanı ve YZ beyanı rapora eklenir.

## Ölçülen sonuçların yeri

Raporun bütün sayıları şu dosyalardadır: `kanit/olcumler.csv` (birleşik tablo), `kanit/toplu/` (toplu hat, biçim ve join, explain, Spark UI, Delta geçmişi), `kanit/atomik/` (yazma kesme), `kanit/akis/` (akış koşularının özetleri ve gecikme dağılımları), `kanit/kirilma-deneyi-*.txt`, `kanit/pano/`, `kanit/grafikler/`. Deney komutları `dokuman/DENEYLER.md` dosyasındadır.
