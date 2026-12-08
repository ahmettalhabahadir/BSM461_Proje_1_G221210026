# Şablon 2 deney kılavuzu

Komutlar Windows PowerShell ve Docker Compose için hazırlanmıştır. Her akış deneyi yeni bir kimlikle yürür. Çıktıların tarihini, çalıştırma kimliğini, veri boyutunu, Docker bellek sınırını ve makineyi rapora kaydedin.

## Toplu hat, dosya düzeni ve Delta

```powershell
docker compose exec -T araclar python araclar/uretici.py --grup B231210038 --sablon satis --toplu 3000000 --gun 14
docker compose exec -T spark spark-submit is/toplu_satis.py --deney rapor --kiyasla --ui-bekle 120
docker compose exec -T araclar python analiz/grafikler.py
docker compose exec -T spark spark-submit is/delta_kesinti.py --deney atomik-1
```

- Spark UI açıkken [localhost:4040](http://localhost:4040) üzerinden Stages ve görev süresi dağılımını kaydedin. `explain-parquet.txt` içindeki `ReadSchema`, `PushedFilters` ve `PartitionFilters` satırlarını, Z5 planındaki her `Exchange` düğümünü raporda açıklayın.
- `--kiyasla` aynı temiz olayları aynı tarih düzeniyle JSON ve üç Parquet kodekinde yazar. Her tekrarda yeni bir sorgu planı kurulur ve sonuçlar eşit olmak zorundadır. İki toplu sorgunun broadcast ve sort-merge planları ayrı kaydedilir. Karşılaştırma çalışma zamanı ve dosya sistemi önbelleğinden etkilenebilir. Üç milyonluk koşuda Gzip, üç Parquet seçeneği içinde en küçük çıktıyı verdi. Okuma süresi Zstd ile yakın olduğundan Gzip varsayılan olarak seçildi. Diğer kodekler `--kodek` ile açıkça seçilebilir.
- Tarih bölümlemesi Türkiye saatinden türetilir. Spark yerelde tarih başına az dosya üretir. Gün başına gerçek dosya boyutuyla karar verin ve küçük dosya düzenini ayrı ölçmek gerekirse aynı veriyi birden fazla parçaya yeniden yazıp aynı sorguyla kıyaslayın.
- Atomiklik deneyi yalıtılmış S3 yollarında önce taban kopyasını oluşturur. Sonra Spark bir yazma görevini kontrollü hatayla keser. Son okunur Delta sürümü, satır sayısı ve toplamlar korunmalı. Çıplak Parquet’in verdiği sonucu logdaki gerçek davranışla raporlayın. Rapor için iki normal sürümün okunmasına ait `delta-gecmis.txt` dosyasını da ekleyin.

## Akış, watermark ve bölümleme

PowerShell’de üretici loglarını UTF-8 olarak saklamak için `Tee-Object` komutunu kullanın. Önce çıktı dizinini oluşturun.

```powershell
New-Item -ItemType Directory -Force kanit/ciktilar | Out-Null
docker compose exec -T araclar python araclar/kafka_deney.py konu --deney gec05
```

Bir terminalde Spark, başka bir terminalde üretici.

```powershell
docker compose exec spark spark-submit is/akis_satis.py --deney gec05
```

```powershell
docker compose exec -T araclar python araclar/uretici.py --grup B231210038 --sablon satis --konu satislar-gec05 --satis-anahtari magaza-urun --hiz 50 --sure 180 --gec-orani 0.05 --gec-en-fazla-dk 10 |
    Tee-Object -FilePath kanit/ciktilar/uretici-gec05.txt
```

Üretici durduktan sonra Spark ilerleme dosyasında stok sorgusunun son ofsetlere ulaştığını ve ciro sorgusunun Delta’yı tükettiğini kontrol edin. Akışı durdurup ölçüm alın. Tüketim tamamlanmadan ölçüm alınırsa `tamponda_veya_aciklanamayan` sayısı sıfır olmayabilir.

```powershell
docker compose exec -T spark spark-submit is/olcum_akis.py --deney gec05 --uretim kanit/ciktilar/uretici-gec05.txt
```

Aynı komutları `gec30` kimliği ve `--gec-orani 0.30` ile tekrarlayın. 10 dakikalık gecikme dağılımı altında iki deneyin de kaybı düşük çıkabilir. Kapanmış saatlik pencereleri doğrudan sınamak için üçüncü koşuda `--gec-orani 0.30 --gec-en-fazla-dk 120` kullanın. Sayaçları grup kartı koşulu ve stres deneyi olarak ayrı değerlendirin. Spark’ın pencereden attığı olay sayısı, MongoDB’deki toplam pencere sayımı ve Kafka teslim özetini birlikte okuyun. Stok gecikmesini, her yığında en eski olayın Kafka’ya yazıldığı andan MongoDB stok güncellemesine kadar ölçün.

Kafka anahtarı için aynı hız, süre, bölüm sayısı ve grup kodunu kullanarak `urun`, `magaza`, `magaza-urun` seçenekleriyle üç temiz konuya kayıt atın. Gerçek bölüm sayımlarını `ozet-*.json` dosyalarından karşılaştırın. Önce 50, sonra 200 olay/s ve makine izin verirse 900 ile 7.200 olay/s hedeflerini ayrı koşularda deneyin. Ölçtüğünüz sürdürülebilir hız ve en yoğun bölüm payı ile tepe yükte gerekli bölüm sayısını hesaplayın. İlk kapasite hesabında bölüm başına üst yükü ölçülen sürdürülebilir kapasitenin %70’iyle sınırlayın. Yerel deneyde yetişmeyen yükü açıkça raporlayın. Kafka broker’ının saklama süresi, yeniden oynatma için ayrılan operasyonel süreye göre seçilir. Karttaki 365 gün, üretim mimarisinin ham nesne deposu hedefidir.

Aynı 10.000 olayın içeriği sabit kalacak şekilde üç anahtarı doğrudan karşılaştırmak için yeni bir ölçüm kimliğiyle `docker compose exec -T araclar python araclar/bolum_olc.py --kimlik z3-tekrar` kullanın. `kanit/kafka-bolum-olcumu.json` dosyasına Kafka’nın onayladığı gerçek bölüm numaraları yazılır.

## Yeniden başlatma ve Z11

1. Yeni `kontrol` ve `yeniden` konuları kurun. Doğruluk deneyinde zamanlama nedeniyle pencere anahtarlarını değiştirmemek için her iki koşuda da aynı başlangıç saati içinde ve aynı kaynak stok/threshold çıktılarıyla çalışın. Canlı doğrulayıcı her adımda MongoDB’yi kontrol eder. `kontrol` çalıştırmasında uygulamayı normal başlatın.
2. `yeniden` koşusunda Spark’ı `--test-kes-batch 0` ile başlatın. Doğrulayıcı ilk stok/ciro değişimini beklerken, yazıp checkpoint’i onaylayamadan duran Spark’ı aynı `--deney yeniden` komutuyla başlatın. Doğrulayıcı dört hareketi ve tekrar kaydını bitirince akışın ilerleme günlüğünü kaydedin. Gerekirse boş yığın nedeniyle ilk veri yığını kimliğini Spark ilerlemesinden belirleyip ayrı yeni kimlikle tekrarlayın.
3. İki kontrollü akış bitince `yeniden` deneyini `--dogrula --referans kontrol` ile ölçün. Araç stokları kontrol koşusuyla, ciro pencerelerini Delta’daki kabul edilmiş olaylarla karşılaştırır.
4. Kafka hizmet kesintisini ayrı bir çalışma kimliğinde, Spark ve süreli üretici çalışırken yürütün. PowerShell betiği broker’ı geri başlatır ve iki taraftaki ofsetleri kaydeder. Üretici teslim durumu ve Spark ilerleme günlüğü toparlanma yorumuna eklenmelidir.

```powershell
docker compose exec -T araclar python araclar/kafka_deney.py dogrula --deney kontrol
docker compose exec -T araclar python araclar/kafka_deney.py dogrula --deney yeniden
docker compose exec -T spark spark-submit is/olcum_akis.py --deney yeniden --dogrula --referans kontrol
./araclar/kirilma_kafka.ps1 -Deney kesinti1 -KesintiSaniye 20
```

Her deneyden sonra `kanit/olcumler.csv` dosyasındaki deney ve koşul adını, Spark UI ve fiziksel plan kanıtlarını rapordaki iddiayla eşleştirin. Akış hizmeti sağlıklıyken çalışan panonun ekran görüntüsünü ve mümkünse kısa demo kaydını alın. Son teslim için grup üyelerinden biri temiz bir proje kopyasında tüm ana komutları yürütür. Yerel veriyi durdurarak korumak için `docker compose --profile servis stop` kullanılır.
