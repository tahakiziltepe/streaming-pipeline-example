# Real-Time Streaming Pipeline

Sahte e-ticaret tıklama loglarını gerçek zamanlı olarak üreten, toplayan ve bir mesaj kuyruğuna ileten küçük ölçekli bir **streaming veri pipeline'ı** projesidir. Tüm servisler Docker üzerinde çalışır — tek komutla başlatılır. Amacı, veri mühendisliğinde sıkça kullanılan araçların temel mantığını uygulamalı olarak anlamaktır.

## Mimari

```
┌──────────────┐      ┌────────────┐      ┌───────────┐      ┌───────────┐      ┌─────────────────┐
│              │      │            │      │           │      │           │      │                 │
│  Log         │─────▶│ access.log │─────▶│   Flume   │─────▶│   Kafka   │─────▶│  Spark          │
│  Generator   │ yazma│ (volume)   │tail-F│ (toplayıcı)│ sink │ (kuyruk)  │     │  Structured     │
│  (Python)    │      │            │      │           │      │           │      │  Streaming      │
└──────────────┘      └────────────┘      └───────────┘      └───────────┘      └─────────────────┘
                                                          topic: click-events     • Ürün bazlı analiz
                                                                                  • Aksiyon bazlı analiz
                                                                                  • 30s windowing
```

## Bileşenler

| Bileşen | Açıklama | Teknoloji |
|---------|----------|-----------|
| **Log Generator** | Saniyede 1 adet sahte e-ticaret tıklama logu üretir ve shared volume'daki `access.log` dosyasına yazar | Python 3.12 |
| **Apache Flume** | `access.log` dosyasını `tail -F` ile izler ve her yeni satırı Kafka'ya iletir | Flume 2.0 |
| **Apache Kafka** | Mesaj kuyruğu. Flume'dan gelen verileri `click-events` topic'inde depolar | Kafka |
| **Spark Streaming** | Kafka'dan gerçek zamanlı veri okur, JSON parse eder, 30 sn'lik pencerelerle ürün ve aksiyon bazlı analiz yapar | Spark 3.5 (Structured Streaming) |
| **Zookeeper** | Kafka'nın koordinasyon servisi | Zookeeper |

## Üretilen Log Formatı

Her saniye shared Docker volume içindeki `access.log` dosyasına şu formatta bir JSON satırı eklenir:

```json
{
  "timestamp": "2026-02-24T17:06:47.641093",
  "user_id": 9663,
  "product": "klavye",
  "action": "click",
  "price": 163.82
}
```

| Alan | Değerler |
|------|----------|
| `product` | laptop, telefon, kulaklık, klavye, mouse |
| `action` | view, click, add_to_cart, purchase |
| `user_id` | 1000–9999 arası rastgele |
| `price` | 10.00–500.00 arası rastgele |

## Proje Yapısı

```
.
├── docker-compose.yml      # Tüm servisleri tanımlar (5 container)
├── setup.sh                # Tek komutla her şeyi başlatan script
├── flume.conf              # Flume agent konfigürasyonu (source → channel → sink)
├── log_generator.py        # Sahte log üreten Python scripti
├── spark_consumer.py       # Spark Structured Streaming Kafka consumer
└── README.md
```

## Ön Gereksinimler

- **Docker** ve **Docker Compose** (v2) yüklü olmalı

## Hızlı Başlangıç

```bash
git clone https://github.com/tahakiziltepe/aws-data-engineering-project.git
cd aws-data-engineering-project
chmod +x setup.sh
./setup.sh
```

Bu kadar! Tek komutla 5 container ayağa kalkar ve pipeline çalışmaya başlar:
- **zookeeper** — Kafka koordinasyon servisi (port 2181)
- **kafka** — Mesaj kuyruğu (port 9092, `click-events` topic'i otomatik oluşturulur)
- **log-generator** — Saniyede 1 sahte e-ticaret logu üretir
- **flume** — Logları izleyip Kafka'ya iletir
- **spark** — Kafka'dan okuyup gerçek zamanlı analiz yapar

### Logları İzleme

```bash
# Üretilen logları izle
docker logs -f log-generator

# Spark analiz çıktılarını izle
docker logs -f spark

# Kafka'dan doğrudan oku
docker exec kafka kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 \
  --topic click-events \
  --from-beginning
```

Spark, Kafka'dan gelen verileri 3 farklı sorgu ile işler:
- **raw_events** — Gelen her event'i olduğu gibi gösterir
- **product_stats** — 30 sn'lik pencerede ürün bazlı event sayısı, toplam ve ortalama fiyat
- **action_stats** — 30 sn'lik pencerede aksiyon (view/click/add_to_cart/purchase) dağılımı

## Durdurma

```bash
docker compose down
```

## Flume Konfigürasyonu

[flume.conf](flume.conf) dosyasındaki agent yapısı:

```
Source (r1)  →  Channel (c1)  →  Sink (k1)
  exec           memory         KafkaSink
  tail -F      capacity:1000   topic: click-events
```

- **Source (`exec`)**: `tail -F /var/log/generated_logs/access.log` komutuyla dosyayı sürekli izler
- **Channel (`memory`)**: Kaynak ile hedef arasında bellek tabanlı tampon görevi görür (1000 event kapasiteli)
- **Sink (`KafkaSink`)**: Gelen her satırı `kafka:9092` adresindeki `click-events` topic'ine yazar

## Veri Akışı Özeti

1. `log_generator.py` her saniye sahte bir e-ticaret olayı üretir ve shared Docker volume'daki `access.log`'a yazar
2. Flume, aynı volume'u mount ederek `access.log` dosyasını `tail -F` ile dinler — yeni satır eklendiğinde anında yakalar
3. Flume, yakaladığı satırı memory channel üzerinden KafkaSink'e iletir
4. Kafka, gelen mesajı `click-events` topic'inde depolar
5. Spark Structured Streaming, consumer olarak Kafka'dan verileri okur
6. Spark, gelen JSON'ları parse edip 30 sn'lik zaman pencerelerinde ürün ve aksiyon bazlı analizler yapar
7. Analiz sonuçları konsola yazdırılır (production'da S3, veritabanı vb. hedeflere yazılabilir)
