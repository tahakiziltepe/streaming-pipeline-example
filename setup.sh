#!/bin/bash
set -e

echo "============================================"
echo "  Streaming Pipeline Başlatılıyor..."
echo "============================================"

# Docker kontrolü
if ! command -v docker &> /dev/null; then
    echo "HATA: Docker yüklü değil. Lütfen önce Docker kurun."
    echo "  https://docs.docker.com/engine/install/"
    exit 1
fi

if ! docker compose version &> /dev/null; then
    echo "HATA: Docker Compose (v2) yüklü değil."
    exit 1
fi

# Eski container'lar varsa temizle
echo "--- Eski container'lar temizleniyor ---"
docker compose down -v 2>/dev/null || true

# Tüm servisleri başlat
echo "--- Servisler başlatılıyor ---"
docker compose up -d

echo ""
echo "============================================"
echo "  Pipeline başarıyla başlatıldı!"
echo "============================================"
echo ""
echo "Çalışan servisler:"
echo "  - Zookeeper  (port 2181)"
echo "  - Kafka      (port 9092, topic: click-events)"
echo "  - Log Generator (saniyede 1 sahte log üretir)"
echo "  - Flume      (logları Kafka'ya iletir)"
echo "  - Spark      (Kafka'dan okur, analiz yapar)"
echo ""
echo "Faydalı komutlar:"
echo "  docker compose ps              # Container durumları"
echo "  docker logs -f log-generator   # Üretilen logları izle"
echo "  docker logs -f spark           # Spark analiz çıktıları"
echo "  docker compose down            # Her şeyi durdur"
echo ""