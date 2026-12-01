"""Consumer Kafka yang membaca data sensor dan menyimpannya ke dashboard/data.json."""

from collections import deque
from datetime import datetime
import json
import os
import time

from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "sensor"
GROUP_ID = "dashboard-grup"
BATAS_SUHU = 35.0
DASHBOARD_DIR = "dashboard"
DATA_FILE = os.path.join(DASHBOARD_DIR, "data.json")
TEMP_FILE = os.path.join(DASHBOARD_DIR, "data.json.tmp")


def simpan_data(terbaru: dict, riwayat: dict, alert: deque) -> None:
    """Menulis ringkasan data terbaru, alert, dan riwayat ke file JSON secara aman."""
    isi = {
        "diperbarui": datetime.now().strftime("%H:%M:%S"),
        "sensor": terbaru,
        "alert": list(alert),
        "riwayat": {nama: list(daftar) for nama, daftar in riwayat.items()},
    }

    with open(TEMP_FILE, "w", encoding="utf-8") as berkas:
        json.dump(isi, berkas, indent=2, ensure_ascii=False)

    # Coba ulang singkat jika file sedang dibaca proses lain di Windows
    for percobaan in range(3):
        try:
            os.replace(TEMP_FILE, DATA_FILE)
            return
        except PermissionError:
            if percobaan == 2:
                raise
            time.sleep(0.05)


def main() -> None:
    """Menjalankan consumer Kafka untuk memperbarui data dashboard setiap ~1 detik."""
    # Pastikan folder dashboard tersedia sebelum menulis data.json
    os.makedirs(DASHBOARD_DIR, exist_ok=True)

    terbaru: dict[str, dict] = {}
    riwayat: dict[str, deque] = {}
    alert: deque[str] = deque(maxlen=20)

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=GROUP_ID,
        auto_offset_reset="latest",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    print(f"Consumer mendengarkan topic '{TOPIC}' (group: '{GROUP_ID}')...")
    print(f"Data akan disimpan ke '{DATA_FILE}'. Tekan Ctrl+C untuk berhenti.")

    terakhir_tulis = 0.0

    try:
        while True:
            # Gunakan poll agar loop tetap berjalan meski belum ada pesan baru
            hasil = consumer.poll(timeout_ms=500)

            for daftar_pesan in hasil.values():
                for record in daftar_pesan:
                    data = record.value
                    if not isinstance(data, dict):
                        continue

                    nama = data.get("sensor")
                    suhu = data.get("suhu")
                    kelembapan = data.get("kelembapan")
                    waktu = data.get("waktu")

                    if None in (nama, suhu, kelembapan, waktu):
                        continue

                    terbaru[nama] = data

                    if nama not in riwayat:
                        riwayat[nama] = deque(maxlen=60)
                    riwayat[nama].append(
                        {
                            "waktu": waktu,
                            "suhu": suhu,
                            "kelembapan": kelembapan,
                        }
                    )

                    if suhu > BATAS_SUHU:
                        teks_alert = f"{waktu} {nama} suhu {suhu} C melewati batas"
                        # appendleft menjaga alert terbaru selalu berada di urutan teratas
                        alert.appendleft(teks_alert)
                        print(f"ALERT: {teks_alert}")

            sekarang = time.monotonic()
            if sekarang - terakhir_tulis >= 1.0:
                simpan_data(terbaru, riwayat, alert)
                terakhir_tulis = sekarang
    except KeyboardInterrupt:
        print("\nMenghentikan consumer...")
    finally:
        consumer.close()
        print("Consumer selesai dan koneksi Kafka ditutup.")


if __name__ == "__main__":
    main()
