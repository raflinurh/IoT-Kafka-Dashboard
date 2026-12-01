"""Simulator sensor suhu dan kelembapan yang mengirim data ke Apache Kafka."""

from datetime import datetime
import json
import random
import time

from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "sensor"
INTERVAL_DETIK = 1


def batasi(nilai: float, minimum: float, maksimum: float) -> float:
    """Membatasi nilai agar tetap berada di dalam rentang minimum dan maksimum."""
    return max(minimum, min(maksimum, nilai))


def main() -> None:
    """Menjalankan loop simulasi untuk tiga sensor dan mengirimkannya ke Kafka."""
    # Nilai awal simulasi untuk masing-masing sensor
    status_sensor = {
        "sensor-A": {"suhu": 26.0, "kelembapan": 65.0},
        "sensor-B": {"suhu": 28.0, "kelembapan": 70.0},
        "sensor-C": {"suhu": 30.0, "kelembapan": 75.0},
    }

    # Inisialisasi producer Kafka dengan serialisasi JSON UTF-8
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda data: json.dumps(data).encode("utf-8"),
    )

    print(f"Producer mulai mengirim data simulasi ke topic '{TOPIC}'...")
    print("Tekan Ctrl+C untuk berhenti.")

    try:
        while True:
            waktu_sekarang = datetime.now().strftime("%H:%M:%S")

            for nama_sensor, kondisi in status_sensor.items():
                # Ubah suhu (-0.5 s/d +0.5) dan kelembapan (-1.0 s/d +1.0) secara bertahap
                kondisi["suhu"] = batasi(
                    kondisi["suhu"] + random.uniform(-0.5, 0.5),
                    20.0,
                    40.0,
                )
                kondisi["kelembapan"] = batasi(
                    kondisi["kelembapan"] + random.uniform(-1.0, 1.0),
                    30.0,
                    100.0,
                )

                # Sekitar 2% pesan diberi lonjakan suhu +8 derajat untuk memicu alert
                suhu_kirim = kondisi["suhu"]
                if random.random() < 0.02:
                    suhu_kirim += 8.0

                pesan = {
                    "sensor": nama_sensor,
                    "suhu": round(suhu_kirim, 1),
                    "kelembapan": round(kondisi["kelembapan"], 1),
                    "waktu": waktu_sekarang,
                }

                producer.send(TOPIC, value=pesan)
                print(
                    f"[{pesan['waktu']}] {pesan['sensor']} -> "
                    f"Suhu: {pesan['suhu']} C, Kelembapan: {pesan['kelembapan']}%"
                )

            time.sleep(INTERVAL_DETIK)
    except KeyboardInterrupt:
        print("\nMenghentikan producer...")
    finally:
        # Pastikan semua pesan tersisa terkirim sebelum koneksi ditutup
        producer.flush()
        producer.close()
        print("Producer selesai dan koneksi Kafka ditutup.")


if __name__ == "__main__":
    main()
