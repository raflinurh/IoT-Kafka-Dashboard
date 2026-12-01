# IoT Kafka Dashboard

Dashboard pemantauan suhu dan kelembapan sensor secara real-time berbasis *event streaming* menggunakan **Apache Kafka**, **Python**, dan **Chart.js**.

> **Catatan:** Seluruh data sensor pada proyek ini merupakan **data simulasi** yang dihasilkan oleh skrip Python, bukan berasal dari perangkat IoT sungguhan.

![Tampilan Dashboard IoT Kafka](docs/screenshot.png)

## Fitur Utama & Tech Stack

- **Event Streaming:** Apache Kafka mode KRaft (single-node tanpa Zookeeper) di atas Docker Compose.
- **Producer & Consumer Python:** Memisahkan simulasi sensor (`producer.py`) dan pemrosesan aliran data (`consumer.py`) menggunakan `kafka-python`.
- **Riwayat & Deteksi Alert Real-Time:** Menyimpan jendela 60 data terakhir per sensor dengan `deque`, mendeteksi lonjakan suhu (> 35°C), dan menulis snapshot JSON secara aman (*atomic write* via `os.replace`).
- **Dashboard Web Responsif:** Antarmuka HTML/CSS/JavaScript murni tanpa *build tool* dengan grafik garis Chart.js, indikator status `● live`, dan daftar alert otomatis.

## Alur Data

```text
producer.py ──► topic "sensor" (Kafka) ──► consumer.py ──► dashboard/data.json ──► dashboard/index.html
```

1. `producer.py` membangkitkan data suhu dan kelembapan untuk 3 sensor (`sensor-A`, `sensor-B`, `sensor-C`) setiap detik ke topic Kafka `sensor`.
2. `consumer.py` membaca pesan dari topic `sensor`, mencatat riwayat serta alert suhu > 35°C, dan menulisnya ke `dashboard/data.json`.
3. `dashboard/index.html` membaca `data.json` setiap 2 detik untuk memperbarui kartu sensor, grafik Chart.js, dan daftar alert.

## Prasyarat

- **Docker Desktop** (beserta Docker Compose) dalam kondisi aktif.
- **Python 3** (di Windows memakai perintah `py`; untuk macOS/Linux gunakan `python3`).

## Langkah Menjalankan (Windows)

### 1. Jalankan Apache Kafka (Docker)

Jika sebelumnya sudah pernah ada container bernama `kafka`, hapus terlebih dahulu:

```powershell
docker rm -f kafka
```

Lalu jalankan Kafka mode KRaft:

```powershell
docker compose up -d
```

### 2. Pasang Dependensi Python

```powershell
py -m pip install -r requirements.txt
```

### 3. Jalankan Consumer dan Producer

Buka dua jendela terminal terpisah di folder proyek:

- **Jendela 1 (Consumer):**

  ```powershell
  py consumer.py
  ```

- **Jendela 2 (Producer):**

  ```powershell
  py producer.py
  ```

### 4. Buka Dashboard Web

Buka jendela terminal baru, masuk ke folder `dashboard`, lalu jalankan web server lokal Python:

```powershell
cd dashboard
py -m http.server 8000
```

Setelah itu buka browser dan kunjungi:

```text
http://localhost:8000
```

> **Penting:** Membuka file `dashboard/index.html` secara langsung (klik ganda / protokol `file://`) akan gagal memuat data karena pembatasan keamanan browser (CORS) terhadap permintaan `fetch()` ke file lokal. Gunakan server HTTP seperti perintah di atas.

## Opsional: Unggah ke Shared Hosting via FTP (`uploader.py`)

Jika Anda ingin menampilkan dashboard di shared hosting statis:

1. Unggah file `dashboard/index.html` secara manual ke folder web hosting Anda (cukup sekali).
2. Di komputer lokal (PowerShell), atur environment variable FTP lalu jalankan `uploader.py` saat `consumer.py` dan `producer.py` sedang aktif:

```powershell
$env:FTP_HOST="ftp.domain-anda.com"
$env:FTP_USER="username_ftp"
$env:FTP_PASS="password_ftp"
$env:FTP_DIR="/public_html/dashboard"
py uploader.py
```

Skrip akan mengunggah `dashboard/data.json` ke server FTP setiap 3 detik.

## Batasan

- Dashboard hanya ikut diperbarui selama `consumer.py` aktif berjalan dan menulis `dashboard/data.json`.
- Apache Kafka dan skrip Python Kafka (`producer.py`/`consumer.py`) tidak dapat dijalankan di shared hosting biasa karena membutuhkan Docker/VPS dan proses background permanen.
