"""Skrip opsional untuk mengunggah dashboard/data.json ke server FTP setiap 3 detik."""

from datetime import datetime
import ftplib
import os
import time

DATA_FILE = os.path.join("dashboard", "data.json")
INTERVAL_DETIK = 3


def main() -> None:
    """Membaca konfigurasi FTP dari environment variable dan mengunggah data secara berkala."""
    ftp_host = os.environ.get("FTP_HOST", "").strip()
    ftp_user = os.environ.get("FTP_USER", "").strip()
    ftp_pass = os.environ.get("FTP_PASS", "").strip()
    ftp_dir = os.environ.get("FTP_DIR", "").strip()

    if not ftp_host or not ftp_user or not ftp_pass:
        print("Konfigurasi FTP belum lengkap.")
        print("Atur environment variable berikut di PowerShell sebelum menjalankan skrip:")
        print('  $env:FTP_HOST="ftp.domain-anda.com"')
        print('  $env:FTP_USER="username_ftp"')
        print('  $env:FTP_PASS="password_ftp"')
        print('  $env:FTP_DIR="/public_html/dashboard"   # opsional')
        return

    print(f"Uploader FTP aktif menuju '{ftp_host}' (interval {INTERVAL_DETIK} detik).")
    print("Tekan Ctrl+C untuk berhenti.")

    try:
        while True:
            waktu = datetime.now().strftime("%H:%M:%S")

            try:
                if not os.path.exists(DATA_FILE):
                    print(f"[{waktu}] File '{DATA_FILE}' belum tersedia, menunggu...")
                else:
                    with ftplib.FTP(ftp_host, timeout=10) as ftp:
                        ftp.login(ftp_user, ftp_pass)
                        if ftp_dir:
                            ftp.cwd(ftp_dir)
                        with open(DATA_FILE, "rb") as berkas:
                            ftp.storbinary("STOR data.json", berkas)
                    print(f"[{waktu}] Berhasil mengunggah data.json ke FTP.")
            except Exception as err:
                # Tetap lanjut ke percobaan berikutnya jika terjadi gangguan jaringan/FTP
                print(f"[{waktu}] Gagal mengunggah ke FTP: {err}")

            time.sleep(INTERVAL_DETIK)
    except KeyboardInterrupt:
        print("\nUploader FTP dihentikan.")


if __name__ == "__main__":
    main()
