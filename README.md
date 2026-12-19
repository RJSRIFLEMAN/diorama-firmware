# Firmware Diorama Interaktif Rumah Adat Indonesia (ESP32 + RC522 + MQTT)

ESP32 DevKit V1 membaca enam RFID RC522 (satu bus SPI), memvalidasi UID terhadap slot, lalu
mengirim event ke MQTT (HiveMQ public, TCP 1883).

## 1. Build & upload (PlatformIO)

1. Buka folder ini di VS Code + ekstensi PlatformIO.
2. Edit `include/secrets.h` (isi `WIFI_SSID` dan `WIFI_PASSWORD`). File ini ada di `.gitignore`.
3. `pio run` untuk compile, `pio run -t upload` untuk upload, `pio device monitor` untuk Serial (115200).

Library (dikunci di `platformio.ini`): MFRC522 ^1.4.11, PubSubClient ^2.8, ArduinoJson ^7.2.0.
Platform `espressif32@6.9.0` (Arduino-ESP32 core 2.0.17). Kode watchdog juga punya cabang untuk core 3.x.

## 2. Wiring

SPI bersama: GPIO18=SCK, GPIO19=MISO, GPIO23=MOSI, 3V3=VCC, GND=GND (semua RC522).

| Slot | Rumah | SS/SDA | RST |
|---|---|---|---|
| 1 | Joglo | GPIO13 | GPIO22 |
| 2 | Rumah Kebaya | GPIO14 | GPIO22 |
| 3 | Rumah Adat Bali | GPIO25 | GPIO22 |
| 4 | Rumah Bolon | GPIO26 | GPIO22 |
| 5 | Honai | GPIO27 | GPIO22 |
| 6 | Rumoh Aceh | GPIO32 | GPIO22 |

Aturan keamanan:
- RC522 **hanya 3.3V**. Jangan 5V. Semua GND common.
- Pasang pull-up 10 kΩ dari tiap SS ke 3.3V.
- Kapasitor 100 nF (keramik) di dekat tiap modul dan 100–470 µF (elektrolit) pada rel 3.3V.
  Jika regulator board kewalahan, pakai regulator 3.3V eksternal (common ground).
- Kabel SPI ≤ 10–20 cm. Jarak antar antena awal 10–15 cm, lalu uji interferensi.
- Pin yang dihindari: GPIO 0, 1, 2, 3, 6–12, 15, 34–39 (strapping/UART0/flash/input-only).
- SPI mulai 1 MHz (`-DMFRC522_SPICLOCK=1000000u` di `platformio.ini`); naikkan ke `4000000u` setelah stabil.

## 3. Perilaku firmware

- Polling bergantian satu slot per langkah; antena hanya ON pada slot yang sedang dibaca.
- Kartu baru: dua pembacaan UID sama berturut-turut → `correct` / `wrong`.
- Kartu dilepas: 3 kegagalan baca berturut-turut dan ≥ 300 ms → `empty`.
- Kartu diganti langsung: UID baru dikenali dan event baru dikirim.
- Event hanya saat status berubah (kartu diam tidak mengirim apa pun).
- Saat MQTT putus, RFID tetap dibaca; setelah tersambung kembali status online + snapshot dikirim ulang.
- Reconnect Wi-Fi dan MQTT dengan backoff 1 s → 30 s. Watchdog 20 detik.
- Reader yang tidak merespons dicek ulang tiap 5 detik.

## 4. SCAN_MODE

Aktifkan lewat Serial (`scan on`, `scan off`, `scan`) atau MQTT command `scan_mode`.
Saat aktif, pembacaan mentah dicetak (maks. 1x/detik/slot):

```
[SLOT 1]
NAME: jateng
UID: 07B36A05
EXPECTED: 07B36A05
HOUSE: Rumah Joglo
STATUS: CORRECT
```

Perintah Serial lain: `status`, `sync`, `reset`, `calibrate`, `help`.

## 5. MQTT

Prefix: `diorama-ganti-kode-unik-8x2k`

| Topic | Arah | Retain | Isi |
|---|---|---|---|
| `/scan` | ESP32→web | tidak | event `card_detected` / `card_removed` |
| `/state` | ESP32→web | **ya** | snapshot enam slot |
| `/status` | ESP32→web | **ya** (online & LWT offline QoS 1) | status perangkat |
| `/command` | web→ESP32 | **jangan retain** | `reset`, `sync`, `scan_mode`, `calibrate` |

Catatan penting:
- PubSubClient hanya mampu publish QoS 0. LWT memakai QoS 1 + retain, subscribe command QoS 1.
- **Acknowledgement command** (tambahan kontrak, agar website tidak mengira command sukses sebelum ada respons):
  ESP32 mempublikasikan ke `/status` (tidak retained):
  `{"device_id","type":"command_ack","command","request_id","ok","message","scan_mode","timestamp"}`.
  Untuk `calibrate`, ada array `slots` berisi `reader_ok`, `chip_version`, `self_test`.
  Pesan `/status` biasa (online/offline) tidak memiliki field `type`.
- Perlindungan retained command: pesan yang tiba ≤ 1,5 detik setelah subscribe diabaikan, dan
  `request_id` yang sudah pernah diproses (8 terakhir) diabaikan. Website sebaiknya tidak publish command dengan retain
  dan memakai `request_id` unik.
- `reset` melupakan status internal; kartu yang masih menempel akan terbaca ulang dan memicu event baru.
- Daerah asal slot 4 dikirim sebagai `"Sumatera Utara"` sesuai kontrak JSON.

Uji dengan mosquitto:

```
mosquitto_sub -h broker.hivemq.com -t "diorama-ganti-kode-unik-8x2k/#" -v
mosquitto_pub -h broker.hivemq.com -t "diorama-ganti-kode-unik-8x2k/command" -m '{"command":"sync","request_id":"sync-001"}'
mosquitto_pub -h broker.hivemq.com -t "diorama-ganti-kode-unik-8x2k/command" -m '{"command":"scan_mode","enabled":true,"request_id":"scan-001"}'
```

Broker publik HiveMQ terbuka untuk siapa pun; prefix topic hanya pengaman seadanya. Jangan kirim data sensitif.

## 6. Ganti ke broker TLS

Set `-DMQTT_USE_TLS=1`, ubah `MQTT_PORT` ke 8883, isi username/password di `main.cpp`, dan definisikan
`MQTT_CA_CERT` (sertifikat root) agar tidak memakai `setInsecure()`.

## 7. Pemecahan masalah

- `versi chip=0x00/0xFF`: kabel, 3.3V, atau SS salah; slot ditandai MATI dan dicek ulang otomatis.
- Pembacaan putus-putus: perbaiki catu daya/kapasitor, perpendek kabel, jauhkan antena.
- `self-test GAGAL` pada klon RC522 umum terjadi, selama kartu terbaca normal, abaikan.
- Jika compile memberi peringatan redefinisi `MFRC522_SPICLOCK`, aman; flag build tetap berlaku.
