/*
 * DIORAMA INTERAKTIF RUMAH ADAT INDONESIA BERBASIS RFID DAN MQTT
 * ESP32 DevKit V1 + 6x MFRC522 (shared SPI) + MQTT (HiveMQ public, TCP 1883)
 *
 * Catatan desain:
 *  - Satu bus SPI, enam objek MFRC522, polling bergantian (satu SS aktif sekali waktu).
 *  - RST bersama GPIO 22 dikendalikan manual (pulse sekali saat boot); objek MFRC522
 *    dibuat dengan UNUSED_PIN sehingga library memakai soft reset per chip.
 *  - Antena dinyalakan hanya pada slot yang sedang dipoll (mengurangi interferensi).
 *  - Debounce berbasis millis(); event hanya saat status berubah.
 *  - PubSubClient hanya mendukung publish QoS 0; LWT memakai QoS 1 + retain.
 */
#include <Arduino.h>
#include <WiFi.h>
#include <SPI.h>
#include <MFRC522.h>
#include <PubSubClient.h>
#include <ArduinoJson.h>
#include <esp_task_wdt.h>
#include <time.h>
#include <string.h>
#include <strings.h>
#include "secrets.h"

#ifndef MQTT_USE_TLS
#define MQTT_USE_TLS 0
#endif
#if MQTT_USE_TLS
#include <WiFiClientSecure.h>
#endif

// ============================================================================
// KONFIGURASI
// ============================================================================
static const char *DEVICE_ID = "esp32-diorama-01";

// --- MQTT (ESP32: TCP biasa, tanpa TLS, tanpa autentikasi) ---
static const char *MQTT_HOST = "broker.hivemq.com";
static const uint16_t MQTT_PORT = 1883;
static const char *MQTT_USERNAME = "";
static const char *MQTT_PASSWORD = "";
static const char *MQTT_PREFIX = "diorama-ganti-kode-unik-8x2k";

// --- Pin hardware ---
static const uint8_t PIN_SCK = 18;
static const uint8_t PIN_MISO = 19;
static const uint8_t PIN_MOSI = 23;
static const uint8_t PIN_RST = 22; // RST bersama untuk semua RC522

// --- Timing ---
static const uint32_t WDT_TIMEOUT_S = 20;
static const uint32_t ANTENNA_SETTLE_MS = 5;    // waktu kartu "bangun" setelah antena ON
static const uint32_t POLL_GAP_MS = 2;          // jeda antar slot
static const uint8_t CONFIRM_HITS = 2;          // pembacaan UID sama berturut-turut
static const uint8_t REMOVE_MISSES = 3;         // gagal baca berturut-turut
static const uint32_t REMOVE_MIN_MS = 300;      // minimal sejak terakhir terlihat
static const uint32_t READER_RECHECK_MS = 5000; // coba pulihkan reader yang tidak merespons
static const uint32_t HEARTBEAT_MS = 60000;
static const uint32_t WIFI_BACKOFF_MIN_MS = 1000;
static const uint32_t WIFI_BACKOFF_MAX_MS = 30000;
static const uint32_t MQTT_BACKOFF_MIN_MS = 1000;
static const uint32_t MQTT_BACKOFF_MAX_MS = 30000;
static const uint32_t COMMAND_GRACE_MS = 1500;  // abaikan pesan yang tiba tepat setelah subscribe (retained)

// ============================================================================
// DATA ENAM RUMAH ADAT — SINGLE SOURCE OF TRUTH (jangan diduplikasi)
// ============================================================================
struct SlotConfig {
  uint8_t slot_id;
  const char *slot_name;
  uint8_t ss_pin;
  const char *expected_uid;
  const char *nama_rumah;
  const char *daerah_asal;
};

static const uint8_t SLOT_COUNT = 6;
static const SlotConfig SLOTS[SLOT_COUNT] = {
    {1, "jateng", 13, "07B36A05", "Rumah Joglo", "Jawa Tengah"},
    {2, "jakarta", 14, "63088105", "Rumah Kebaya", "Jakarta"},
    {3, "bali", 25, "42CD8005", "Rumah Adat Bali", "Bali"},
    {4, "batak", 26, "91477F05", "Rumah Bolon", "Sumatera Utara"},
    {5, "papua", 27, "02E07F05", "Honai", "Papua"},
    {6, "aceh", 32, "67C97F05", "Rumoh Aceh", "Aceh"},
};

// ============================================================================
// STATE
// ============================================================================
enum class SlotStatus : uint8_t { Empty, Correct, Wrong };

static const size_t UID_STR_LEN = 21; // sampai 10 byte UID -> 20 hex + NUL

struct SlotRuntime {
  SlotStatus status = SlotStatus::Empty;
  char confirmedUid[UID_STR_LEN] = "";
  char candidateUid[UID_STR_LEN] = "";
  uint8_t candidateHits = 0;
  uint8_t misses = 0;
  uint32_t lastSeenMs = 0;
  uint32_t lastRawLogMs = 0;
  uint32_t lastChangeEpoch = 0;
};

static MFRC522 *readers[SLOT_COUNT];
static SlotRuntime runtime[SLOT_COUNT];
static bool readerOk[SLOT_COUNT];
static uint32_t readerRecheckMs[SLOT_COUNT];

static bool scanMode = false;
static bool snapshotDirty = true;

// Topic
static char TOPIC_SCAN[96];
static char TOPIC_STATE[96];
static char TOPIC_STATUS[96];
static char TOPIC_COMMAND[96];

// Jaringan
#if MQTT_USE_TLS
static WiFiClientSecure netClient;
#else
static WiFiClient netClient;
#endif
static PubSubClient mqtt(netClient);

static uint32_t wifiNextAttemptMs = 0;
static uint32_t wifiBackoffMs = WIFI_BACKOFF_MIN_MS;
static bool wifiWasConnected = false;
static uint32_t mqttNextAttemptMs = 0;
static uint32_t mqttBackoffMs = MQTT_BACKOFF_MIN_MS;
static uint32_t subscribedAtMs = 0;
static uint32_t lastHeartbeatMs = 0;
static uint8_t pollCursor = 0;
static uint32_t lastPollMs = 0;

static char payloadBuf[1536];

// Antrian command (diproses di loop, bukan di dalam callback MQTT)
struct PendingCmd {
  char command[16];
  bool hasEnabled;
  bool enabled;
  char requestId[40];
};
static PendingCmd cmdQueue[4];
static uint8_t cmdHead = 0, cmdTail = 0, cmdCount = 0;

// Dedupe request_id (cegah eksekusi ulang akibat pesan retained / duplikat)
static char seenIds[8][40];
static uint8_t seenIdx = 0;

// Hasil kalibrasi terakhir
static uint8_t calibVersion[SLOT_COUNT];
static bool calibSelfTest[SLOT_COUNT];

// Serial
static char serialBuf[48];
static uint8_t serialLen = 0;

// ============================================================================
// UTIL
// ============================================================================
static const char *statusText(SlotStatus s) {
  switch (s) {
  case SlotStatus::Correct: return "correct";
  case SlotStatus::Wrong: return "wrong";
  default: return "empty";
  }
}

static uint32_t nowEpoch() {
  time_t t = time(nullptr);
  if (t > 1700000000) return (uint32_t)t;
  return millis() / 1000; // fallback sebelum NTP sinkron
}

static void buildTopics() {
  snprintf(TOPIC_SCAN, sizeof(TOPIC_SCAN), "%s/scan", MQTT_PREFIX);
  snprintf(TOPIC_STATE, sizeof(TOPIC_STATE), "%s/state", MQTT_PREFIX);
  snprintf(TOPIC_STATUS, sizeof(TOPIC_STATUS), "%s/status", MQTT_PREFIX);
  snprintf(TOPIC_COMMAND, sizeof(TOPIC_COMMAND), "%s/command", MQTT_PREFIX);
}

static void feedWatchdog() { esp_task_wdt_reset(); }

static void setupWatchdog() {
#if defined(ESP_ARDUINO_VERSION_MAJOR) && ESP_ARDUINO_VERSION_MAJOR >= 3
  esp_task_wdt_config_t cfg = {};
  cfg.timeout_ms = WDT_TIMEOUT_S * 1000;
  cfg.idle_core_mask = 0;
  cfg.trigger_panic = true;
  esp_task_wdt_reconfigure(&cfg);
#else
  esp_task_wdt_init(WDT_TIMEOUT_S, true);
#endif
  esp_task_wdt_add(NULL);
}

// ============================================================================
// PUBLISH
// ============================================================================
static bool publishJson(const char *topic, JsonDocument &doc, bool retain) {
  size_t n = serializeJson(doc, payloadBuf, sizeof(payloadBuf));
  if (n == 0 || n >= sizeof(payloadBuf)) {
    Serial.println(F("[MQTT] payload terlalu besar / gagal serialisasi"));
    return false;
  }
  return mqtt.publish(topic, payloadBuf, retain);
}

static void fillSlotObject(JsonObject o, uint8_t i) {
  const SlotConfig &c = SLOTS[i];
  const SlotRuntime &r = runtime[i];
  o["slot_id"] = c.slot_id;
  o["slot_name"] = c.slot_name;
  o["house_name"] = c.nama_rumah;
  o["origin"] = c.daerah_asal;
  o["expected_uid"] = c.expected_uid;
  if (r.confirmedUid[0]) o["detected_uid"] = r.confirmedUid;
  else o["detected_uid"] = nullptr;
  o["status"] = statusText(r.status);
}

static bool publishSnapshot() {
  if (!mqtt.connected()) return false;
  JsonDocument doc;
  doc["device_id"] = DEVICE_ID;
  doc["type"] = "snapshot";
  JsonArray arr = doc["slots"].to<JsonArray>();
  for (uint8_t i = 0; i < SLOT_COUNT; i++) {
    fillSlotObject(arr.add<JsonObject>(), i);
  }
  doc["timestamp"] = nowEpoch();
  bool ok = publishJson(TOPIC_STATE, doc, true);
  Serial.println(ok ? F("[MQTT] snapshot terkirim") : F("[MQTT] snapshot GAGAL"));
  return ok;
}

static bool publishStatusOnline() {
  if (!mqtt.connected()) return false;
  JsonDocument doc;
  doc["device_id"] = DEVICE_ID;
  doc["status"] = "online";
  doc["ip_address"] = WiFi.localIP().toString();
  doc["timestamp"] = nowEpoch();
  return publishJson(TOPIC_STATUS, doc, true);
}

static void publishScanEvent(uint8_t i) {
  if (!mqtt.connected()) return; // offline: status tersimpan, akan disinkronkan lewat snapshot
  const SlotConfig &c = SLOTS[i];
  const SlotRuntime &r = runtime[i];
  JsonDocument doc;
  doc["device_id"] = DEVICE_ID;
  doc["slot_id"] = c.slot_id;
  doc["slot_name"] = c.slot_name;
  if (r.status == SlotStatus::Empty) {
    doc["status"] = "empty";
    doc["event"] = "card_removed";
    doc["detected_uid"] = nullptr;
  } else {
    doc["expected_house"] = c.nama_rumah;
    doc["expected_uid"] = c.expected_uid;
    doc["detected_uid"] = r.confirmedUid;
    doc["origin"] = c.daerah_asal;
    doc["status"] = statusText(r.status);
    doc["event"] = "card_detected";
  }
  doc["timestamp"] = nowEpoch();
  publishJson(TOPIC_SCAN, doc, false);
}

static void sendAck(const PendingCmd &c, bool ok, const char *message, bool includeCalib) {
  if (!mqtt.connected()) return;
  JsonDocument doc;
  doc["device_id"] = DEVICE_ID;
  doc["type"] = "command_ack";
  doc["command"] = c.command;
  doc["request_id"] = c.requestId;
  doc["ok"] = ok;
  doc["message"] = message;
  doc["scan_mode"] = scanMode;
  if (includeCalib) {
    JsonArray arr = doc["slots"].to<JsonArray>();
    for (uint8_t i = 0; i < SLOT_COUNT; i++) {
      JsonObject o = arr.add<JsonObject>();
      o["slot_id"] = SLOTS[i].slot_id;
      o["reader_ok"] = readerOk[i];
      o["chip_version"] = calibVersion[i];
      o["self_test"] = calibSelfTest[i];
    }
  }
  doc["timestamp"] = nowEpoch();
  publishJson(TOPIC_STATUS, doc, false); // non-retained: tidak menimpa status online/offline
}

// ============================================================================
// RFID
// ============================================================================
static void formatUid(const MFRC522::Uid &uid, char *out, size_t outLen) {
  size_t pos = 0;
  for (byte b = 0; b < uid.size && pos + 2 < outLen; b++) {
    pos += snprintf(out + pos, outLen - pos, "%02X", uid.uidByte[b]);
  }
  if (pos < outLen) out[pos] = '\0';
}

static void initSlot(uint8_t i) {
  readers[i]->PCD_Init(); // soft reset karena RST = UNUSED_PIN
  uint8_t v = readers[i]->PCD_ReadRegister(MFRC522::VersionReg);
  readerOk[i] = (v != 0x00 && v != 0xFF);
  calibVersion[i] = v;
  readers[i]->PCD_AntennaOff();
}

static void setupRfid() {
  // Semua SS HIGH sebelum apa pun.
  for (uint8_t i = 0; i < SLOT_COUNT; i++) {
    pinMode(SLOTS[i].ss_pin, OUTPUT);
    digitalWrite(SLOTS[i].ss_pin, HIGH);
  }
  SPI.begin(PIN_SCK, PIN_MISO, PIN_MOSI, -1);

  // Hard reset bersama satu kali.
  pinMode(PIN_RST, OUTPUT);
  digitalWrite(PIN_RST, LOW);
  delay(10);
  digitalWrite(PIN_RST, HIGH);
  delay(50);

  for (uint8_t i = 0; i < SLOT_COUNT; i++) {
    readers[i] = new MFRC522(SLOTS[i].ss_pin, MFRC522::UNUSED_PIN);
    initSlot(i);
    Serial.printf("[RFID] Slot %u (%s) SS=GPIO%u versi chip=0x%02X %s\n", SLOTS[i].slot_id,
                  SLOTS[i].slot_name, SLOTS[i].ss_pin, calibVersion[i],
                  readerOk[i] ? "OK" : "TIDAK TERDETEKSI (cek kabel/daya)");
    feedWatchdog();
  }
}

// Baca satu kartu pada slot i. true bila UID terbaca.
static bool readUid(uint8_t i, char *out, size_t outLen) {
  MFRC522 &r = *readers[i];
  bool ok = false;
  r.PCD_AntennaOn();
  if (ANTENNA_SETTLE_MS) delay(ANTENNA_SETTLE_MS);

  byte atqa[2];
  byte atqaSize = sizeof(atqa);
  MFRC522::StatusCode st = r.PICC_WakeupA(atqa, &atqaSize); // bangunkan kartu IDLE maupun HALT
  if (st == MFRC522::STATUS_OK || st == MFRC522::STATUS_COLLISION) {
    if (r.PICC_ReadCardSerial()) {
      formatUid(r.uid, out, outLen);
      ok = out[0] != '\0';
      r.PICC_HaltA();
    }
  }
  r.PCD_AntennaOff();
  return ok;
}

static void printSlotBlock(uint8_t i, const char *uid, const char *statusStr) {
  const SlotConfig &c = SLOTS[i];
  Serial.printf("[SLOT %u]\n", c.slot_id);
  Serial.printf("NAME: %s\n", c.slot_name);
  Serial.printf("UID: %s\n", (uid && uid[0]) ? uid : "-");
  Serial.printf("EXPECTED: %s\n", c.expected_uid);
  Serial.printf("HOUSE: %s\n", c.nama_rumah);
  Serial.printf("STATUS: %s\n\n", statusStr);
}

static void commitCard(uint8_t i, const char *uid) {
  SlotRuntime &r = runtime[i];
  strlcpy(r.confirmedUid, uid, sizeof(r.confirmedUid));
  r.status = (strcasecmp(uid, SLOTS[i].expected_uid) == 0) ? SlotStatus::Correct : SlotStatus::Wrong;
  r.candidateUid[0] = '\0';
  r.candidateHits = 0;
  r.misses = 0;
  r.lastChangeEpoch = nowEpoch();
  printSlotBlock(i, uid, r.status == SlotStatus::Correct ? "CORRECT" : "WRONG");
  publishScanEvent(i);
  snapshotDirty = true;
}

static void commitRemoved(uint8_t i) {
  SlotRuntime &r = runtime[i];
  r.status = SlotStatus::Empty;
  r.confirmedUid[0] = '\0';
  r.candidateUid[0] = '\0';
  r.candidateHits = 0;
  r.misses = 0;
  r.lastChangeEpoch = nowEpoch();
  printSlotBlock(i, nullptr, "EMPTY (card removed)");
  publishScanEvent(i);
  snapshotDirty = true;
}

static void pollSlot(uint8_t i) {
  SlotRuntime &r = runtime[i];
  char uid[UID_STR_LEN];
  uid[0] = '\0';
  bool got = false;
  uint32_t now = millis();

  if (readerOk[i]) {
    got = readUid(i, uid, sizeof(uid));
  } else if ((uint32_t)(now - readerRecheckMs[i]) >= READER_RECHECK_MS) {
    readerRecheckMs[i] = now;
    initSlot(i);
    if (readerOk[i]) Serial.printf("[RFID] Slot %u pulih\n", SLOTS[i].slot_id);
  }

  if (got) {
    r.lastSeenMs = now;
    r.misses = 0;

    if (scanMode && (uint32_t)(now - r.lastRawLogMs) >= 1000) {
      r.lastRawLogMs = now;
      bool match = strcasecmp(uid, SLOTS[i].expected_uid) == 0;
      printSlotBlock(i, uid, match ? "CORRECT (raw read)" : "WRONG (raw read)");
    }

    if (strcmp(uid, r.confirmedUid) == 0) { // kartu diam: tidak ada event
      r.candidateHits = 0;
      r.candidateUid[0] = '\0';
      return;
    }
    if (strcmp(uid, r.candidateUid) == 0) {
      if (r.candidateHits < 255) r.candidateHits++;
    } else {
      strlcpy(r.candidateUid, uid, sizeof(r.candidateUid));
      r.candidateHits = 1;
    }
    if (r.candidateHits >= CONFIRM_HITS) commitCard(i, uid);
  } else {
    r.candidateHits = 0;
    r.candidateUid[0] = '\0';
    if (r.status != SlotStatus::Empty) {
      if (r.misses < 255) r.misses++;
      if (r.misses >= REMOVE_MISSES && (uint32_t)(now - r.lastSeenMs) >= REMOVE_MIN_MS) {
        commitRemoved(i);
      }
    }
  }
}

static void pollRfid() {
  uint32_t now = millis();
  if ((uint32_t)(now - lastPollMs) < POLL_GAP_MS) return;
  pollSlot(pollCursor);
  pollCursor = (pollCursor + 1) % SLOT_COUNT;
  lastPollMs = millis();
}

static void resetBoard() {
  for (uint8_t i = 0; i < SLOT_COUNT; i++) {
    runtime[i] = SlotRuntime();
  }
  snapshotDirty = true;
  Serial.println(F("[BOARD] status semua slot direset (kartu yang masih menempel akan terbaca ulang)"));
}

static void runCalibration() {
  Serial.println(F("[CALIBRATE] mulai self-test seluruh reader..."));
  for (uint8_t i = 0; i < SLOT_COUNT; i++) {
    feedWatchdog();
    uint8_t v = readers[i]->PCD_ReadRegister(MFRC522::VersionReg);
    bool valid = (v != 0x00 && v != 0xFF);
    bool st = false;
    if (valid) st = readers[i]->PCD_PerformSelfTest();
    initSlot(i); // wajib setelah self-test
    calibSelfTest[i] = st;
    Serial.printf("[CALIBRATE] Slot %u versi=0x%02X self-test=%s reader=%s\n", SLOTS[i].slot_id,
                  calibVersion[i], st ? "LULUS" : "GAGAL/TIDAK ADA", readerOk[i] ? "OK" : "MATI");
  }
  Serial.println(F("[CALIBRATE] selesai. (Chip klon RC522 sering gagal self-test tetapi tetap berfungsi.)"));
}

// ============================================================================
// COMMAND
// ============================================================================
static bool enqueueCommand(const char *cmd, bool hasEnabled, bool enabled, const char *rid) {
  if (cmdCount >= 4) return false;
  PendingCmd &c = cmdQueue[cmdTail];
  strlcpy(c.command, cmd, sizeof(c.command));
  c.hasEnabled = hasEnabled;
  c.enabled = enabled;
  strlcpy(c.requestId, rid ? rid : "", sizeof(c.requestId));
  cmdTail = (cmdTail + 1) % 4;
  cmdCount++;
  return true;
}

static bool seenRequestId(const char *rid) {
  for (uint8_t i = 0; i < 8; i++) {
    if (seenIds[i][0] && strcmp(seenIds[i], rid) == 0) return true;
  }
  strlcpy(seenIds[seenIdx], rid, sizeof(seenIds[seenIdx]));
  seenIdx = (seenIdx + 1) % 8;
  return false;
}

static void onMqttMessage(char *topic, byte *payload, unsigned int length) {
  if (strcmp(topic, TOPIC_COMMAND) != 0) return;
  if ((uint32_t)(millis() - subscribedAtMs) < COMMAND_GRACE_MS) {
    Serial.println(F("[CMD] diabaikan (jendela retained setelah subscribe)"));
    return;
  }
  JsonDocument doc;
  DeserializationError err = deserializeJson(doc, payload, length);
  if (err) {
    Serial.printf("[CMD] JSON tidak valid: %s\n", err.c_str());
    return;
  }
  const char *cmd = doc["command"] | "";
  if (!cmd[0]) {
    Serial.println(F("[CMD] tanpa field command"));
    return;
  }
  const char *rid = doc["request_id"] | "";
  if (rid[0] && seenRequestId(rid)) {
    Serial.printf("[CMD] request_id %s sudah diproses, diabaikan\n", rid);
    return;
  }
  bool hasEnabled = doc["enabled"].is<bool>();
  bool enabled = doc["enabled"] | false;
  if (!enqueueCommand(cmd, hasEnabled, enabled, rid)) {
    Serial.println(F("[CMD] antrian penuh, command dibuang"));
  }
}

static void processCommands() {
  while (cmdCount > 0) {
    PendingCmd c = cmdQueue[cmdHead];
    cmdHead = (cmdHead + 1) % 4;
    cmdCount--;
    Serial.printf("[CMD] %s (request_id=%s)\n", c.command, c.requestId[0] ? c.requestId : "-");

    if (strcmp(c.command, "reset") == 0) {
      resetBoard();
      publishSnapshot();
      snapshotDirty = false;
      sendAck(c, true, "board direset", false);
    } else if (strcmp(c.command, "sync") == 0) {
      bool ok = publishSnapshot();
      if (ok) snapshotDirty = false;
      sendAck(c, ok, ok ? "snapshot dikirim" : "snapshot gagal", false);
    } else if (strcmp(c.command, "scan_mode") == 0) {
      if (!c.hasEnabled) {
        sendAck(c, false, "field enabled wajib", false);
      } else {
        scanMode = c.enabled;
        Serial.printf("[SCAN_MODE] %s\n", scanMode ? "ON" : "OFF");
        sendAck(c, true, scanMode ? "scan mode aktif" : "scan mode nonaktif", false);
      }
    } else if (strcmp(c.command, "calibrate") == 0) {
      if (c.hasEnabled && !c.enabled) {
        sendAck(c, true, "kalibrasi dinonaktifkan", false);
      } else {
        runCalibration();
        sendAck(c, true, "kalibrasi selesai", true);
      }
    } else {
      sendAck(c, false, "command tidak dikenal", false);
    }
    feedWatchdog();
  }
}

// ============================================================================
// SERIAL
// ============================================================================
static void printStatus() {
  Serial.println(F("---- STATUS ----"));
  Serial.printf("WiFi: %s  IP: %s\n", WiFi.status() == WL_CONNECTED ? "terhubung" : "putus",
                WiFi.localIP().toString().c_str());
  Serial.printf("MQTT: %s  SCAN_MODE: %s\n", mqtt.connected() ? "terhubung" : "putus", scanMode ? "ON" : "OFF");
  for (uint8_t i = 0; i < SLOT_COUNT; i++) {
    Serial.printf("Slot %u %-8s %-8s uid=%s reader=%s\n", SLOTS[i].slot_id, SLOTS[i].slot_name,
                  statusText(runtime[i].status), runtime[i].confirmedUid[0] ? runtime[i].confirmedUid : "-",
                  readerOk[i] ? "OK" : "MATI");
  }
  Serial.println(F("----------------"));
}

static void execSerial(const char *line) {
  if (strcmp(line, "scan on") == 0) {
    scanMode = true;
    Serial.println(F("[SCAN_MODE] ON"));
  } else if (strcmp(line, "scan off") == 0) {
    scanMode = false;
    Serial.println(F("[SCAN_MODE] OFF"));
  } else if (strcmp(line, "scan") == 0) {
    scanMode = !scanMode;
    Serial.printf("[SCAN_MODE] %s\n", scanMode ? "ON" : "OFF");
  } else if (strcmp(line, "status") == 0) {
    printStatus();
  } else if (strcmp(line, "sync") == 0) {
    enqueueCommand("sync", false, false, "");
  } else if (strcmp(line, "reset") == 0) {
    enqueueCommand("reset", false, false, "");
  } else if (strcmp(line, "calibrate") == 0) {
    enqueueCommand("calibrate", true, true, "");
  } else {
    Serial.println(F("Perintah: scan on | scan off | scan | status | sync | reset | calibrate"));
  }
}

static void handleSerial() {
  while (Serial.available()) {
    char ch = (char)Serial.read();
    if (ch == '\r') continue;
    if (ch == '\n') {
      serialBuf[serialLen] = '\0';
      if (serialLen) execSerial(serialBuf);
      serialLen = 0;
    } else if (serialLen < sizeof(serialBuf) - 1) {
      serialBuf[serialLen++] = (char)tolower((unsigned char)ch);
    }
  }
}

// ============================================================================
// WIFI & MQTT (non-blocking dengan backoff)
// ============================================================================
static void maintainWiFi() {
  if (WiFi.status() == WL_CONNECTED) {
    if (!wifiWasConnected) {
      wifiWasConnected = true;
      wifiBackoffMs = WIFI_BACKOFF_MIN_MS;
      Serial.printf("[WIFI] terhubung, IP %s\n", WiFi.localIP().toString().c_str());
    }
    return;
  }
  if (wifiWasConnected) {
    wifiWasConnected = false;
    Serial.println(F("[WIFI] terputus"));
  }
  if ((int32_t)(millis() - wifiNextAttemptMs) < 0) return;
  Serial.printf("[WIFI] mencoba menyambung ke %s (backoff %lu ms)\n", WIFI_SSID, (unsigned long)wifiBackoffMs);
  WiFi.disconnect();
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  wifiNextAttemptMs = millis() + wifiBackoffMs;
  wifiBackoffMs = min(wifiBackoffMs * 2, WIFI_BACKOFF_MAX_MS);
}

static void onMqttConnected() {
  Serial.println(F("[MQTT] terhubung"));
  publishStatusOnline();
  publishSnapshot();
  snapshotDirty = false;
  mqtt.subscribe(TOPIC_COMMAND, 1);
  subscribedAtMs = millis();
  lastHeartbeatMs = millis();
}

static void maintainMqtt() {
  if (WiFi.status() != WL_CONNECTED) return;
  if (mqtt.connected()) {
    mqtt.loop();
    return;
  }
  if ((int32_t)(millis() - mqttNextAttemptMs) < 0) return;

  char clientId[48];
  uint64_t mac = ESP.getEfuseMac();
  snprintf(clientId, sizeof(clientId), "%s-%06lX", DEVICE_ID, (unsigned long)(mac >> 24) & 0xFFFFFF);

  JsonDocument will;
  will["device_id"] = DEVICE_ID;
  will["status"] = "offline";
  will["timestamp"] = nowEpoch();
  char willBuf[160];
  serializeJson(will, willBuf, sizeof(willBuf));

  Serial.printf("[MQTT] menyambung ke %s:%u ...\n", MQTT_HOST, MQTT_PORT);
  bool ok;
  if (MQTT_USERNAME[0]) {
    ok = mqtt.connect(clientId, MQTT_USERNAME, MQTT_PASSWORD, TOPIC_STATUS, 1, true, willBuf);
  } else {
    ok = mqtt.connect(clientId, TOPIC_STATUS, 1, true, willBuf);
  }
  if (ok) {
    mqttBackoffMs = MQTT_BACKOFF_MIN_MS;
    onMqttConnected();
  } else {
    Serial.printf("[MQTT] gagal, rc=%d, coba lagi %lu ms\n", mqtt.state(), (unsigned long)mqttBackoffMs);
    mqttNextAttemptMs = millis() + mqttBackoffMs;
    mqttBackoffMs = min(mqttBackoffMs * 2, MQTT_BACKOFF_MAX_MS);
  }
}

static void flushSnapshotAndHeartbeat() {
  if (!mqtt.connected()) return;
  if (snapshotDirty) {
    if (publishSnapshot()) snapshotDirty = false;
  }
  if ((uint32_t)(millis() - lastHeartbeatMs) >= HEARTBEAT_MS) {
    lastHeartbeatMs = millis();
    publishStatusOnline();
  }
}

// ============================================================================
// SETUP & LOOP
// ============================================================================
void setup() {
  Serial.begin(115200);
  delay(200);
  Serial.println();
  Serial.println(F("=== DIORAMA RUMAH ADAT - ESP32 ==="));
  Serial.println(F("Ketik 'help' di Serial Monitor untuk daftar perintah."));

  setupWatchdog();
  buildTopics();
  setupRfid();

  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);
  WiFi.setHostname(DEVICE_ID);
  configTime(0, 0, "pool.ntp.org", "time.nist.gov");

#if MQTT_USE_TLS
#ifdef MQTT_CA_CERT
  netClient.setCACert(MQTT_CA_CERT);
#else
  netClient.setInsecure(); // hanya untuk uji coba; isi MQTT_CA_CERT untuk produksi
#endif
#endif

  mqtt.setServer(MQTT_HOST, MQTT_PORT);
  mqtt.setBufferSize(2048);
  mqtt.setKeepAlive(30);
  mqtt.setSocketTimeout(5);
  mqtt.setCallback(onMqttMessage);
}

void loop() {
  feedWatchdog();
  handleSerial();
  maintainWiFi();
  maintainMqtt();
  pollRfid();
  processCommands();
  flushSnapshotAndHeartbeat();
}
