// TillYes Home Guardian — Phase 2, Lesson 1: Wi-Fi Station + RSSI + NTP Sync
// Hardware: YD-ESP32-S3 (ESP32-S3-N16R8, IN-OUT bridged)
// Also samples MIC_AO on GPIO 10 (ADC1_CH9) while Wi-Fi is active to prove zero ADC/Wi-Fi conflict.

#include <WiFi.h>
#include <time.h>

#if __has_include("secrets.h")
  #include "secrets.h"
#else
  #error "Missing secrets.h! Copy secrets.h.example to secrets.h and enter your 2.4 GHz Wi-Fi credentials."
#endif

#ifndef BUILD_GIT_SHA
#define BUILD_GIT_SHA "untagged"
#endif

constexpr char FW_NAME[]     = "06_wifi_ntp";
constexpr char FW_VERSION[]  = "0.1.0";
constexpr char TARGET_FQBN[] = "esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default";

constexpr uint32_t SERIAL_BAUD          = 115200;
constexpr uint8_t  MIC_AO_PIN           = 10;       // ADC1_CH9 — 100% Wi-Fi safe
constexpr unsigned long REPORT_MS       = 2000UL;   // Emit status JSON every 2 s
constexpr unsigned long RECONNECT_MS    = 10000UL;  // Retry Wi-Fi every 10 s if disconnected

// NTP configuration: store & emit UTC (offset = 0) so downstream pipelines stay timezone-clean.
constexpr long GMT_OFFSET_SEC      = 0;
constexpr int  DAYLIGHT_OFFSET_SEC = 0;
constexpr char NTP_SERVER_1[]      = "pool.ntp.org";
constexpr char NTP_SERVER_2[]      = "time.google.com";
constexpr time_t MIN_VALID_EPOCH   = 1700000000L;   // Nov 2023 sanity floor for NTP sync check

unsigned long lastReportMs    = 0;
unsigned long lastReconnectMs = 0;
unsigned long wifiConnects    = 0;
unsigned long wifiDrops       = 0;
unsigned long sequenceId      = 0;
bool wasConnected             = false;
bool ntpConfigured            = false;

void printBootBanner() {
  Serial.println();
  Serial.println("========================================");
  Serial.println("TillYes Home Guardian — Boot Provenance");
  Serial.printf("FW_NAME:     %s\n", FW_NAME);
  Serial.printf("FW_VERSION:  %s\n", FW_VERSION);
  Serial.printf("GIT_SHA:     %s\n", BUILD_GIT_SHA);
  Serial.printf("BUILT:       %s %s\n", __DATE__, __TIME__);
  Serial.printf("FQBN:        %s\n", TARGET_FQBN);
  Serial.printf("MAC_ADDR:    %s\n", WiFi.macAddress().c_str());
  Serial.printf("PINS:        MIC_AO=GPIO %u (ADC1_CH9)\n", MIC_AO_PIN);
  Serial.printf("FREE_HEAP:   %u bytes\n", ESP.getFreeHeap());
  Serial.println("========================================");
}

void startWifiAttempt(unsigned long nowMs) {
  lastReconnectMs = nowMs;
  Serial.printf("[t=%lu ms] [WIFI] Connecting to SSID=\"%s\"...\n", nowMs, WIFI_SSID);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
}

void setup() {
  Serial.begin(SERIAL_BAUD);
  delay(1000);

  analogReadResolution(12);

  // Station mode only (client connecting to your router, not broadcasting its own AP)
  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);

  printBootBanner();
  startWifiAttempt(millis());
}

void loop() {
  const unsigned long nowMs = millis();
  const bool connected = (WiFi.status() == WL_CONNECTED);

  // 1. Track Wi-Fi state transitions without blocking sensor sampling
  if (connected && !wasConnected) {
    wasConnected = true;
    wifiConnects++;
    Serial.printf(
      "[t=%lu ms] [WIFI] CONNECTED | ip=%s | rssi=%d dBm | connects=%lu\n",
      nowMs, WiFi.localIP().toString().c_str(), WiFi.RSSI(), wifiConnects
    );
    if (!ntpConfigured) {
      configTime(GMT_OFFSET_SEC, DAYLIGHT_OFFSET_SEC, NTP_SERVER_1, NTP_SERVER_2);
      ntpConfigured = true;
      Serial.printf("[t=%lu ms] [NTP] Requested UTC sync from %s / %s\n",
                    nowMs, NTP_SERVER_1, NTP_SERVER_2);
    }
  } else if (!connected && wasConnected) {
    wasConnected = false;
    wifiDrops++;
    Serial.printf("[t=%lu ms] [WIFI] DISCONNECTED | drops=%lu\n", nowMs, wifiDrops);
  }

  // 2. Non-blocking reconnect attempt if still disconnected
  if (!connected && (nowMs - lastReconnectMs >= RECONNECT_MS)) {
    startWifiAttempt(nowMs);
  }

  // 3. Periodic 0.5 Hz telemetry report (JSON line)
  if (nowMs - lastReportMs >= REPORT_MS) {
    lastReportMs = nowMs;
    sequenceId++;

    // Read UTC wall clock from ESP32 internal RTC (synced via NTP)
    time_t epochNow = time(nullptr);
    bool ntpSynced = (epochNow >= MIN_VALID_EPOCH);

    char isoBuf[32] = "null";
    if (ntpSynced) {
      struct tm utcTm;
      gmtime_r(&epochNow, &utcTm);
      snprintf(isoBuf, sizeof(isoBuf), "\"%04d-%02d-%02dT%02d:%02d:%02dZ\"",
               utcTm.tm_year + 1900, utcTm.tm_mon + 1, utcTm.tm_mday,
               utcTm.tm_hour, utcTm.tm_min, utcTm.tm_sec);
    }

    // Read ADC1_CH9 (GPIO 10) while Wi-Fi radio is running
    int micRaw = analogRead(MIC_AO_PIN);

    char ipStr[24] = "0.0.0.0";
    int rssi = 0;
    if (connected) {
      snprintf(ipStr, sizeof(ipStr), "%s", WiFi.localIP().toString().c_str());
      rssi = WiFi.RSSI();
    }

    Serial.printf(
      "{\"schema_version\":\"1.0\",\"msg_type\":\"net_diag\",\"sequence_id\":%lu,"
      "\"uptime_ms\":%lu,\"wifi_connected\":%s,\"ip\":\"%s\",\"rssi_dbm\":%d,"
      "\"ntp_synced\":%s,\"utc_iso8601\":%s,\"epoch_s\":%ld,"
      "\"mic_adc1_raw\":%d,\"free_heap\":%u}\n",
      sequenceId,
      nowMs,
      connected ? "true" : "false",
      ipStr,
      rssi,
      ntpSynced ? "true" : "false",
      isoBuf,
      (long)epochNow,
      micRaw,
      ESP.getFreeHeap()
    );
  }
}
