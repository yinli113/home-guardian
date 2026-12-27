// TillYes Home Guardian — Experimental Wi-Fi CSI Probe (ESP32-S3 N16R8)
// Captures real IEEE 802.11 LLTF Channel State Information (52 OFDM subcarriers)
// from router frames (driven by a gentle 30 Hz UDP probe from the Mac) and streams
// AGC-normalized subcarrier amplitudes alongside RSSI and PIR (GPIO 4) over Serial.

#include <WiFi.h>
#include <WiFiUdp.h>
#include <esp_wifi.h>
#include <math.h>
#include <string.h>

#if __has_include("secrets.h")
  #include "secrets.h"
#else
  #error "Missing secrets.h! Copy secrets.h.example to secrets.h and enter your 2.4 GHz Wi-Fi credentials."
#endif

#ifndef BUILD_GIT_SHA
#define BUILD_GIT_SHA "untagged"
#endif

constexpr char FW_NAME[]     = "08_wifi_csi_probe";
constexpr char FW_VERSION[]  = "0.1.0";
constexpr char TARGET_FQBN[] = "esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default";

constexpr uint32_t SERIAL_BAUD       = 115200;
constexpr uint16_t UDP_PROBE_PORT    = 3333;
constexpr int      PIR_PIN           = 4;       // Compare PIR motion side-by-side with Wi-Fi CSI
constexpr unsigned long EMIT_MIN_MS  = 50UL;    // Cap Serial JSON output at ~20 Hz (safe for 115200 baud)
constexpr unsigned long WIFI_RETRY_MS = 10000UL;

// --- Lock-free / Spinlock-guarded CSI Ring Buffer ---
struct CsiFrame {
  uint32_t ts_ms;
  int8_t   rssi;
  int8_t   noise_floor;
  uint8_t  channel;
  uint8_t  first_word_invalid;
  uint16_t len;
  int8_t   buf[128];
};

constexpr int RING_SIZE = 8;
CsiFrame csiRing[RING_SIZE];
volatile int ringHead = 0;
volatile int ringTail = 0;
volatile uint32_t csiTotalRx   = 0;
volatile uint32_t csiMatchedRx = 0;
volatile uint32_t csiDropped   = 0;

uint8_t routerBssid[6] = {0};
volatile bool hasRouterBssid = false;
portMUX_TYPE csiMux = portMUX_INITIALIZER_UNLOCKED;

WiFiUDP udp;
bool csiEnabled        = false;
bool wasWifiConnected  = false;
unsigned long lastRetryMs = 0;
unsigned long lastEmitMs  = 0;
unsigned long seqId       = 0;

// Wi-Fi driver RX callback: keep ultra-short! Filter by router BSSID and copy raw LLTF bytes.
void onCsiRx(void *ctx, wifi_csi_info_t *info) {
  (void)ctx;
  if (!info || !info->buf || info->len < 128) return;
  csiTotalRx++;

  if (!hasRouterBssid) return;
  if (memcmp(info->mac, routerBssid, 6) != 0) return;
  csiMatchedRx++;

  portENTER_CRITICAL_ISR(&csiMux);
  int nextHead = (ringHead + 1) % RING_SIZE;
  if (nextHead == ringTail) {
    csiDropped++;
  } else {
    CsiFrame &slot = csiRing[ringHead];
    slot.ts_ms              = millis();
    slot.rssi               = info->rx_ctrl.rssi;
    slot.noise_floor        = info->rx_ctrl.noise_floor;
    slot.channel            = info->rx_ctrl.channel;
    slot.first_word_invalid = info->first_word_invalid ? 1 : 0;
    slot.len                = 128;
    memcpy(slot.buf, info->buf, 128);
    ringHead = nextHead;
  }
  portEXIT_CRITICAL_ISR(&csiMux);
}

void enableCsiCapture() {
  if (csiEnabled) return;

  wifi_csi_config_t cfg = {};
  cfg.lltf_en           = true;   // 64 complex LLTF subcarriers (128 bytes) — consistent across 11g/11n
  cfg.htltf_en          = false;
  cfg.stbc_htltf2_en    = false;
  cfg.ltf_merge_en      = false;
  cfg.channel_filter_en = false;  // Keep adjacent subcarriers independent
  cfg.manu_scale        = false;
  cfg.shift             = 0;
  cfg.dump_ack_en       = false;

  esp_err_t e1 = esp_wifi_set_csi_config(&cfg);
  esp_err_t e2 = esp_wifi_set_csi_rx_cb(onCsiRx, nullptr);
  esp_err_t e3 = esp_wifi_set_csi(true);

  if (e1 == ESP_OK && e2 == ESP_OK && e3 == ESP_OK) {
    csiEnabled = true;
    Serial.println("[CSI] ENABLED (LLTF 128B, channel_filter=off, filtered to router BSSID)");
  } else {
    Serial.printf("[CSI] ERROR enabling CSI: cfg=%d cb=%d en=%d\n", e1, e2, e3);
  }
}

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
  Serial.printf("PINS:        PIR=GPIO %d (side-by-side comparison)\n", PIR_PIN);
  Serial.printf("UDP_PROBE:   port %u\n", UDP_PROBE_PORT);
  Serial.printf("FREE_HEAP:   %u bytes\n", ESP.getFreeHeap());
  Serial.println("========================================");
}

void setup() {
  Serial.begin(SERIAL_BAUD);
  delay(1000);
  pinMode(PIR_PIN, INPUT);

  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);
  // Critical for steady CSI frame reception: disable Wi-Fi modem sleep
  esp_wifi_set_ps(WIFI_PS_NONE);

  printBootBanner();
  lastRetryMs = millis();
  Serial.printf("[t=%lu ms] [WIFI] Connecting to SSID=\"%s\"...\n", lastRetryMs, WIFI_SSID);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
}

void emitCsiFrame(const CsiFrame &f) {
  // Extract 52 active IEEE 802.11 LLTF subcarriers in physical frequency order:
  //   indices 38..63 => subcarriers -26..-1 (26 bins)
  //   indices  1..26 => subcarriers  +1..+26 (26 bins)
  // (Skip index 0 = DC null, indices 27..37 = guard band nulls.)
  // If first_word_invalid is set, index 1 (bytes 2..3) is invalid -> mirror index 2.
  float rawAmp[52];
  float sumAmp = 0.0f;

  int outIdx = 0;
  for (int sc = 38; sc <= 63; sc++) {
    float im = (float)f.buf[2 * sc];
    float re = (float)f.buf[2 * sc + 1];
    float a  = sqrtf(re * re + im * im);
    rawAmp[outIdx++] = a;
    sumAmp += a;
  }
  for (int sc = 1; sc <= 26; sc++) {
    int useSc = (sc == 1 && f.first_word_invalid) ? 2 : sc;
    float im  = (float)f.buf[2 * useSc];
    float re  = (float)f.buf[2 * useSc + 1];
    float a   = sqrtf(re * re + im * im);
    rawAmp[outIdx++] = a;
    sumAmp += a;
  }

  float meanAmp = (sumAmp > 1e-3f) ? (sumAmp / 52.0f) : 1.0f;
  seqId++;

  // Emit AGC-normalized amplitudes scaled by 100 (100 = mean across 52 subcarriers)
  char jsonBuf[512];
  int pos = snprintf(
    jsonBuf, sizeof(jsonBuf),
    "{\"msg_type\":\"csi\",\"seq\":%lu,\"uptime_ms\":%lu,\"ip\":\"%s\","
    "\"ch\":%u,\"rssi\":%d,\"nf\":%d,\"fwi\":%u,\"mean_amp\":%.1f,"
    "\"pir\":%s,\"rx_ok\":%lu,\"amp\":[",
    seqId,
    (unsigned long)f.ts_ms,
    WiFi.localIP().toString().c_str(),
    f.channel,
    (int)f.rssi,
    (int)f.noise_floor,
    f.first_word_invalid,
    meanAmp,
    digitalRead(PIR_PIN) == HIGH ? "true" : "false",
    (unsigned long)csiMatchedRx
  );

  for (int i = 0; i < 52 && pos < (int)sizeof(jsonBuf) - 10; i++) {
    int normInt = (int)lroundf((rawAmp[i] / meanAmp) * 100.0f);
    pos += snprintf(jsonBuf + pos, sizeof(jsonBuf) - pos, "%s%d", (i == 0 ? "" : ","), normInt);
  }
  snprintf(jsonBuf + pos, sizeof(jsonBuf) - pos, "]}");
  Serial.println(jsonBuf);
}

void loop() {
  const unsigned long nowMs = millis();
  const bool connected = (WiFi.status() == WL_CONNECTED);

  if (connected && !wasWifiConnected) {
    wasWifiConnected = true;
    const uint8_t *bssid = WiFi.BSSID();
    if (bssid) {
      memcpy(routerBssid, bssid, 6);
      hasRouterBssid = true;
    }
    udp.begin(UDP_PROBE_PORT);
    Serial.printf(
      "[t=%lu ms] [WIFI] CONNECTED | ip=%s | rssi=%d dBm | ch=%d | bssid=%02X:%02X:%02X:%02X:%02X:%02X\n",
      nowMs, WiFi.localIP().toString().c_str(), WiFi.RSSI(), WiFi.channel(),
      routerBssid[0], routerBssid[1], routerBssid[2], routerBssid[3], routerBssid[4], routerBssid[5]
    );
    enableCsiCapture();
  } else if (!connected && wasWifiConnected) {
    wasWifiConnected = false;
    hasRouterBssid   = false;
    Serial.printf("[t=%lu ms] [WIFI] DISCONNECTED\n", nowMs);
  }

  if (!connected && (nowMs - lastRetryMs >= WIFI_RETRY_MS)) {
    lastRetryMs = nowMs;
    Serial.printf("[t=%lu ms] [WIFI] Connecting to SSID=\"%s\"...\n", nowMs, WIFI_SSID);
    WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
  }

  // Drain incoming UDP probe packets cleanly so lwIP rx buffers never fill up
  if (connected) {
    int pktSize = udp.parsePacket();
    if (pktSize > 0) {
      uint8_t sink[32];
      udp.read(sink, sizeof(sink));
    }
  }

  // Pop newest CSI frame from ring buffer (rate-limited to ~20 Hz for clean 115200 Serial)
  CsiFrame frame;
  bool gotFrame = false;
  portENTER_CRITICAL(&csiMux);
  if (ringTail != ringHead) {
    // Jump to latest frame if ring filled ahead of serial emit cadence
    int latestIdx = (ringHead - 1 + RING_SIZE) % RING_SIZE;
    frame = csiRing[latestIdx];
    ringTail = ringHead;
    gotFrame = true;
  }
  portEXIT_CRITICAL(&csiMux);

  if (gotFrame && (nowMs - lastEmitMs >= EMIT_MIN_MS)) {
    lastEmitMs = nowMs;
    emitCsiFrame(frame);
  }
}
