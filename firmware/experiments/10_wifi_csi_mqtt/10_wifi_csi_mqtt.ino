// TillYes Home Guardian — Phase 5: Wireless Multi-Node Wi-Fi CSI over MQTT
// Hardware: Unified firmware for Adafruit Feather ESP32 V2 (ESP32-PICO-V3-02, csi02)
//           AND YD-ESP32-S3 N16R8 (ESP32-S3, csi01) — bare USB-powered RF nodes (no external pins).
// Network:  2.4 GHz Wi-Fi (WIFI_PS_NONE) + UTC NTP (ms) + Local Mosquitto MQTT + Retained LWT.
// Sensing:  Captures 52 active IEEE 802.11 LLTF subcarriers filtered to the home router BSSID,
//           performs on-device AGC normalization + adaptive quiet-baseline feature extraction,
//           and publishes lean 4 Hz JSON feature windows to home/<location>/<device_id>/csi.

#include <WiFi.h>
#include <WiFiUdp.h>
#include <PubSubClient.h>
#include <esp_wifi.h>
#include <sys/time.h>
#include <time.h>
#include <math.h>
#include <string.h>

#if __has_include("secrets.h")
  #include "secrets.h"
#else
  #error "Missing secrets.h! Copy secrets.h.example to secrets.h and enter your Wi-Fi & broker IP."
#endif

#define HG_STR_HELPER(...) #__VA_ARGS__
#define HG_STR(...)        HG_STR_HELPER(__VA_ARGS__)

#ifndef BUILD_GIT_SHA
#define BUILD_GIT_SHA untagged
#endif

#ifndef NODE_DEVICE_ID
#define NODE_DEVICE_ID csi01
#endif

#ifndef NODE_LOCATION
#define NODE_LOCATION bedroom
#endif

#ifndef TARGET_FQBN
#define TARGET_FQBN esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default
#endif

constexpr char FW_NAME[]        = "10_wifi_csi_mqtt";
constexpr char FW_VERSION[]     = "0.1.0";
constexpr char GIT_SHA_STR[]    = HG_STR(BUILD_GIT_SHA);
constexpr char FQBN_STR[]       = HG_STR(TARGET_FQBN);
constexpr char DEVICE_ID[]      = HG_STR(NODE_DEVICE_ID);
constexpr char LOCATION[]       = HG_STR(NODE_LOCATION);
constexpr char MQTT_CLIENT_ID[] = "tillyes-" HG_STR(NODE_LOCATION) "-" HG_STR(NODE_DEVICE_ID);
constexpr char TOPIC_CSI[]      = "home/" HG_STR(NODE_LOCATION) "/" HG_STR(NODE_DEVICE_ID) "/csi";
constexpr char TOPIC_STATUS[]   = "home/" HG_STR(NODE_LOCATION) "/" HG_STR(NODE_DEVICE_ID) "/status";
constexpr char LWT_PAYLOAD[]    = "{\"device_id\":\"" HG_STR(NODE_DEVICE_ID) "\",\"location\":\"" HG_STR(NODE_LOCATION) "\",\"status\":\"offline\"}";

// --- RF & Timing Constants ---
constexpr uint32_t SERIAL_BAUD            = 115200;
constexpr uint16_t UDP_PROBE_PORT         = 3333;    // Optional LAN UDP probe sink to boost CSI frame rate
constexpr int      NUM_SUBCARRIERS        = 52;      // Active IEEE 802.11 LLTF subcarriers (-26..-1, +1..+26)
constexpr unsigned long PUBLISH_MS        = 250UL;   // 4 Hz lean feature publish cadence
constexpr unsigned long IDLE_HEARTBEAT_MS = 2000UL;  // Emit heartbeat every 2 s if 0 CSI frames arrived
constexpr unsigned long WIFI_RETRY_MS     = 10000UL; // Non-blocking Wi-Fi reconnect cadence
constexpr unsigned long MQTT_RETRY_MS     = 5000UL;  // Non-blocking MQTT reconnect cadence

// Adaptive quiet baseline parameters (only nudges baseline when channel is calm)
constexpr uint32_t BASELINE_WARMUP_FRAMES   = 30UL;
constexpr float    QUIET_ADAPT_INSTANT_MAX  = 0.06f;
constexpr float    QUIET_EMA_ALPHA          = 0.005f;

// --- NTP UTC Settings ---
constexpr char   NTP_SERVER_1[]  = "pool.ntp.org";
constexpr char   NTP_SERVER_2[]  = "time.google.com";
constexpr time_t MIN_VALID_EPOCH = 1700000000L;

// --- Lock-Free / Spinlock-Guarded CSI Ring Buffer (Static SRAM, zero heap churn) ---
struct CsiFrame {
  uint32_t ts_ms;
  int8_t   rssi;
  int8_t   noise_floor;
  uint8_t  channel;
  uint8_t  first_word_invalid;
  int8_t   buf[128];
};

constexpr int RING_SIZE = 16;
CsiFrame csiRing[RING_SIZE];
volatile int      ringHead     = 0;
volatile int      ringTail     = 0;
volatile uint32_t csiTotalRx   = 0;
volatile uint32_t csiMatchedRx = 0;
volatile uint32_t csiShortLen  = 0;
volatile uint32_t csiDropped   = 0;

uint8_t       routerBssid[6] = {0};
volatile bool hasRouterBssid = false;
portMUX_TYPE  csiMux         = portMUX_INITIALIZER_UNLOCKED;

// --- Feature Extraction & 250 ms Publish Bucket ---
float    prevNorm[NUM_SUBCARRIERS]  = {0};
float    quietBase[NUM_SUBCARRIERS] = {0};
bool     hasPrevNorm                = false;
uint32_t baselineFrames             = 0;

struct PublishBucket {
  uint32_t frames;
  uint32_t fwiFrames;
  float    sumInstant;
  float    peakInstant;
  float    sumStatic;
  float    peakStatic;
  float    sumRssi;
  int      minRssi;
  int      maxRssi;
  float    sumNf;
  float    sumMeanAmp;
  uint8_t  lastChannel;
  float    sumNorm[NUM_SUBCARRIERS];
};

PublishBucket bucket = {};

void resetBucket() {
  memset(&bucket, 0, sizeof(bucket));
  bucket.minRssi = 127;
  bucket.maxRssi = -128;
}

void resetCsiSignalState() {
  hasPrevNorm    = false;
  baselineFrames = 0;
  memset(prevNorm, 0, sizeof(prevNorm));
  memset(quietBase, 0, sizeof(quietBase));
  resetBucket();
}

// --- Networking State ---
WiFiClient    wifiClient;
PubSubClient  mqttClient(wifiClient);
WiFiUDP       udp;

bool          csiEnabled         = false;
bool          wasWifiConnected   = false;
bool          ntpConfigured      = false;
bool          publishedNtpOnline = false;
unsigned long lastWifiRetryMs    = 0;
unsigned long lastMqttRetryMs    = 0;
unsigned long lastPublishMs      = 0;
unsigned long sequenceId         = 0;
unsigned long mqttPublished      = 0;
unsigned long mqttDropped        = 0;
uint32_t      lastReportedDrops  = 0;

// Wi-Fi driver RX callback (Core 0): keep ultra-short! Filter by router BSSID and copy raw LLTF bytes.
void onCsiRx(void *ctx, wifi_csi_info_t *info) {
  (void)ctx;
  if (!info || !info->buf) return;
  csiTotalRx++;

  if (info->len < 128) {
    csiShortLen++;
    return;
  }

  if (!hasRouterBssid) return;
  if (memcmp(info->mac, routerBssid, 6) != 0) return;
  csiMatchedRx++;

  portENTER_CRITICAL(&csiMux);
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
    memcpy(slot.buf, info->buf, 128);
    ringHead = nextHead;
  }
  portEXIT_CRITICAL(&csiMux);
}

void enableCsiCapture() {
  if (csiEnabled) return;

  wifi_csi_config_t cfg = {};
  cfg.lltf_en           = true;   // 64 complex LLTF subcarriers (128 bytes) — consistent on ESP32 & ESP32-S3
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

bool formatUtcIsoMs(char *outBuf, size_t outSize, time_t &epochOut) {
  struct timeval tv;
  gettimeofday(&tv, nullptr);
  epochOut = tv.tv_sec;
  if (epochOut < MIN_VALID_EPOCH) {
    snprintf(outBuf, outSize, "null");
    return false;
  }
  struct tm utcTm;
  gmtime_r(&epochOut, &utcTm);
  long ms = tv.tv_usec / 1000L;
  snprintf(
    outBuf, outSize,
    "\"%04d-%02d-%02dT%02d:%02d:%02d.%03ldZ\"",
    utcTm.tm_year + 1900, utcTm.tm_mon + 1, utcTm.tm_mday,
    utcTm.tm_hour, utcTm.tm_min, utcTm.tm_sec, ms
  );
  return true;
}

void publishOnlineStatus() {
  time_t epochNow = 0;
  char isoBuf[36];
  bool ntpSynced = formatUtcIsoMs(isoBuf, sizeof(isoBuf), epochNow);

  char bssidBuf[20];
  snprintf(
    bssidBuf, sizeof(bssidBuf), "%02X:%02X:%02X:%02X:%02X:%02X",
    routerBssid[0], routerBssid[1], routerBssid[2],
    routerBssid[3], routerBssid[4], routerBssid[5]
  );

  char statusBuf[512];
  snprintf(
    statusBuf, sizeof(statusBuf),
    "{\"device_id\":\"%s\",\"location\":\"%s\",\"status\":\"online\",\"role\":\"wifi_csi\","
    "\"fw_name\":\"%s\",\"fw_version\":\"%s\",\"chip\":\"%s\",\"mac\":\"%s\","
    "\"ip\":\"%s\",\"udp_probe_port\":%u,\"channel\":%d,\"bssid\":\"%s\","
    "\"rssi_dbm\":%d,\"ntp_synced\":%s,\"utc_iso8601\":%s}",
    DEVICE_ID, LOCATION,
    FW_NAME, FW_VERSION,
    ESP.getChipModel(),
    WiFi.macAddress().c_str(),
    WiFi.localIP().toString().c_str(),
    UDP_PROBE_PORT,
    WiFi.channel(),
    bssidBuf,
    WiFi.RSSI(),
    ntpSynced ? "true" : "false",
    isoBuf
  );

  // Retained=true so Mac UDP probe helper & DuckDB Bronze/Silver immediately discover this CSI node
  if (mqttClient.publish(TOPIC_STATUS, statusBuf, true)) {
    if (ntpSynced) {
      publishedNtpOnline = true;
    }
    Serial.printf("[MQTT] Published retained status -> %s\n", statusBuf);
  }
}

void serviceNetwork(unsigned long nowMs) {
  const bool wifiConnected = (WiFi.status() == WL_CONNECTED);

  if (wifiConnected && !wasWifiConnected) {
    wasWifiConnected = true;
    const uint8_t *bssid = WiFi.BSSID();
    if (bssid) {
      portENTER_CRITICAL(&csiMux);
      memcpy(routerBssid, bssid, 6);
      hasRouterBssid = true;
      portEXIT_CRITICAL(&csiMux);
    }
    resetCsiSignalState();
    udp.begin(UDP_PROBE_PORT);

    Serial.printf(
      "[t=%lu ms] [WIFI] CONNECTED | ip=%s | rssi=%d dBm | ch=%d | bssid=%02X:%02X:%02X:%02X:%02X:%02X\n",
      nowMs, WiFi.localIP().toString().c_str(), WiFi.RSSI(), WiFi.channel(),
      routerBssid[0], routerBssid[1], routerBssid[2],
      routerBssid[3], routerBssid[4], routerBssid[5]
    );

    if (!ntpConfigured) {
      configTime(0, 0, NTP_SERVER_1, NTP_SERVER_2);
      ntpConfigured = true;
      Serial.printf("[t=%lu ms] [NTP] Requested UTC sync\n", nowMs);
    }
    enableCsiCapture();
  } else if (!wifiConnected && wasWifiConnected) {
    wasWifiConnected   = false;
    hasRouterBssid     = false;
    publishedNtpOnline = false;
    Serial.printf("[t=%lu ms] [WIFI] DISCONNECTED\n", nowMs);
  }

  if (!wifiConnected) {
    if (nowMs - lastWifiRetryMs >= WIFI_RETRY_MS) {
      lastWifiRetryMs = nowMs;
      Serial.printf("[t=%lu ms] [WIFI] Connecting to SSID=\"%s\"...\n", nowMs, WIFI_SSID);
      WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
    }
    return;
  }

  // Drain incoming LAN UDP probe packets so lwIP rx buffers never fill up
  int pktSize = udp.parsePacket();
  while (pktSize > 0) {
    uint8_t sink[32];
    udp.read(sink, sizeof(sink));
    pktSize = udp.parsePacket();
  }

  if (mqttClient.connected()) {
    mqttClient.loop();
    if (!publishedNtpOnline && time(nullptr) >= MIN_VALID_EPOCH) {
      publishOnlineStatus();
    }
    return;
  }

  if (nowMs - lastMqttRetryMs >= MQTT_RETRY_MS) {
    lastMqttRetryMs = nowMs;
    Serial.printf("[t=%lu ms] [MQTT] Connecting to %s:%u as %s...\n",
                  nowMs, MQTT_BROKER_HOST, MQTT_BROKER_PORT, MQTT_CLIENT_ID);

    // Arm Last Will & Testament (QoS 1, retained=true) on TOPIC_STATUS
    bool ok = mqttClient.connect(
      MQTT_CLIENT_ID,
      TOPIC_STATUS,
      1,
      true,
      LWT_PAYLOAD
    );

    if (ok) {
      Serial.printf("[t=%lu ms] [MQTT] CONNECTED (LWT armed on %s)\n", nowMs, TOPIC_STATUS);
      publishOnlineStatus();
    } else {
      Serial.printf("[t=%lu ms] [MQTT] Connect failed, rc=%d (retry in %lu ms)\n",
                    nowMs, mqttClient.state(), MQTT_RETRY_MS);
    }
  }
}

void processCsiFrame(const CsiFrame &f) {
  // Extract 52 active IEEE 802.11 LLTF subcarriers in physical frequency order:
  //   indices 38..63 => subcarriers -26..-1 (26 bins)
  //   indices  1..26 => subcarriers  +1..+26 (26 bins)
  // Skip index 0 (DC null) and indices 27..37 (guard band nulls).
  float rawAmp[NUM_SUBCARRIERS];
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

  float meanAmp = sumAmp / (float)NUM_SUBCARRIERS;
  if (!(meanAmp > 1e-3f) || !isfinite(meanAmp)) {
    return;
  }

  // AGC normalization removes step-gain jumps from the Wi-Fi radio front-end
  float norm[NUM_SUBCARRIERS];
  for (int k = 0; k < NUM_SUBCARRIERS; k++) {
    norm[k] = rawAmp[k] / meanAmp;
  }

  // 1. Frame-to-frame L1 amplitude shift (catches rapid motion / doorway crossings)
  float frameInstant = 0.0f;
  if (hasPrevNorm) {
    float acc = 0.0f;
    for (int k = 0; k < NUM_SUBCARRIERS; k++) {
      acc += fabsf(norm[k] - prevNorm[k]);
    }
    frameInstant = acc / (float)NUM_SUBCARRIERS;
  } else {
    hasPrevNorm = true;
  }
  memcpy(prevNorm, norm, sizeof(norm));

  // 2. Static displacement from slow-adapting quiet-room profile (catches stationary presence)
  float frameStatic = 0.0f;
  if (baselineFrames < BASELINE_WARMUP_FRAMES) {
    baselineFrames++;
    float invN = 1.0f / (float)baselineFrames;
    float acc  = 0.0f;
    for (int k = 0; k < NUM_SUBCARRIERS; k++) {
      quietBase[k] += (norm[k] - quietBase[k]) * invN;
      acc += fabsf(norm[k] - quietBase[k]);
    }
    frameStatic = acc / (float)NUM_SUBCARRIERS;
  } else {
    float acc = 0.0f;
    for (int k = 0; k < NUM_SUBCARRIERS; k++) {
      acc += fabsf(norm[k] - quietBase[k]);
    }
    frameStatic = acc / (float)NUM_SUBCARRIERS;

    // Only adapt quiet baseline during calm air so walking/blocking never erases the baseline
    if (frameInstant < QUIET_ADAPT_INSTANT_MAX) {
      for (int k = 0; k < NUM_SUBCARRIERS; k++) {
        quietBase[k] = (1.0f - QUIET_EMA_ALPHA) * quietBase[k] + QUIET_EMA_ALPHA * norm[k];
      }
    }
  }

  // 3. Accumulate into the current 250 ms publish bucket
  bucket.frames++;
  if (f.first_word_invalid) bucket.fwiFrames++;
  bucket.sumInstant += frameInstant;
  if (frameInstant > bucket.peakInstant) bucket.peakInstant = frameInstant;
  bucket.sumStatic  += frameStatic;
  if (frameStatic > bucket.peakStatic)   bucket.peakStatic  = frameStatic;

  bucket.sumRssi += (float)f.rssi;
  if ((int)f.rssi < bucket.minRssi) bucket.minRssi = (int)f.rssi;
  if ((int)f.rssi > bucket.maxRssi) bucket.maxRssi = (int)f.rssi;
  bucket.sumNf      += (float)f.noise_floor;
  bucket.sumMeanAmp += meanAmp;
  bucket.lastChannel = f.channel;
  for (int k = 0; k < NUM_SUBCARRIERS; k++) {
    bucket.sumNorm[k] += norm[k];
  }
}

void publishBucket(unsigned long nowMs) {
  sequenceId++;

  time_t epochNow = 0;
  char isoBuf[36];
  bool ntpSynced = formatUtcIsoMs(isoBuf, sizeof(isoBuf), epochNow);

  uint32_t totalDrops = csiDropped;
  uint32_t dropDelta  = totalDrops - lastReportedDrops;
  lastReportedDrops   = totalDrops;

  bool baselineReady = (baselineFrames >= BASELINE_WARMUP_FRAMES);
  char jsonBuf[640];
  int  len = 0;

  if (bucket.frames > 0) {
    float invF        = 1.0f / (float)bucket.frames;
    float instantMean = bucket.sumInstant * invF;
    float staticMean  = bucket.sumStatic * invF;
    float rssiMean    = bucket.sumRssi * invF;
    int   rssiSpan    = bucket.maxRssi - bucket.minRssi;
    float nfMean      = bucket.sumNf * invF;
    float meanAmpAvg  = bucket.sumMeanAmp * invF;

    float bandLowSum = 0.0f, bandMidSum = 0.0f, bandHighSum = 0.0f;
    float varSum = 0.0f;
    for (int k = 0; k < NUM_SUBCARRIERS; k++) {
      float v = bucket.sumNorm[k] * invF;
      if (k < 17)      bandLowSum  += v;
      else if (k < 35) bandMidSum  += v;
      else             bandHighSum += v;
      float d = v - 1.0f;
      varSum += d * d;
    }
    float bandLow       = bandLowSum / 17.0f;
    float bandMid       = bandMidSum / 18.0f;
    float bandHigh      = bandHighSum / 17.0f;
    float subcarrierStd = sqrtf(varSum / (float)NUM_SUBCARRIERS);

    len = snprintf(
      jsonBuf, sizeof(jsonBuf),
      "{\"schema_version\":\"1.2\",\"msg_type\":\"csi\",\"device_id\":\"%s\",\"location\":\"%s\","
      "\"uptime_ms\":%lu,\"utc_iso8601\":%s,\"epoch_s\":%ld,\"ntp_synced\":%s,"
      "\"sequence_id\":%lu,\"ch\":%u,\"csi_frames\":%lu,\"fwi_frames\":%lu,"
      "\"csi_dropped\":%lu,\"baseline_ready\":%s,"
      "\"instant_delta\":%.4f,\"instant_peak\":%.4f,\"static_delta\":%.4f,\"static_peak\":%.4f,"
      "\"rssi_dbm\":%.1f,\"rssi_min\":%d,\"rssi_max\":%d,\"rssi_span\":%d,"
      "\"noise_floor_dbm\":%.1f,\"mean_amp\":%.1f,"
      "\"band_low\":%.3f,\"band_mid\":%.3f,\"band_high\":%.3f,\"subcarrier_std\":%.3f}",
      DEVICE_ID, LOCATION,
      nowMs, isoBuf, (long)epochNow, ntpSynced ? "true" : "false",
      sequenceId, bucket.lastChannel,
      (unsigned long)bucket.frames, (unsigned long)bucket.fwiFrames,
      (unsigned long)dropDelta, baselineReady ? "true" : "false",
      instantMean, bucket.peakInstant, staticMean, bucket.peakStatic,
      rssiMean, bucket.minRssi, bucket.maxRssi, rssiSpan,
      nfMean, meanAmpAvg,
      bandLow, bandMid, bandHigh, subcarrierStd
    );
  } else {
    // Heartbeat when connected but 0 matched CSI frames arrived during IDLE_HEARTBEAT_MS
    int curRssi = (WiFi.status() == WL_CONNECTED) ? WiFi.RSSI() : 0;
    len = snprintf(
      jsonBuf, sizeof(jsonBuf),
      "{\"schema_version\":\"1.2\",\"msg_type\":\"csi\",\"device_id\":\"%s\",\"location\":\"%s\","
      "\"uptime_ms\":%lu,\"utc_iso8601\":%s,\"epoch_s\":%ld,\"ntp_synced\":%s,"
      "\"sequence_id\":%lu,\"ch\":%d,\"csi_frames\":0,\"fwi_frames\":0,"
      "\"csi_dropped\":%lu,\"baseline_ready\":%s,"
      "\"instant_delta\":null,\"instant_peak\":null,\"static_delta\":null,\"static_peak\":null,"
      "\"rssi_dbm\":%d,\"rssi_min\":null,\"rssi_max\":null,\"rssi_span\":null,"
      "\"noise_floor_dbm\":null,\"mean_amp\":null,"
      "\"band_low\":null,\"band_mid\":null,\"band_high\":null,\"subcarrier_std\":null}",
      DEVICE_ID, LOCATION,
      nowMs, isoBuf, (long)epochNow, ntpSynced ? "true" : "false",
      sequenceId, WiFi.channel(),
      (unsigned long)dropDelta, baselineReady ? "true" : "false",
      curRssi
    );
  }

  const bool hadFrames = (bucket.frames > 0);
  resetBucket();

  if (mqttClient.connected() && len > 0 && len < (int)sizeof(jsonBuf)) {
    if (mqttClient.publish(TOPIC_CSI, jsonBuf, false)) {
      mqttPublished++;
    } else {
      mqttDropped++;
    }
  }

  // Print every 4th publish (~1 Hz) on Serial for crisp local diagnostics without flooding UART
  if ((sequenceId % 4UL) == 1UL || !hadFrames) {
    Serial.println(jsonBuf);
  }
}

void printBootBanner() {
  Serial.println();
  Serial.println("========================================");
  Serial.println("TillYes Home Guardian — Boot Provenance");
  Serial.printf("FW_NAME:     %s\n", FW_NAME);
  Serial.printf("FW_VERSION:  %s\n", FW_VERSION);
  Serial.printf("GIT_SHA:     %s\n", GIT_SHA_STR);
  Serial.printf("BUILT:       %s %s\n", __DATE__, __TIME__);
  Serial.printf("FQBN:        %s\n", FQBN_STR);
  Serial.printf("CHIP:        %s (rev %u)\n", ESP.getChipModel(), ESP.getChipRevision());
  Serial.printf("NODE:        device_id=%s | location=%s\n", DEVICE_ID, LOCATION);
  Serial.printf("MAC_ADDR:    %s\n", WiFi.macAddress().c_str());
  Serial.printf("MQTT_BROKER: %s:%u\n", MQTT_BROKER_HOST, MQTT_BROKER_PORT);
  Serial.printf("TOPICS:      %s | %s\n", TOPIC_CSI, TOPIC_STATUS);
  Serial.printf("UDP_PROBE:   port %u\n", UDP_PROBE_PORT);
  Serial.println("PINS:        none (Wi-Fi RF only; no external GPIO wiring)");
  Serial.printf("FREE_HEAP:   %u bytes\n", ESP.getFreeHeap());
  Serial.println("========================================");
}

void setup() {
  Serial.begin(SERIAL_BAUD);
  delay(1000);

  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);
  // Critical for steady CSI frame reception: disable Wi-Fi modem sleep
  esp_wifi_set_ps(WIFI_PS_NONE);

  mqttClient.setServer(MQTT_BROKER_HOST, MQTT_BROKER_PORT);
  mqttClient.setBufferSize(1024);
  mqttClient.setKeepAlive(15); // ~22.5 s LWT timeout on abrupt unplug

  resetCsiSignalState();
  printBootBanner();

  lastWifiRetryMs = millis();
  lastPublishMs   = lastWifiRetryMs;
  Serial.printf("[t=%lu ms] [WIFI] Connecting to SSID=\"%s\"...\n", lastWifiRetryMs, WIFI_SSID);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
}

void loop() {
  const unsigned long nowMs = millis();

  // 1. Service non-blocking Wi-Fi + UDP probe drain + NTP + MQTT state machine
  serviceNetwork(nowMs);

  // 2. Drain all queued CSI frames from ring buffer and extract AGC-normalized features
  while (true) {
    CsiFrame frame;
    bool gotFrame = false;
    portENTER_CRITICAL(&csiMux);
    if (ringTail != ringHead) {
      frame = csiRing[ringTail];
      ringTail = (ringTail + 1) % RING_SIZE;
      gotFrame = true;
    }
    portEXIT_CRITICAL(&csiMux);

    if (!gotFrame) break;
    processCsiFrame(frame);
  }

  // 3. Publish lean 4 Hz CSI feature JSON (or 0.5 Hz heartbeat if 0 frames received)
  if (bucket.frames > 0 && (nowMs - lastPublishMs >= PUBLISH_MS)) {
    lastPublishMs = nowMs;
    publishBucket(nowMs);
  } else if (bucket.frames == 0 && (nowMs - lastPublishMs >= IDLE_HEARTBEAT_MS)) {
    lastPublishMs = nowMs;
    publishBucket(nowMs);
  }
}
