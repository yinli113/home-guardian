// TillYes Home Guardian — Phase 6: Dedicated ESP32-to-ESP32 Peer-Local Wi-Fi CSI (`peer_local`)
// Hardware: Unified dual-role sketch for:
//   - PEER_TX (CSI_PEER_ROLE=1): Adafruit Feather ESP32 V2 (`csi02`, Bathroom, MAC 8C:94:DF:2E:E4:E4)
//       Transmits 25 Hz 802.11n HT20 MCS0 OFDM unicast ESP-NOW beacons directly to `csi01`
//       on the home router's exact 2.4 GHz channel (zero classic-ESP32 RX `first_word_invalid` penalty!).
//   - PEER_RX (CSI_PEER_ROLE=2): 2nd YD-ESP32-S3 N16R8 (`csi01`, Bedroom/Doorway, MAC EC:D6:1B:24:D0:B4)
//       Receives CSI strictly from `csi02`'s MAC (ignoring the Living Room router BSSID!),
//       keeping the Fresnel sensing oval confined strictly inside the Bathroom <-> Bedroom zone.
//       Publishes 4 Hz JSON to `home/<location>/<device_id>/csi` with `"link_topology":"peer_local"`.
//
// Electrical Safety: Bare USB-powered RF boards only (no external GPIO wiring).
//                    Keep bare PCBs & 5V chargers strictly dry and away from bathroom water/steam.

#include <WiFi.h>
#include <PubSubClient.h>
#include <esp_wifi.h>
#include <esp_now.h>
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

#define CSI_PEER_ROLE_TX 1
#define CSI_PEER_ROLE_RX 2

#ifndef CSI_PEER_ROLE
#define CSI_PEER_ROLE CSI_PEER_ROLE_RX
#endif

#ifndef BUILD_GIT_SHA
#define BUILD_GIT_SHA untagged
#endif

#ifndef NODE_DEVICE_ID
  #if CSI_PEER_ROLE == CSI_PEER_ROLE_TX
    #define NODE_DEVICE_ID csi02
  #else
    #define NODE_DEVICE_ID csi01
  #endif
#endif

#ifndef NODE_LOCATION
  #if CSI_PEER_ROLE == CSI_PEER_ROLE_TX
    #define NODE_LOCATION bathroom
  #else
    #define NODE_LOCATION bedroom
  #endif
#endif

#ifndef TARGET_FQBN
  #if CSI_PEER_ROLE == CSI_PEER_ROLE_TX
    #define TARGET_FQBN esp32:esp32:adafruit_feather_esp32_v2:UploadSpeed=460800
  #else
    #define TARGET_FQBN esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default
  #endif
#endif

// Target peer MAC bytes (TX targets csi01 RX MAC; RX filters strictly on csi02 TX MAC)
#ifndef PEER_MAC_0
  #if CSI_PEER_ROLE == CSI_PEER_ROLE_TX
    #define PEER_MAC_0 0xEC
    #define PEER_MAC_1 0xD6
    #define PEER_MAC_2 0x1B
    #define PEER_MAC_3 0x24
    #define PEER_MAC_4 0xD0
    #define PEER_MAC_5 0xB4
  #else
    #define PEER_MAC_0 0x8C
    #define PEER_MAC_1 0x94
    #define PEER_MAC_2 0xDF
    #define PEER_MAC_3 0x2E
    #define PEER_MAC_4 0xE4
    #define PEER_MAC_5 0xE4
  #endif
#endif

constexpr char FW_NAME[]        = "11_peer_local_csi";
constexpr char FW_VERSION[]     = "0.1.0";
constexpr char GIT_SHA_STR[]    = HG_STR(BUILD_GIT_SHA);
constexpr char FQBN_STR[]       = HG_STR(TARGET_FQBN);
constexpr char DEVICE_ID[]      = HG_STR(NODE_DEVICE_ID);
constexpr char LOCATION[]       = HG_STR(NODE_LOCATION);
constexpr char LINK_TOPOLOGY[]  = "peer_local";
#if CSI_PEER_ROLE == CSI_PEER_ROLE_TX
constexpr char ROLE_STR[]       = "wifi_csi_peer_tx";
#else
constexpr char ROLE_STR[]       = "wifi_csi_peer_rx";
#endif

constexpr char MQTT_CLIENT_ID[] = "tillyes-" HG_STR(NODE_LOCATION) "-" HG_STR(NODE_DEVICE_ID);
constexpr char TOPIC_CSI[]      = "home/" HG_STR(NODE_LOCATION) "/" HG_STR(NODE_DEVICE_ID) "/csi";
constexpr char TOPIC_STATUS[]   = "home/" HG_STR(NODE_LOCATION) "/" HG_STR(NODE_DEVICE_ID) "/status";
constexpr char LWT_PAYLOAD[]    = "{\"device_id\":\"" HG_STR(NODE_DEVICE_ID) "\",\"location\":\"" HG_STR(NODE_LOCATION) "\",\"status\":\"offline\"}";

constexpr uint8_t PEER_MAC[6] = {
  PEER_MAC_0, PEER_MAC_1, PEER_MAC_2, PEER_MAC_3, PEER_MAC_4, PEER_MAC_5
};

// --- RF & Timing Constants ---
constexpr uint32_t      SERIAL_BAUD       = 115200;
constexpr unsigned long TX_INTERVAL_MS    = 40UL;    // 25 Hz peer-local ESP-NOW OFDM beacon cadence
constexpr unsigned long TX_LOG_MS         = 5000UL;  // 5 s Serial diagnostic heartbeat on TX node
constexpr unsigned long PUBLISH_MS        = 250UL;   // 4 Hz lean CSI feature publish cadence on RX node
constexpr unsigned long IDLE_HEARTBEAT_MS = 2000UL;  // 0.5 Hz heartbeat if 0 peer CSI frames arrived
constexpr unsigned long WIFI_RETRY_MS     = 10000UL; // Non-blocking Wi-Fi reconnect cadence
constexpr unsigned long MQTT_RETRY_MS     = 5000UL;  // Non-blocking MQTT reconnect cadence

// --- NTP UTC Settings ---
constexpr char   NTP_SERVER_1[]  = "pool.ntp.org";
constexpr char   NTP_SERVER_2[]  = "time.google.com";
constexpr time_t MIN_VALID_EPOCH = 1700000000L;

// Compact 16-byte binary beacon sent over unicast ESP-NOW HT20 MCS0 OFDM
struct __attribute__((packed)) PeerBeacon {
  uint32_t magic;      // 0x48475031 ("HGP1")
  uint32_t tx_seq;
  uint32_t uptime_ms;
  uint32_t reserved;
};
constexpr uint32_t BEACON_MAGIC = 0x48475031UL;

// Declared unconditionally at top scope so Arduino's auto-prototype generator sees CsiFrame cleanly
struct CsiFrame {
  uint32_t ts_ms;
  int8_t   rssi;
  int8_t   noise_floor;
  uint8_t  channel;
  uint8_t  first_word_invalid;
  int8_t   buf[128];
};

// --- Shared Networking State ---
WiFiClient    wifiClient;
PubSubClient  mqttClient(wifiClient);

bool          wasWifiConnected   = false;
bool          espNowReady        = false;
bool          ntpConfigured      = false;
bool          publishedNtpOnline = false;
unsigned long lastWifiRetryMs    = 0;
unsigned long lastMqttRetryMs    = 0;

void formatMacStr(const uint8_t mac[6], char *outBuf, size_t outSize) {
  snprintf(
    outBuf, outSize, "%02X:%02X:%02X:%02X:%02X:%02X",
    mac[0], mac[1], mac[2], mac[3], mac[4], mac[5]
  );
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

#if CSI_PEER_ROLE == CSI_PEER_ROLE_TX
// ============================================================================
// PEER_TX STATE & CALLBACKS (Dedicated 25 Hz HT20 MCS0 OFDM Beacon Sender)
// ============================================================================
volatile uint32_t espNowTxCbOk   = 0;
volatile uint32_t espNowTxCbFail = 0;
uint32_t          txSeq          = 0;
uint32_t          txEnqErrors    = 0;
unsigned long     lastTxMs       = 0;
unsigned long     lastTxLogMs    = 0;

void onEspNowSent(const esp_now_send_info_t *tx_info, esp_now_send_status_t status) {
  (void)tx_info;
  if (status == ESP_NOW_SEND_SUCCESS) {
    espNowTxCbOk++;
  } else {
    espNowTxCbFail++;
  }
}

bool initPeerEspNow() {
  if (espNowReady) return true;

  esp_err_t eInit = esp_now_init();
  if (eInit != ESP_OK) {
    Serial.printf("[ESPNOW] esp_now_init failed: %d\n", eInit);
    return false;
  }
  esp_now_register_send_cb(onEspNowSent);

  esp_now_peer_info_t peer = {};
  memcpy(peer.peer_addr, PEER_MAC, 6);
  peer.channel = 0;             // Follow current WIFI_IF_STA channel automatically
  peer.ifidx   = WIFI_IF_STA;
  peer.encrypt = false;

  if (!esp_now_is_peer_exist(PEER_MAC)) {
    esp_err_t eAdd = esp_now_add_peer(&peer);
    if (eAdd != ESP_OK) {
      Serial.printf("[ESPNOW] esp_now_add_peer failed: %d\n", eAdd);
      return false;
    }
  }

  // Force 802.11n HT20 MCS0 OFDM so 100% of frames include a 52-subcarrier LLTF CSI preamble
  // (default 1 Mbps 802.11b DSSS frames have NO OFDM LLTF!)
  esp_now_rate_config_t rateCfg = {};
  rateCfg.phymode = WIFI_PHY_MODE_HT20;
  rateCfg.rate    = WIFI_PHY_RATE_MCS0_LGI;
  rateCfg.ersu    = false;
  rateCfg.dcm     = false;
  esp_err_t eRate = esp_now_set_peer_rate_config(PEER_MAC, &rateCfg);

  char peerBuf[20];
  formatMacStr(PEER_MAC, peerBuf, sizeof(peerBuf));
  Serial.printf(
    "[ESPNOW] PEER_TX READY -> peer=%s | ch=%d | rate=HT20_MCS0_LGI (cfg=%d) | cadence=25Hz\n",
    peerBuf, WiFi.channel(), eRate
  );
  espNowReady = true;
  return true;
}

#else
// ============================================================================
// PEER_RX STATE & CALLBACKS (52-Subcarrier LLTF CSI Filtered Strictly to PEER_MAC)
// ============================================================================
constexpr int      NUM_SUBCARRIERS         = 52;
constexpr uint32_t BASELINE_WARMUP_FRAMES  = 30UL;
constexpr float    QUIET_ADAPT_INSTANT_MAX = 0.06f;
constexpr float    QUIET_EMA_ALPHA         = 0.005f;

constexpr int RING_SIZE = 16;
CsiFrame csiRing[RING_SIZE];
volatile int      ringHead       = 0;
volatile int      ringTail       = 0;
volatile uint32_t csiTotalRx     = 0;
volatile uint32_t csiMatchedRx   = 0;
volatile uint32_t csiShortLen    = 0;
volatile uint32_t csiDropped     = 0;
volatile uint32_t espNowRxFrames = 0;

portMUX_TYPE csiMux = portMUX_INITIALIZER_UNLOCKED;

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

bool          csiEnabled        = false;
unsigned long lastPublishMs     = 0;
unsigned long sequenceId        = 0;
unsigned long mqttPublished     = 0;
unsigned long mqttDropped       = 0;
uint32_t      lastReportedDrops = 0;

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

void onEspNowRecv(const esp_now_recv_info_t *esp_now_info, const uint8_t *data, int data_len) {
  (void)data;
  if (!esp_now_info || !esp_now_info->src_addr) return;
  if (data_len >= (int)sizeof(PeerBeacon) && memcmp(esp_now_info->src_addr, PEER_MAC, 6) == 0) {
    espNowRxFrames++;
  }
}

// Wi-Fi driver RX callback (Core 0): ultra-short! Filter strictly to PEER_MAC (ignoring router BSSID).
void onCsiRx(void *ctx, wifi_csi_info_t *info) {
  (void)ctx;
  if (!info || !info->buf) return;
  csiTotalRx++;

  if (info->len < 128) {
    csiShortLen++;
    return;
  }

  if (memcmp(info->mac, PEER_MAC, 6) != 0) return;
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

bool initPeerEspNowAndCsi() {
  if (!espNowReady) {
    esp_err_t eInit = esp_now_init();
    if (eInit != ESP_OK) {
      Serial.printf("[ESPNOW] esp_now_init failed: %d\n", eInit);
      return false;
    }
    esp_now_register_recv_cb(onEspNowRecv);
    espNowReady = true;
  }

  if (!csiEnabled) {
    wifi_csi_config_t cfg = {};
    cfg.lltf_en           = true;
    cfg.htltf_en          = false;
    cfg.stbc_htltf2_en    = false;
    cfg.ltf_merge_en      = false;
    cfg.channel_filter_en = false;
    cfg.manu_scale        = false;
    cfg.shift             = 0;
    cfg.dump_ack_en       = false;

    esp_err_t e1 = esp_wifi_set_csi_config(&cfg);
    esp_err_t e2 = esp_wifi_set_csi_rx_cb(onCsiRx, nullptr);
    esp_err_t e3 = esp_wifi_set_csi(true);

    if (e1 == ESP_OK && e2 == ESP_OK && e3 == ESP_OK) {
      csiEnabled = true;
      char peerBuf[20];
      formatMacStr(PEER_MAC, peerBuf, sizeof(peerBuf));
      Serial.printf(
        "[CSI] PEER_RX ENABLED (LLTF 128B, link_topology=peer_local, filtered strictly to peer %s)\n",
        peerBuf
      );
    } else {
      Serial.printf("[CSI] ERROR enabling CSI: cfg=%d cb=%d en=%d\n", e1, e2, e3);
      return false;
    }
  }
  return true;
}

void processCsiFrame(const CsiFrame &f) {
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

  float norm[NUM_SUBCARRIERS];
  for (int k = 0; k < NUM_SUBCARRIERS; k++) {
    norm[k] = rawAmp[k] / meanAmp;
  }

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

    if (frameInstant < QUIET_ADAPT_INSTANT_MAX) {
      for (int k = 0; k < NUM_SUBCARRIERS; k++) {
        quietBase[k] = (1.0f - QUIET_EMA_ALPHA) * quietBase[k] + QUIET_EMA_ALPHA * norm[k];
      }
    }
  }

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

  char peerBuf[20];
  formatMacStr(PEER_MAC, peerBuf, sizeof(peerBuf));

  uint32_t totalDrops = csiDropped;
  uint32_t dropDelta  = totalDrops - lastReportedDrops;
  lastReportedDrops   = totalDrops;

  bool baselineReady = (baselineFrames >= BASELINE_WARMUP_FRAMES);
  char jsonBuf[720];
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
      "\"link_topology\":\"%s\",\"peer_tx_mac\":\"%s\","
      "\"uptime_ms\":%lu,\"utc_iso8601\":%s,\"epoch_s\":%ld,\"ntp_synced\":%s,"
      "\"sequence_id\":%lu,\"ch\":%u,\"csi_frames\":%lu,\"fwi_frames\":%lu,"
      "\"csi_dropped\":%lu,\"baseline_ready\":%s,"
      "\"instant_delta\":%.4f,\"instant_peak\":%.4f,\"static_delta\":%.4f,\"static_peak\":%.4f,"
      "\"rssi_dbm\":%.1f,\"rssi_min\":%d,\"rssi_max\":%d,\"rssi_span\":%d,"
      "\"noise_floor_dbm\":%.1f,\"mean_amp\":%.1f,"
      "\"band_low\":%.3f,\"band_mid\":%.3f,\"band_high\":%.3f,\"subcarrier_std\":%.3f}",
      DEVICE_ID, LOCATION,
      LINK_TOPOLOGY, peerBuf,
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
    int curRssi = (WiFi.status() == WL_CONNECTED) ? WiFi.RSSI() : 0;
    len = snprintf(
      jsonBuf, sizeof(jsonBuf),
      "{\"schema_version\":\"1.2\",\"msg_type\":\"csi\",\"device_id\":\"%s\",\"location\":\"%s\","
      "\"link_topology\":\"%s\",\"peer_tx_mac\":\"%s\","
      "\"uptime_ms\":%lu,\"utc_iso8601\":%s,\"epoch_s\":%ld,\"ntp_synced\":%s,"
      "\"sequence_id\":%lu,\"ch\":%d,\"csi_frames\":0,\"fwi_frames\":0,"
      "\"csi_dropped\":%lu,\"baseline_ready\":%s,"
      "\"instant_delta\":null,\"instant_peak\":null,\"static_delta\":null,\"static_peak\":null,"
      "\"rssi_dbm\":%d,\"rssi_min\":null,\"rssi_max\":null,\"rssi_span\":null,"
      "\"noise_floor_dbm\":null,\"mean_amp\":null,"
      "\"band_low\":null,\"band_mid\":null,\"band_high\":null,\"subcarrier_std\":null}",
      DEVICE_ID, LOCATION,
      LINK_TOPOLOGY, peerBuf,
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

  if ((sequenceId % 4UL) == 1UL || !hadFrames) {
    Serial.println(jsonBuf);
  }
}
#endif

void publishOnlineStatus() {
  time_t epochNow = 0;
  char isoBuf[36];
  bool ntpSynced = formatUtcIsoMs(isoBuf, sizeof(isoBuf), epochNow);

  char peerBuf[20];
  formatMacStr(PEER_MAC, peerBuf, sizeof(peerBuf));

  char statusBuf[560];
  snprintf(
    statusBuf, sizeof(statusBuf),
    "{\"device_id\":\"%s\",\"location\":\"%s\",\"status\":\"online\",\"role\":\"%s\","
    "\"link_topology\":\"%s\",\"peer_mac\":\"%s\","
    "\"fw_name\":\"%s\",\"fw_version\":\"%s\",\"chip\":\"%s\",\"mac\":\"%s\","
    "\"ip\":\"%s\",\"channel\":%d,\"rssi_dbm\":%d,\"ntp_synced\":%s,\"utc_iso8601\":%s}",
    DEVICE_ID, LOCATION, ROLE_STR,
    LINK_TOPOLOGY, peerBuf,
    FW_NAME, FW_VERSION,
    ESP.getChipModel(),
    WiFi.macAddress().c_str(),
    WiFi.localIP().toString().c_str(),
    WiFi.channel(),
    WiFi.RSSI(),
    ntpSynced ? "true" : "false",
    isoBuf
  );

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
#if CSI_PEER_ROLE == CSI_PEER_ROLE_RX
    resetCsiSignalState();
#endif
    Serial.printf(
      "[t=%lu ms] [WIFI] CONNECTED | ip=%s | rssi=%d dBm | ch=%d\n",
      nowMs, WiFi.localIP().toString().c_str(), WiFi.RSSI(), WiFi.channel()
    );

    if (!ntpConfigured) {
      configTime(0, 0, NTP_SERVER_1, NTP_SERVER_2);
      ntpConfigured = true;
      Serial.printf("[t=%lu ms] [NTP] Requested UTC sync\n", nowMs);
    }

#if CSI_PEER_ROLE == CSI_PEER_ROLE_TX
    initPeerEspNow();
#else
    initPeerEspNowAndCsi();
#endif
  } else if (!wifiConnected && wasWifiConnected) {
    wasWifiConnected   = false;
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

void printBootBanner() {
  char peerBuf[20];
  formatMacStr(PEER_MAC, peerBuf, sizeof(peerBuf));

  Serial.println();
  Serial.println("========================================");
  Serial.println("TillYes Home Guardian — Boot Provenance");
  Serial.printf("FW_NAME:       %s\n", FW_NAME);
  Serial.printf("FW_VERSION:    %s\n", FW_VERSION);
  Serial.printf("GIT_SHA:       %s\n", GIT_SHA_STR);
  Serial.printf("BUILT:         %s %s\n", __DATE__, __TIME__);
  Serial.printf("FQBN:          %s\n", FQBN_STR);
  Serial.printf("CHIP:          %s (rev %u)\n", ESP.getChipModel(), ESP.getChipRevision());
  Serial.printf("NODE:          device_id=%s | location=%s\n", DEVICE_ID, LOCATION);
  Serial.printf("ROLE:          %s | LINK_TOPOLOGY=%s\n", ROLE_STR, LINK_TOPOLOGY);
  Serial.printf("MAC_ADDR:      %s\n", WiFi.macAddress().c_str());
  Serial.printf("PEER_MAC:      %s\n", peerBuf);
  Serial.printf("MQTT_BROKER:   %s:%u\n", MQTT_BROKER_HOST, MQTT_BROKER_PORT);
  Serial.printf("TOPICS:        %s | %s\n", TOPIC_CSI, TOPIC_STATUS);
  Serial.println("PINS:          none (Wi-Fi RF only; no external GPIO wiring)");
  Serial.printf("FREE_HEAP:     %u bytes\n", ESP.getFreeHeap());
  Serial.println("========================================");
}

void setup() {
  Serial.begin(SERIAL_BAUD);
  delay(1000);

  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);
  esp_wifi_set_ps(WIFI_PS_NONE);

  mqttClient.setServer(MQTT_BROKER_HOST, MQTT_BROKER_PORT);
  mqttClient.setBufferSize(1024);
  mqttClient.setKeepAlive(15);

#if CSI_PEER_ROLE == CSI_PEER_ROLE_RX
  resetCsiSignalState();
#endif
  printBootBanner();

  lastWifiRetryMs = millis();
#if CSI_PEER_ROLE == CSI_PEER_ROLE_TX
  lastTxMs    = lastWifiRetryMs;
  lastTxLogMs = lastWifiRetryMs;
#else
  lastPublishMs = lastWifiRetryMs;
#endif
  Serial.printf("[t=%lu ms] [WIFI] Connecting to SSID=\"%s\"...\n", lastWifiRetryMs, WIFI_SSID);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
}

void loop() {
  const unsigned long nowMs = millis();
  serviceNetwork(nowMs);

#if CSI_PEER_ROLE == CSI_PEER_ROLE_TX
  if (wasWifiConnected && espNowReady && (nowMs - lastTxMs >= TX_INTERVAL_MS)) {
    lastTxMs = nowMs;
    PeerBeacon pkt = { BEACON_MAGIC, ++txSeq, (uint32_t)nowMs, 0UL };
    esp_err_t rc = esp_now_send(PEER_MAC, (const uint8_t *)&pkt, sizeof(pkt));
    if (rc != ESP_OK) {
      txEnqErrors++;
    }
  }

  if (nowMs - lastTxLogMs >= TX_LOG_MS) {
    lastTxLogMs = nowMs;
    Serial.printf(
      "[PEER_TX] seq=%lu | cb_ok=%lu | cb_fail=%lu | enq_err=%lu | ch=%d | wifi_rssi=%d dBm | mqtt=%s\n",
      (unsigned long)txSeq,
      (unsigned long)espNowTxCbOk,
      (unsigned long)espNowTxCbFail,
      (unsigned long)txEnqErrors,
      WiFi.channel(),
      WiFi.RSSI(),
      mqttClient.connected() ? "up" : "down"
    );
  }
#else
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

  if (bucket.frames > 0 && (nowMs - lastPublishMs >= PUBLISH_MS)) {
    lastPublishMs = nowMs;
    publishBucket(nowMs);
  } else if (bucket.frames == 0 && (nowMs - lastPublishMs >= IDLE_HEARTBEAT_MS)) {
    lastPublishMs = nowMs;
    publishBucket(nowMs);
  }
#endif
}
