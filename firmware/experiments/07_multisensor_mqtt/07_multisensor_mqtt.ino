// TillYes Home Guardian — Phase 2, Lesson 3: Multisensor over MQTT + NTP + RSSI + LWT
// Hardware: YD-ESP32-S3 (ESP32-S3-N16R8, top-row breadboard layout)
// Sensors:  PIR (GPIO 4 ISR), HC-SR04/RCWL-9603D (GPIO 5/6, 3.3V),
//           KY-037/038 Mic (GPIO 10 ADC1_CH9 Wi-Fi safe, GPIO 7 DO), BH1750 (GPIO 8/9 I2C 0x23)
// Network:  2.4 GHz Wi-Fi + UTC NTP + Local Mosquitto MQTT + Retained LWT (online/offline)

#include <Wire.h>
#include <WiFi.h>
#include <PubSubClient.h>
#include <time.h>
#include <math.h>

#if __has_include("secrets.h")
  #include "secrets.h"
#else
  #error "Missing secrets.h! Copy secrets.h.example to secrets.h and enter your Wi-Fi & broker IP."
#endif

#ifndef BUILD_GIT_SHA
#define BUILD_GIT_SHA "untagged"
#endif

constexpr char FW_NAME[]     = "07_multisensor_mqtt";
constexpr char FW_VERSION[]  = "0.1.1";
constexpr char TARGET_FQBN[] = "esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default";

constexpr char DEVICE_ID[]       = "sensor01";
constexpr char LOCATION[]        = "livingroom";
constexpr char MQTT_CLIENT_ID[]  = "tillyes-livingroom-sensor01";
constexpr char TOPIC_TELEMETRY[] = "home/livingroom/sensor01/telemetry";
constexpr char TOPIC_EVENT[]     = "home/livingroom/sensor01/event";
constexpr char TOPIC_STATUS[]    = "home/livingroom/sensor01/status";

// --- Verified GPIO Pin Map (ESP32-S3 N16R8, top-row breadboard layout) ---
constexpr int PIR_PIN     = 4;
constexpr int TRIG_PIN    = 5;
constexpr int ECHO_PIN    = 6;
constexpr int MIC_DO_PIN  = 7;
constexpr int I2C_SDA_PIN = 8;
constexpr int I2C_SCL_PIN = 9;
constexpr int MIC_AO_PIN  = 10; // ADC1_CH9 (100% Wi-Fi safe)

// --- Sensor & Network Timings ---
constexpr uint8_t BH1750_ADDR          = 0x23;
constexpr uint8_t BH1750_CONT_HIGH_RES = 0x10;

constexpr unsigned long WARMUP_MS         = 5000UL;   // 5 s desk test warm-up
constexpr unsigned long MIC_WINDOW_MS     = 50UL;     // 20 Hz acoustic peak-to-peak window
constexpr unsigned long ULTRASONIC_MS     = 150UL;    // ~6.7 Hz distance sampling
constexpr unsigned long LIGHT_MS          = 250UL;    // 4 Hz lux sampling
constexpr unsigned long TELEMETRY_MS      = 1000UL;   // 1 Hz heartbeat telemetry
constexpr unsigned long EVENT_COOLDOWN_MS = 500UL;    // Event burst debounce
constexpr unsigned long WIFI_RETRY_MS     = 10000UL;  // Non-blocking Wi-Fi retry cadence
constexpr unsigned long MQTT_RETRY_MS     = 5000UL;   // Non-blocking MQTT retry cadence

constexpr unsigned long ECHO_TIMEOUT_US    = 25000UL;
constexpr float SPEED_OF_SOUND_CM_PER_US   = 0.0343f;
constexpr float MIN_VALID_CM               = 2.0f;
constexpr float MAX_VALID_CM               = 400.0f;
constexpr int   SOUND_EVENT_P2P_THRESH     = 80;      // Calibrated from real quiet-room capture (p50=5, p95=10, p99=34)
constexpr float LIGHT_EVENT_DELTA_THRESH   = 25.0f;

// --- NTP UTC Settings ---
constexpr char   NTP_SERVER_1[]  = "pool.ntp.org";
constexpr char   NTP_SERVER_2[]  = "time.google.com";
constexpr time_t MIN_VALID_EPOCH = 1700000000L;

// --- MQTT Client ---
WiFiClient   wifiClient;
PubSubClient mqttClient(wifiClient);

// --- System State Machine ---
enum SystemState {
  STATE_WARMUP,
  STATE_MONITORING,
  STATE_DEGRADED
};
SystemState currentState = STATE_WARMUP;

// --- PIR Hardware Interrupt State ---
volatile bool pirEdgeFlag = false;
volatile int  pirIsrLevel = LOW;

void IRAM_ATTR onPirChange() {
  pirIsrLevel = digitalRead(PIR_PIN);
  pirEdgeFlag = true;
}

// --- Ultrasonic Median Filter & Health ---
constexpr int DIST_WIN = 5;
float distSamples[DIST_WIN];
int   distCount            = 0;
int   distIdx              = 0;
float latestMedianCm       = 0.0f;
bool  hasValidDist         = false;
int   ultrasonicFailStreak = 0;
bool  ultrasonicOk         = true;

// --- Microphone Rolling Window & 1 s Peak-Hold State ---
unsigned long micWinStartMs    = 0;
int  micMin                    = 4095;
int  micMax                    = 0;
bool micDoSawHigh              = false;
int  latestSoundP2p            = 0;
bool latestSoundDo             = false;
int  telemetrySoundPeakP2p     = 0;   // Max 50 ms p2p seen across the current 1 s telemetry bucket
bool telemetrySoundDoAny       = false;
unsigned long lastSoundEventMs = 0;

// --- BH1750 Light State & Health ---
bool  bh1750Ok                 = false;
bool  hasValidLux              = false;
float latestLux                = 0.0f;
float baselineLux              = -1.0f;
int   lightFailStreak          = 0;
unsigned long lastLightEventMs = 0;

// --- Network & Scheduler State ---
unsigned long bootMs           = 0;
unsigned long lastUltrasonicMs = 0;
unsigned long lastLightMs      = 0;
unsigned long lastTelemetryMs  = 0;
unsigned long lastWifiRetryMs  = 0;
unsigned long lastMqttRetryMs  = 0;
unsigned long sequenceId       = 0;
unsigned long mqttPublished    = 0;
unsigned long mqttDropped      = 0;
bool wasWifiConnected          = false;
bool ntpConfigured             = false;

// --- Helpers ---
const char *stateToStr(SystemState s) {
  switch (s) {
    case STATE_WARMUP:     return "WARMUP";
    case STATE_MONITORING: return "MONITORING";
    case STATE_DEGRADED:   return "DEGRADED";
    default:               return "UNKNOWN";
  }
}

bool formatUtcIso(char *outBuf, size_t outSize, time_t &epochOut) {
  epochOut = time(nullptr);
  if (epochOut < MIN_VALID_EPOCH) {
    snprintf(outBuf, outSize, "null");
    return false;
  }
  struct tm utcTm;
  gmtime_r(&epochOut, &utcTm);
  snprintf(outBuf, outSize, "\"%04d-%02d-%02dT%02d:%02d:%02dZ\"",
           utcTm.tm_year + 1900, utcTm.tm_mon + 1, utcTm.tm_mday,
           utcTm.tm_hour, utcTm.tm_min, utcTm.tm_sec);
  return true;
}

bool initBH1750() {
  Wire.beginTransmission(BH1750_ADDR);
  Wire.write(BH1750_CONT_HIGH_RES);
  return (Wire.endTransmission() == 0);
}

bool readBH1750Lux(float &luxOut) {
  if (Wire.requestFrom(BH1750_ADDR, (uint8_t)2) != 2) {
    return false;
  }
  uint8_t hi = Wire.read();
  uint8_t lo = Wire.read();
  uint16_t raw = ((uint16_t)hi << 8) | lo;
  luxOut = raw / 1.2f;
  return true;
}

float computeMedian(const float *arr, int n) {
  float tmp[DIST_WIN];
  for (int i = 0; i < n; i++) tmp[i] = arr[i];
  for (int i = 1; i < n; i++) {
    float key = tmp[i];
    int j = i - 1;
    while (j >= 0 && tmp[j] > key) {
      tmp[j + 1] = tmp[j];
      j--;
    }
    tmp[j + 1] = key;
  }
  return tmp[n / 2];
}

float readUltrasonicCm() {
  digitalWrite(TRIG_PIN, LOW);
  delayMicroseconds(2);
  digitalWrite(TRIG_PIN, HIGH);
  delayMicroseconds(10);
  digitalWrite(TRIG_PIN, LOW);

  unsigned long durUs = pulseIn(ECHO_PIN, HIGH, ECHO_TIMEOUT_US);
  if (durUs == 0) return -1.0f;

  float cm = (durUs * SPEED_OF_SOUND_CM_PER_US) / 2.0f;
  if (cm < MIN_VALID_CM || cm > MAX_VALID_CM) return -2.0f;
  return cm;
}

void publishOnlineStatus() {
  time_t epochNow = 0;
  char isoBuf[32];
  bool ntpSynced = formatUtcIso(isoBuf, sizeof(isoBuf), epochNow);

  char statusBuf[256];
  snprintf(
    statusBuf, sizeof(statusBuf),
    "{\"device_id\":\"%s\",\"location\":\"%s\",\"status\":\"online\","
    "\"fw_name\":\"%s\",\"fw_version\":\"%s\",\"ip\":\"%s\","
    "\"rssi_dbm\":%d,\"ntp_synced\":%s,\"utc_iso8601\":%s}",
    DEVICE_ID, LOCATION, FW_NAME, FW_VERSION,
    WiFi.localIP().toString().c_str(),
    WiFi.RSSI(),
    ntpSynced ? "true" : "false",
    isoBuf
  );
  // Retained=true so any subscriber that connects later immediately sees "online"
  mqttClient.publish(TOPIC_STATUS, statusBuf, true);
}

void serviceNetwork(unsigned long nowMs) {
  const bool wifiConnected = (WiFi.status() == WL_CONNECTED);

  if (wifiConnected && !wasWifiConnected) {
    wasWifiConnected = true;
    Serial.printf("[t=%lu ms] [WIFI] CONNECTED | ip=%s | rssi=%d dBm\n",
                  nowMs, WiFi.localIP().toString().c_str(), WiFi.RSSI());
    if (!ntpConfigured) {
      configTime(0, 0, NTP_SERVER_1, NTP_SERVER_2);
      ntpConfigured = true;
      Serial.printf("[t=%lu ms] [NTP] Requested UTC sync\n", nowMs);
    }
  } else if (!wifiConnected && wasWifiConnected) {
    wasWifiConnected = false;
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

  // Wi-Fi is up -> service MQTT connection non-blockingly
  if (mqttClient.connected()) {
    mqttClient.loop();
    return;
  }

  if (nowMs - lastMqttRetryMs >= MQTT_RETRY_MS) {
    lastMqttRetryMs = nowMs;
    const char *lwtPayload = "{\"device_id\":\"sensor01\",\"location\":\"livingroom\",\"status\":\"offline\"}";
    Serial.printf("[t=%lu ms] [MQTT] Connecting to %s:%u...\n",
                  nowMs, MQTT_BROKER_HOST, MQTT_BROKER_PORT);

    // Register Last Will & Testament (QoS 1, retained=true) on TOPIC_STATUS
    bool ok = mqttClient.connect(
      MQTT_CLIENT_ID,
      TOPIC_STATUS,
      1,
      true,
      lwtPayload
    );

    if (ok) {
      Serial.printf("[t=%lu ms] [MQTT] CONNECTED (LWT armed on %s)\n", nowMs, TOPIC_STATUS);
      publishOnlineStatus();
    } else {
      Serial.printf("[t=%lu ms] [MQTT] Connect failed, rc=%d (will retry in %lu ms)\n",
                    nowMs, mqttClient.state(), MQTT_RETRY_MS);
    }
  }
}

void emitPacket(const char *msgType, const char *eventLabel, bool pirActive, unsigned long nowMs) {
  sequenceId++;

  char distStr[16];
  if (hasValidDist) {
    snprintf(distStr, sizeof(distStr), "%.1f", latestMedianCm);
  } else {
    snprintf(distStr, sizeof(distStr), "null");
  }

  char luxStr[16];
  if (hasValidLux) {
    snprintf(luxStr, sizeof(luxStr), "%.1f", latestLux);
  } else {
    snprintf(luxStr, sizeof(luxStr), "null");
  }

  char eventField[48];
  if (eventLabel != nullptr) {
    snprintf(eventField, sizeof(eventField), "\"%s\"", eventLabel);
  } else {
    snprintf(eventField, sizeof(eventField), "null");
  }

  time_t epochNow = 0;
  char isoBuf[32];
  bool ntpSynced = formatUtcIso(isoBuf, sizeof(isoBuf), epochNow);

  bool wifiUp = (WiFi.status() == WL_CONNECTED);
  int  rssi   = wifiUp ? WiFi.RSSI() : 0;
  bool mqttUp = mqttClient.connected();

  bool isTelemetry   = (strcmp(msgType, "telemetry") == 0);
  int  reportSoundP2p = isTelemetry ? telemetrySoundPeakP2p : latestSoundP2p;
  bool reportSoundDo  = isTelemetry ? telemetrySoundDoAny   : latestSoundDo;

  char jsonBuf[512];
  int len = snprintf(
    jsonBuf, sizeof(jsonBuf),
    "{\"schema_version\":\"1.1\",\"msg_type\":\"%s\",\"event\":%s,"
    "\"device_id\":\"%s\",\"location\":\"%s\",\"uptime_ms\":%lu,"
    "\"utc_iso8601\":%s,\"epoch_s\":%ld,\"ntp_synced\":%s,"
    "\"sequence_id\":%lu,\"state\":\"%s\",\"pir\":%s,"
    "\"distance_cm\":%s,\"light_lux\":%s,\"sound_level_raw\":%d,"
    "\"sound_do\":%s,\"rssi_dbm\":%d,\"mqtt_connected\":%s,"
    "\"health\":{\"ultrasonic_ok\":%s,\"bh1750_ok\":%s}}",
    msgType, eventField, DEVICE_ID, LOCATION, nowMs,
    isoBuf, (long)epochNow, ntpSynced ? "true" : "false",
    sequenceId, stateToStr(currentState),
    pirActive ? "true" : "false",
    distStr, luxStr, reportSoundP2p,
    reportSoundDo ? "true" : "false",
    rssi, mqttUp ? "true" : "false",
    ultrasonicOk ? "true" : "false",
    bh1750Ok ? "true" : "false"
  );

  // Always echo to USB Serial for local debugging
  Serial.println(jsonBuf);

  // Publish over MQTT if connected
  if (mqttUp && len > 0 && len < (int)sizeof(jsonBuf)) {
    const char *topic = (strcmp(msgType, "event") == 0) ? TOPIC_EVENT : TOPIC_TELEMETRY;
    if (mqttClient.publish(topic, jsonBuf, false)) {
      mqttPublished++;
    } else {
      mqttDropped++;
    }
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
  Serial.printf("MQTT_BROKER: %s:%u\n", MQTT_BROKER_HOST, MQTT_BROKER_PORT);
  Serial.printf("PINS:        PIR=%d TRIG=%d ECHO=%d MIC_DO=%d SDA=%d SCL=%d MIC_AO=%d(ADC1)\n",
                PIR_PIN, TRIG_PIN, ECHO_PIN, MIC_DO_PIN, I2C_SDA_PIN, I2C_SCL_PIN, MIC_AO_PIN);
  Serial.printf("FREE_HEAP:   %u bytes\n", ESP.getFreeHeap());
  Serial.println("========================================");
}

void setup() {
  Serial.begin(115200);
  delay(1000);

  pinMode(PIR_PIN, INPUT);
  pinMode(TRIG_PIN, OUTPUT);
  pinMode(ECHO_PIN, INPUT);
  pinMode(MIC_DO_PIN, INPUT);
  digitalWrite(TRIG_PIN, LOW);
  analogReadResolution(12);

  pirIsrLevel = digitalRead(PIR_PIN);
  attachInterrupt(digitalPinToInterrupt(PIR_PIN), onPirChange, CHANGE);

  Wire.begin(I2C_SDA_PIN, I2C_SCL_PIN);
  bh1750Ok = initBH1750();

  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);

  mqttClient.setServer(MQTT_BROKER_HOST, MQTT_BROKER_PORT);
  // Critical: PubSubClient defaults to 256 B; our JSON payload is ~420 B!
  mqttClient.setBufferSize(1024);
  // 15 s keepalive -> broker triggers LWT "offline" ~22 s after ungraceful power loss
  mqttClient.setKeepAlive(15);

  printBootBanner();
  if (!bh1750Ok) {
    Serial.println("WARN: BH1750 not detected at boot (will retry automatically)");
  }

  bootMs = millis();
  micWinStartMs = bootMs;
  lastWifiRetryMs = bootMs;
  Serial.printf("[t=%lu ms] [WIFI] Connecting to SSID=\"%s\"...\n", bootMs, WIFI_SSID);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
}

void loop() {
  const unsigned long nowMs = millis();

  // 0. Non-blocking Wi-Fi + NTP + MQTT state machine
  serviceNetwork(nowMs);

  // 1. Update Sensor Health State Machine
  if (currentState == STATE_WARMUP && (nowMs - bootMs >= WARMUP_MS)) {
    currentState = (bh1750Ok && ultrasonicOk) ? STATE_MONITORING : STATE_DEGRADED;
  } else if (currentState != STATE_WARMUP) {
    currentState = (bh1750Ok && ultrasonicOk) ? STATE_MONITORING : STATE_DEGRADED;
  }

  // 2. Service PIR Hardware Interrupt Flag (atomic copy)
  bool pirEdge  = false;
  int  pirLevel = LOW;
  noInterrupts();
  pirEdge     = pirEdgeFlag;
  pirEdgeFlag = false;
  pirLevel    = pirIsrLevel;
  interrupts();
  bool pirActive = (pirLevel == HIGH);

  if (pirEdge && currentState != STATE_WARMUP) {
    emitPacket("event", pirActive ? "PIR_MOTION_START" : "PIR_MOTION_END", pirActive, nowMs);
  }

  // 3. Continuous Microphone Sampling -> 50 ms Peak-to-Peak Window
  int micRaw = analogRead(MIC_AO_PIN);
  if (micRaw < micMin) micMin = micRaw;
  if (micRaw > micMax) micMax = micRaw;
  if (digitalRead(MIC_DO_PIN) == HIGH) micDoSawHigh = true;

  if (nowMs - micWinStartMs >= MIC_WINDOW_MS) {
    latestSoundP2p = (micMax >= micMin) ? (micMax - micMin) : 0;
    latestSoundDo  = micDoSawHigh;

    if (latestSoundP2p > telemetrySoundPeakP2p) {
      telemetrySoundPeakP2p = latestSoundP2p;
    }
    if (latestSoundDo) {
      telemetrySoundDoAny = true;
    }

    // Trigger SOUND_EVENT strictly from analog AO peak-to-peak (avoids stuck KY-037 DO spam/lockout).
    // Raw sound_do is still emitted in JSON for Silver-layer quality monitoring.
    if (currentState != STATE_WARMUP &&
        latestSoundP2p >= SOUND_EVENT_P2P_THRESH &&
        (nowMs - lastSoundEventMs >= EVENT_COOLDOWN_MS)) {
      lastSoundEventMs = nowMs;
      emitPacket("event", "SOUND_EVENT", pirActive, nowMs);
    }

    micWinStartMs = nowMs;
    micMin        = 4095;
    micMax        = 0;
    micDoSawHigh  = false;
  }

  // 4. Ultrasonic Sampling (150 ms interval)
  if (nowMs - lastUltrasonicMs >= ULTRASONIC_MS) {
    lastUltrasonicMs = nowMs;
    float cm = readUltrasonicCm();
    if (cm > 0.0f) {
      distSamples[distIdx] = cm;
      distIdx = (distIdx + 1) % DIST_WIN;
      if (distCount < DIST_WIN) distCount++;
      latestMedianCm       = computeMedian(distSamples, distCount);
      hasValidDist         = true;
      ultrasonicFailStreak = 0;
      ultrasonicOk         = true;
    } else {
      ultrasonicFailStreak++;
      if (ultrasonicFailStreak >= 10) {
        hasValidDist = false;
        ultrasonicOk = false;
      }
    }
  }

  // 5. BH1750 Light Sampling (250 ms interval + auto-recovery)
  if (nowMs - lastLightMs >= LIGHT_MS) {
    lastLightMs = nowMs;
    float lux = 0.0f;
    if (!bh1750Ok) {
      bh1750Ok = initBH1750();
    }
    if (bh1750Ok && readBH1750Lux(lux)) {
      latestLux       = lux;
      hasValidLux     = true;
      lightFailStreak = 0;

      if (baselineLux < 0.0f) baselineLux = lux;
      float deltaLux = lux - baselineLux;
      if (currentState != STATE_WARMUP &&
          fabsf(deltaLux) >= LIGHT_EVENT_DELTA_THRESH &&
          (nowMs - lastLightEventMs >= EVENT_COOLDOWN_MS)) {
        lastLightEventMs = nowMs;
        emitPacket("event", "LIGHT_CHANGE", pirActive, nowMs);
      }
      baselineLux = (0.9f * baselineLux) + (0.1f * lux);
    } else {
      lightFailStreak++;
      if (lightFailStreak >= 5) {
        hasValidLux = false;
        bh1750Ok    = false;
      }
    }
  }

  // 6. Periodic 1 Hz Heartbeat Telemetry
  if (nowMs - lastTelemetryMs >= TELEMETRY_MS) {
    lastTelemetryMs = nowMs;
    emitPacket("telemetry", nullptr, pirActive, nowMs);
    telemetrySoundPeakP2p = 0;
    telemetrySoundDoAny   = false;
  }
}
