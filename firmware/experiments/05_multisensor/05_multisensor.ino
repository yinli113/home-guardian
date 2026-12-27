// TillYes Home Guardian — Phase 1, Lesson 5: Multisensor Integration
// Combines PIR + Ultrasonic + Microphone + BH1750 with non-blocking scheduling,
// hardware interrupt on PIR, sensor health tracking, and Phase-2-ready JSON output.
// Zero external libraries required (uses built-in Wire.h).

#include <Wire.h>
#include <math.h>

#define FW_NAME    "05_multisensor"
#define FW_VERSION "0.1.2"
#define FQBN_STR   "esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default"

const char *DEVICE_ID = "sensor01";
const char *LOCATION  = "livingroom";

// --- Verified GPIO Pin Map (ESP32-S3 N16R8, top-row breadboard layout) ---
const int PIR_PIN     = 4;
const int TRIG_PIN    = 5;
const int ECHO_PIN    = 6;
const int MIC_AO_PIN  = 10; // ADC1_CH9 (top row, Wi-Fi safe for Phase 2)
const int MIC_DO_PIN  = 7;
const int I2C_SDA_PIN = 8;
const int I2C_SCL_PIN = 9;

// --- Sensor Constants & Tuning ---
const uint8_t BH1750_ADDR          = 0x23;
const uint8_t BH1750_CONT_HIGH_RES = 0x10;

const unsigned long WARMUP_MS           = 5000UL;   // 5s desk test (use 30-60s for real PIR settle)
const unsigned long MIC_WINDOW_MS       = 50UL;     // 20 Hz acoustic amplitude windows
const unsigned long ULTRASONIC_MS       = 150UL;    // ~6.7 Hz distance sampling
const unsigned long LIGHT_MS            = 250UL;    // 4 Hz lux sampling
const unsigned long TELEMETRY_MS        = 1000UL;   // 1 Hz heartbeat JSON telemetry
const unsigned long EVENT_COOLDOWN_MS   = 500UL;    // Prevent event flooding on bursts

const unsigned long ECHO_TIMEOUT_US     = 25000UL;  // ~4.28 m max round-trip
const float SPEED_OF_SOUND_CM_PER_US    = 0.0343f;
const float MIN_VALID_CM                = 2.0f;
const float MAX_VALID_CM                = 400.0f;

const int   SOUND_EVENT_P2P_THRESH      = 200;      // Adjust from your Lesson 3 quiet baseline
const float LIGHT_EVENT_DELTA_THRESH    = 25.0f;    // Adjust from your Lesson 4 room baseline

// --- State Machine ---
enum SystemState {
  STATE_WARMUP,
  STATE_MONITORING,
  STATE_DEGRADED
};

SystemState currentState = STATE_WARMUP;

// --- PIR Interrupt State (shared with ISR) ---
volatile bool pirEdgeFlag = false;
volatile int  pirIsrLevel = LOW;

void IRAM_ATTR onPirChange() {
  pirIsrLevel = digitalRead(PIR_PIN);
  pirEdgeFlag = true;
}

// --- Ultrasonic Median Filter & Health ---
const int DIST_WIN = 5;
float distSamples[DIST_WIN];
int   distCount = 0;
int   distIdx   = 0;
float latestMedianCm = 0.0f;
bool  hasValidDist   = false;
int   ultrasonicFailStreak = 0;
bool  ultrasonicOk   = true;

// --- Microphone Rolling Window State ---
unsigned long micWinStartMs = 0;
int  micMin = 4095;
int  micMax = 0;
bool micDoSawHigh = false;
int  latestSoundP2p = 0;
bool latestSoundDo  = false;
unsigned long lastSoundEventMs = 0;

// --- BH1750 Light State & Health ---
bool  bh1750Ok      = false;
bool  hasValidLux   = false;
float latestLux     = 0.0f;
float baselineLux   = -1.0f;
int   lightFailStreak = 0;
unsigned long lastLightEventMs = 0;

// --- Scheduler Timers & Counters ---
unsigned long bootMs           = 0;
unsigned long lastUltrasonicMs = 0;
unsigned long lastLightMs      = 0;
unsigned long lastTelemetryMs  = 0;
unsigned long sequenceId       = 0;

// --- Helpers ---
const char *stateToStr(SystemState s) {
  switch (s) {
    case STATE_WARMUP:     return "WARMUP";
    case STATE_MONITORING: return "MONITORING";
    case STATE_DEGRADED:   return "DEGRADED";
    default:               return "UNKNOWN";
  }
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

void emitJson(const char *msgType, const char *eventLabel, bool pirActive, unsigned long nowMs) {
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

  char jsonBuf[384];
  snprintf(
    jsonBuf, sizeof(jsonBuf),
    "{\"schema_version\":\"1.0\",\"msg_type\":\"%s\",\"event\":%s,"
    "\"device_id\":\"%s\",\"location\":\"%s\",\"uptime_ms\":%lu,"
    "\"sequence_id\":%lu,\"state\":\"%s\",\"pir\":%s,"
    "\"distance_cm\":%s,\"light_lux\":%s,\"sound_level_raw\":%d,"
    "\"sound_do\":%s,\"health\":{\"ultrasonic_ok\":%s,\"bh1750_ok\":%s}}",
    msgType, eventField, DEVICE_ID, LOCATION, nowMs, sequenceId,
    stateToStr(currentState),
    pirActive ? "true" : "false",
    distStr, luxStr, latestSoundP2p,
    latestSoundDo ? "true" : "false",
    ultrasonicOk ? "true" : "false",
    bh1750Ok ? "true" : "false"
  );

  Serial.println(jsonBuf);
}

void printBootBanner() {
  Serial.println("========================================");
  Serial.printf("FW_NAME=%s FW_VERSION=%s\n", FW_NAME, FW_VERSION);
  Serial.printf("BUILD_DATE=%s BUILD_TIME=%s\n", __DATE__, __TIME__);
  Serial.printf("FQBN=%s FREE_HEAP=%u\n", FQBN_STR, ESP.getFreeHeap());
  Serial.printf("PINS: PIR=%d TRIG=%d ECHO=%d MIC_AO=%d MIC_DO=%d SDA=%d SCL=%d\n",
                PIR_PIN, TRIG_PIN, ECHO_PIN, MIC_AO_PIN, MIC_DO_PIN, I2C_SDA_PIN, I2C_SCL_PIN);
  Serial.println("STATUS=READY");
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

  printBootBanner();
  if (!bh1750Ok) {
    Serial.println("WARN: BH1750 not detected at boot (will retry automatically)");
  }

  bootMs = millis();
  micWinStartMs = bootMs;
}

void loop() {
  unsigned long nowMs = millis();

  // 1. Update System State Machine
  if (currentState == STATE_WARMUP && (nowMs - bootMs >= WARMUP_MS)) {
    currentState = (bh1750Ok && ultrasonicOk) ? STATE_MONITORING : STATE_DEGRADED;
  } else if (currentState != STATE_WARMUP) {
    currentState = (bh1750Ok && ultrasonicOk) ? STATE_MONITORING : STATE_DEGRADED;
  }

  // 2. Service PIR Hardware Interrupt Flag (atomic copy)
  bool pirEdge = false;
  int  pirLevel = LOW;
  noInterrupts();
  pirEdge = pirEdgeFlag;
  pirEdgeFlag = false;
  pirLevel = pirIsrLevel;
  interrupts();
  bool pirActive = (pirLevel == HIGH);

  if (pirEdge && currentState != STATE_WARMUP) {
    emitJson("event", pirActive ? "PIR_MOTION_START" : "PIR_MOTION_END", pirActive, nowMs);
  }

  // 3. Continuous Microphone Sampling -> 50 ms Peak-to-Peak Window
  int micRaw = analogRead(MIC_AO_PIN);
  if (micRaw < micMin) micMin = micRaw;
  if (micRaw > micMax) micMax = micRaw;
  if (digitalRead(MIC_DO_PIN) == HIGH) micDoSawHigh = true;

  if (nowMs - micWinStartMs >= MIC_WINDOW_MS) {
    latestSoundP2p = (micMax >= micMin) ? (micMax - micMin) : 0;
    latestSoundDo  = micDoSawHigh;

    if (currentState != STATE_WARMUP &&
        (latestSoundP2p >= SOUND_EVENT_P2P_THRESH || latestSoundDo) &&
        (nowMs - lastSoundEventMs >= EVENT_COOLDOWN_MS)) {
      lastSoundEventMs = nowMs;
      emitJson("event", "SOUND_EVENT", pirActive, nowMs);
    }

    micWinStartMs = nowMs;
    micMin = 4095;
    micMax = 0;
    micDoSawHigh = false;
  }

  // 4. Ultrasonic Sampling (150 ms interval)
  if (nowMs - lastUltrasonicMs >= ULTRASONIC_MS) {
    lastUltrasonicMs = nowMs;
    float cm = readUltrasonicCm();
    if (cm > 0.0f) {
      distSamples[distIdx] = cm;
      distIdx = (distIdx + 1) % DIST_WIN;
      if (distCount < DIST_WIN) distCount++;
      latestMedianCm = computeMedian(distSamples, distCount);
      hasValidDist = true;
      ultrasonicFailStreak = 0;
      ultrasonicOk = true;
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
      bh1750Ok = initBH1750(); // Attempt periodic auto-recovery
    }
    if (bh1750Ok && readBH1750Lux(lux)) {
      latestLux = lux;
      hasValidLux = true;
      lightFailStreak = 0;

      if (baselineLux < 0.0f) baselineLux = lux;
      float deltaLux = lux - baselineLux;
      if (currentState != STATE_WARMUP &&
          fabsf(deltaLux) >= LIGHT_EVENT_DELTA_THRESH &&
          (nowMs - lastLightEventMs >= EVENT_COOLDOWN_MS)) {
        lastLightEventMs = nowMs;
        emitJson("event", "LIGHT_CHANGE", pirActive, nowMs);
      }
      baselineLux = (0.9f * baselineLux) + (0.1f * lux);
    } else {
      lightFailStreak++;
      if (lightFailStreak >= 5) {
        hasValidLux = false;
        bh1750Ok = false;
      }
    }
  }

  // 6. Periodic 1 Hz Heartbeat Telemetry
  if (nowMs - lastTelemetryMs >= TELEMETRY_MS) {
    lastTelemetryMs = nowMs;
    emitJson("telemetry", nullptr, pirActive, nowMs);
  }
}
