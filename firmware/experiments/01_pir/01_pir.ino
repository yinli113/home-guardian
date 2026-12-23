// TillYes Home Guardian — Phase 1, Lesson 1: PIR Motion Detection
// Hardware: YD-ESP32-S3 (ESP32-S3-N16R8, IN-OUT bridged) + HC-SR501 PIR
// Wiring:   5Vin -> VCC | GPIO 4 -> OUT (3.3V logic) | GND -> GND

#ifndef BUILD_GIT_SHA
#define BUILD_GIT_SHA "untagged"
#endif

constexpr char FW_NAME[] = "01_pir";
constexpr char FW_VERSION[] = "0.1.0";
constexpr char TARGET_FQBN[] =
    "esp32:esp32:esp32s3:FlashSize=16M,PSRAM=opi,CDCOnBoot=default";

constexpr uint8_t PIR_PIN = 4;               // Safe GPIO on ESP32-S3 N16R8
constexpr uint32_t SERIAL_BAUD = 115200;     // USB-to-UART COM port speed
constexpr unsigned long WARMUP_MS = 30000UL; // 30 s PIR stabilisation window
constexpr unsigned long POLL_INTERVAL_MS = 50UL; // Non-blocking 20 Hz poll

// Runtime state variables
bool previousMotion = false;
bool warmupComplete = false;
unsigned long bootMs = 0;
unsigned long lastPollMs = 0;
unsigned long lastEdgeMs = 0;
unsigned long motionEventCount = 0;

void printBootBanner(bool initialState) {
  Serial.println();
  Serial.println("========================================");
  Serial.println("TillYes Home Guardian — Boot Provenance");
  Serial.print("FW_NAME:     ");
  Serial.println(FW_NAME);
  Serial.print("FW_VERSION:  ");
  Serial.println(FW_VERSION);
  Serial.print("GIT_SHA:     ");
  Serial.println(BUILD_GIT_SHA);
  Serial.print("BUILT:       ");
  Serial.print(__DATE__);
  Serial.print(" ");
  Serial.println(__TIME__);
  Serial.print("FQBN:        ");
  Serial.println(TARGET_FQBN);
  Serial.print("PIR_PIN:     GPIO ");
  Serial.print(PIR_PIN);
  Serial.println(" (INPUT)");
  Serial.print("WARMUP_MS:   ");
  Serial.println(WARMUP_MS);
  Serial.print("INIT_STATE:  ");
  Serial.println(initialState ? "HIGH" : "LOW");
  Serial.println("========================================");
}

void setup() {
  Serial.begin(SERIAL_BAUD);
  // One-time startup pause so Serial Monitor over COM catches the boot banner
  delay(500);

  // BISS0001 drives OUT as push-pull 3.3V logic, so no internal pull resistor
  pinMode(PIR_PIN, INPUT);

  previousMotion = (digitalRead(PIR_PIN) == HIGH);
  bootMs = millis();
  lastEdgeMs = bootMs;
  lastPollMs = bootMs;

  printBootBanner(previousMotion);
  Serial.print("[t=");
  Serial.print(bootMs);
  Serial.println(" ms] [WARMUP] Stabilising PIR for 30 s. Edges tagged [WARMUP].");
}

void loop() {
  const unsigned long nowMs = millis();

  // Rollover-safe non-blocking polling interval gate
  if (nowMs - lastPollMs < POLL_INTERVAL_MS) {
    return;
  }
  lastPollMs = nowMs;

  // Announce warm-up completion exactly once
  if (!warmupComplete && (nowMs - bootMs >= WARMUP_MS)) {
    warmupComplete = true;
    Serial.print("[t=");
    Serial.print(nowMs);
    Serial.println(" ms] [READY] Warm-up complete (30 s elapsed). Tracking motion edges.");
  }

  const bool currentMotion = (digitalRead(PIR_PIN) == HIGH);

  // Emit output only on state transitions (rising or falling edges)
  if (currentMotion != previousMotion) {
    const unsigned long durationMs = nowMs - lastEdgeMs;
    lastEdgeMs = nowMs;
    previousMotion = currentMotion;

    const char* phaseTag = warmupComplete ? "EVENT" : "WARMUP";

    if (currentMotion) {
      if (warmupComplete) {
        motionEventCount++;
      }
      Serial.print("[t=");
      Serial.print(nowMs);
      Serial.print(" ms] [");
      Serial.print(phaseTag);
      Serial.print("] RISING_EDGE (LOW -> HIGH) | motion=DETECTED | quiet_for_ms=");
      Serial.print(durationMs);
      Serial.print(" | events=");
      Serial.println(motionEventCount);
    } else {
      Serial.print("[t=");
      Serial.print(nowMs);
      Serial.print(" ms] [");
      Serial.print(phaseTag);
      Serial.print("] FALLING_EDGE (HIGH -> LOW) | motion=CLEARED | active_for_ms=");
      Serial.print(durationMs);
      Serial.print(" | events=");
      Serial.println(motionEventCount);
    }
  }
}
