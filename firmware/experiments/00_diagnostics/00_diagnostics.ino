// TillYes Home Guardian — Wiring Diagnostics (uses the ESP32 as a simple voltmeter)
// Probe wire: breadboard (+) rail -> GPIO 11 (top header, right next to GPIO 10).
// Safe: GPIO 11 only reads the 3.3V rail (never connect this probe to 5V!).

#include <Wire.h>

#define FW_NAME    "00_diagnostics"
#define FW_VERSION "0.1.0"

const int RAIL_PROBE_PIN = 11; // ADC2_CH0 — fine because Wi-Fi is off in this sketch
const int PIR_PIN    = 4;
const int TRIG_PIN   = 5;
const int ECHO_PIN   = 6;
const int MIC_DO_PIN = 7;
const int SDA_PIN    = 8;
const int SCL_PIN    = 9;
const int MIC_AO_PIN = 10;

unsigned long lastReportMs = 0;

void setup() {
  Serial.begin(115200);
  delay(1000);
  pinMode(PIR_PIN, INPUT);
  pinMode(TRIG_PIN, OUTPUT);
  pinMode(ECHO_PIN, INPUT);
  pinMode(MIC_DO_PIN, INPUT);
  digitalWrite(TRIG_PIN, LOW);
  analogReadResolution(12);
  Wire.begin(SDA_PIN, SCL_PIN);

  Serial.println("========================================");
  Serial.printf("FW_NAME=%s FW_VERSION=%s\n", FW_NAME, FW_VERSION);
  Serial.printf("BUILD_DATE=%s BUILD_TIME=%s\n", __DATE__, __TIME__);
  Serial.println("PROBE: (+) rail -> GPIO 11");
  Serial.println("========================================");
}

void loop() {
  unsigned long nowMs = millis();
  if (nowMs - lastReportMs < 1000) return;
  lastReportMs = nowMs;

  // 1. (+) rail voltage (ADC saturates near ~3100 mV, so >= 2800 means "3.3V present")
  uint32_t railMv = analogReadMilliVolts(RAIL_PROBE_PIN);
  const char *railVerdict = (railMv >= 2800) ? "OK_3V3"
                          : (railMv <= 300)  ? "DEAD_0V"
                          : "WEAK_OR_FLOATING";

  // 2. I2C bus scan (BH1750 should answer at 0x23, or 0x5C if ADDR is HIGH)
  int i2cFound = 0;
  int firstAddr = -1;
  for (uint8_t addr = 1; addr < 127; addr++) {
    Wire.beginTransmission(addr);
    if (Wire.endTransmission() == 0) {
      if (firstAddr < 0) firstAddr = addr;
      i2cFound++;
    }
  }

  // 3. Ultrasonic raw echo time
  digitalWrite(TRIG_PIN, LOW);
  delayMicroseconds(2);
  digitalWrite(TRIG_PIN, HIGH);
  delayMicroseconds(10);
  digitalWrite(TRIG_PIN, LOW);
  unsigned long echoUs = pulseIn(ECHO_PIN, HIGH, 30000UL);

  // 4. Microphone 50 ms peak-to-peak + DO
  int micMin = 4095, micMax = 0;
  unsigned long t0 = millis();
  while (millis() - t0 < 50) {
    int v = analogRead(MIC_AO_PIN);
    if (v < micMin) micMin = v;
    if (v > micMax) micMax = v;
  }

  Serial.printf(
    "rail_mv=%lu (%s) | i2c_devices=%d first=0x%02X | echo_us=%lu | mic_p2p=%d mic_do=%d | pir=%d\n",
    (unsigned long)railMv, railVerdict,
    i2cFound, (firstAddr < 0 ? 0 : firstAddr),
    echoUs,
    micMax - micMin, digitalRead(MIC_DO_PIN),
    digitalRead(PIR_PIN)
  );
}
