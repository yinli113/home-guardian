// TillYes Home Guardian — Phase 4, Step 2: Local-LAN-Only Event-Triggered Camera Snapshot Node
// Hardware: Freenove ESP32-S3 WROOM CAM (ESP32-S3-WROOM-1 N8R8: 8 MB Quad Flash + 8 MB OPI PSRAM)
// Camera:   Onboard DVP module (CAMERA_MODEL_ESP32S3_EYE pinout; sensor PID detected at runtime)
// Network:  2.4 GHz Wi-Fi + UTC NTP + Local Mosquitto MQTT LWT + Local-LAN-Only HTTP (/health, /capture)
// Privacy:  Single-frame on-demand JPEG only (NO continuous MJPEG stream, NO SD recording, LAN-only).

#include "esp_camera.h"
#include "img_converters.h"
#include "esp_http_server.h"
#include <WiFi.h>
#include <PubSubClient.h>
#include <time.h>

#if __has_include("secrets.h")
  #include "secrets.h"
#else
  #error "Missing secrets.h! Copy secrets.h.example to secrets.h and enter your Wi-Fi & broker IP."
#endif

#ifndef BUILD_GIT_SHA
#define BUILD_GIT_SHA "untagged"
#endif

constexpr char FW_NAME[]     = "09_cam_snapshot";
constexpr char FW_VERSION[]  = "0.1.1";
constexpr char TARGET_FQBN[] = "esp32:esp32:esp32s3:FlashSize=8M,PartitionScheme=default_8MB,PSRAM=opi,CDCOnBoot=default";

constexpr char DEVICE_ID[]      = "cam01";
constexpr char LOCATION[]       = "livingroom";
constexpr char MQTT_CLIENT_ID[] = "tillyes-livingroom-cam01";
constexpr char TOPIC_STATUS[]   = "home/livingroom/cam01/status";
constexpr uint16_t HTTP_PORT    = 80;

// --- Verified Freenove ESP32-S3 WROOM CAM Pin Map (CAMERA_MODEL_ESP32S3_EYE) ---
// Zero conflicts with Quad Flash (26-32), OPI PSRAM (35-37), USB-OTG (19-20), or UART0 (43-44).
constexpr int CAM_PIN_PWDN  = -1;
constexpr int CAM_PIN_RESET = -1;
constexpr int CAM_PIN_XCLK  = 15;
constexpr int CAM_PIN_SIOD  = 4;
constexpr int CAM_PIN_SIOC  = 5;
constexpr int CAM_PIN_Y9    = 16;
constexpr int CAM_PIN_Y8    = 17;
constexpr int CAM_PIN_Y7    = 18;
constexpr int CAM_PIN_Y6    = 12;
constexpr int CAM_PIN_Y5    = 10;
constexpr int CAM_PIN_Y4    = 8;
constexpr int CAM_PIN_Y3    = 9;
constexpr int CAM_PIN_Y2    = 11;
constexpr int CAM_PIN_VSYNC = 6;
constexpr int CAM_PIN_HREF  = 7;
constexpr int CAM_PIN_PCLK  = 13;

// Onboard blue status LED (free GPIO; pulses briefly ONLY while capturing a snapshot)
constexpr int PRIVACY_LED_PIN = 2;

// --- Camera Settings (640x480 VGA matches YOLO 640-px input cleanly while keeping JPEG ~20-45 KB) ---
constexpr framesize_t CAM_FRAMESIZE = FRAMESIZE_VGA;
constexpr char CAM_FRAMESIZE_NAME[] = "VGA_640x480";
constexpr int CAM_HW_JPEG_QUALITY   = 12; // Hardware JPEG scale (0-63; lower = sharper)
constexpr uint8_t CAM_SW_JPEG_QUALITY = 80; // Software frame2jpg scale (1-100; higher = sharper)

// --- Network & Scheduler Timings ---
constexpr unsigned long WIFI_RETRY_MS      = 10000UL;
constexpr unsigned long MQTT_RETRY_MS      = 5000UL;
constexpr unsigned long SERIAL_HEARTBEAT_MS = 30000UL;
constexpr char NTP_SERVER_1[]              = "pool.ntp.org";
constexpr char NTP_SERVER_2[]              = "time.google.com";
constexpr time_t MIN_VALID_EPOCH           = 1700000000L;

// --- Runtime State ---
WiFiClient    wifiClient;
PubSubClient  mqttClient(wifiClient);
httpd_handle_t httpServer = nullptr;

bool          cameraOk           = false;
uint16_t      cameraPid          = 0;
const char   *cameraSensorName   = "UNKNOWN";
const char   *cameraPixelMode    = "NONE";
bool          wasWifiConnected   = false;
bool          ntpConfigured      = false;
bool          publishedNtpOnline = false;

unsigned long lastWifiRetryMs    = 0;
unsigned long lastMqttRetryMs    = 0;
unsigned long lastHeartbeatMs    = 0;

volatile unsigned long captureCount      = 0;
volatile unsigned long captureFailCount  = 0;
volatile unsigned long lastCaptureDurMs  = 0;
volatile size_t        lastCaptureBytes  = 0;

const char *pidToSensorName(uint16_t pid) {
  switch (pid) {
    case OV2640_PID:   return "OV2640";
    case OV3660_PID:   return "OV3660";
    case OV5640_PID:   return "OV5640";
    case OV7725_PID:   return "OV7725";
    case OV7670_PID:   return "OV7670";
    case GC2145_PID:   return "GC2145";
    case GC032A_PID:   return "GC032A";
    case GC0308_PID:   return "GC0308";
    case BF3005_PID:   return "BF3005";
    case BF20A6_PID:   return "BF20A6";
    case SC030IOT_PID: return "SC030IOT";
    case SC031GS_PID:  return "SC031GS";
    case NT99141_PID:  return "NT99141";
    default:           return "OTHER";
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

bool initCamera() {
  if (!psramFound()) {
    Serial.println("ERROR: OPI PSRAM not detected! Verify FQBN includes PSRAM=opi.");
    return false;
  }

  camera_config_t config = {};
  config.ledc_channel = LEDC_CHANNEL_0;
  config.ledc_timer   = LEDC_TIMER_0;
  config.pin_d0       = CAM_PIN_Y2;
  config.pin_d1       = CAM_PIN_Y3;
  config.pin_d2       = CAM_PIN_Y4;
  config.pin_d3       = CAM_PIN_Y5;
  config.pin_d4       = CAM_PIN_Y6;
  config.pin_d5       = CAM_PIN_Y7;
  config.pin_d6       = CAM_PIN_Y8;
  config.pin_d7       = CAM_PIN_Y9;
  config.pin_xclk     = CAM_PIN_XCLK;
  config.pin_pclk     = CAM_PIN_PCLK;
  config.pin_vsync    = CAM_PIN_VSYNC;
  config.pin_href     = CAM_PIN_HREF;
  config.pin_sccb_sda = CAM_PIN_SIOD;
  config.pin_sccb_scl = CAM_PIN_SIOC;
  config.pin_pwdn     = CAM_PIN_PWDN;
  config.pin_reset    = CAM_PIN_RESET;

  config.xclk_freq_hz = 20000000;
  config.pixel_format = PIXFORMAT_JPEG;
  config.frame_size   = CAM_FRAMESIZE;
  config.jpeg_quality = CAM_HW_JPEG_QUALITY;
  config.fb_count     = 2;                  // Double-buffered in 8 MB OPI PSRAM
  config.fb_location  = CAMERA_FB_IN_PSRAM; // Keep internal SRAM free for Wi-Fi/HTTP/MQTT
  config.grab_mode    = CAMERA_GRAB_LATEST; // Always discard stale queued frames before capture

  esp_err_t err = esp_camera_init(&config);
  if (err == ESP_ERR_NOT_SUPPORTED) {
    // Sensors without hardware JPEG (e.g., GC0308, GC2145, OV7725) output raw RGB565;
    // ESP32-S3 encodes to JPEG in software via frame2jpg() on demand.
    Serial.println("[CAM] Hardware JPEG not supported on this sensor -> falling back to RGB565 + SW JPEG");
    config.pixel_format = PIXFORMAT_RGB565;
    config.xclk_freq_hz = 16000000; // Conservative clock for raw VGA sensors over DVP
    err = esp_camera_init(&config);
    if (err == ESP_OK) {
      cameraPixelMode = "RGB565_SW_JPEG";
    }
  } else if (err == ESP_OK) {
    cameraPixelMode = "HW_JPEG";
  }

  if (err != ESP_OK) {
    Serial.printf("ERROR: esp_camera_init failed with err=0x%x\n", err);
    return false;
  }

  sensor_t *s = esp_camera_sensor_get();
  if (s != nullptr) {
    cameraPid        = s->id.PID;
    cameraSensorName = pidToSensorName(cameraPid);

    // Standard Espressif orientation/color adjustment for OV3660 modules
    if (s->id.PID == OV3660_PID) {
      s->set_vflip(s, 1);
      s->set_brightness(s, 1);
      s->set_saturation(s, -2);
    }
  }

  // Warm up AEC/AWB with one throwaway capture and verify DMA + JPEG path works cleanly
  camera_fb_t *warmupFb = esp_camera_fb_get();
  if (warmupFb == nullptr) {
    Serial.println("ERROR: Camera warm-up frame grab returned nullptr");
    return false;
  }
  Serial.printf("[CAM] Warm-up frame OK (%u bytes, %ux%u, fmt=%d)\n",
                (unsigned)warmupFb->len, warmupFb->width, warmupFb->height, (int)warmupFb->format);
  esp_camera_fb_return(warmupFb);
  return true;
}

// --- Local-LAN-Only HTTP Handlers ---
static esp_err_t healthHandler(httpd_req_t *req) {
  time_t epochNow = 0;
  char isoBuf[32];
  bool ntpSynced = formatUtcIso(isoBuf, sizeof(isoBuf), epochNow);

  char respBuf[576];
  int len = snprintf(
    respBuf, sizeof(respBuf),
    "{\"device_id\":\"%s\",\"location\":\"%s\",\"fw_name\":\"%s\",\"fw_version\":\"%s\","
    "\"git_sha\":\"%s\",\"camera_ok\":%s,\"sensor\":\"%s\",\"sensor_pid\":\"0x%04x\","
    "\"pixel_mode\":\"%s\",\"framesize\":\"%s\",\"ip\":\"%s\",\"rssi_dbm\":%d,\"uptime_ms\":%lu,"
    "\"ntp_synced\":%s,\"utc_iso8601\":%s,\"psram_free_bytes\":%u,\"heap_free_bytes\":%u,"
    "\"capture_count\":%lu,\"capture_fail_count\":%lu,\"last_capture_ms\":%lu,"
    "\"last_capture_bytes\":%u}",
    DEVICE_ID, LOCATION, FW_NAME, FW_VERSION, BUILD_GIT_SHA,
    cameraOk ? "true" : "false",
    cameraSensorName, cameraPid, cameraPixelMode, CAM_FRAMESIZE_NAME,
    WiFi.localIP().toString().c_str(), WiFi.RSSI(), millis(),
    ntpSynced ? "true" : "false", isoBuf,
    ESP.getFreePsram(), ESP.getFreeHeap(),
    (unsigned long)captureCount, (unsigned long)captureFailCount,
    (unsigned long)lastCaptureDurMs, (unsigned)lastCaptureBytes
  );

  httpd_resp_set_type(req, "application/json");
  httpd_resp_set_hdr(req, "Cache-Control", "no-store");
  return httpd_resp_send(req, respBuf, len);
}

static esp_err_t captureHandler(httpd_req_t *req) {
  if (!cameraOk) {
    httpd_resp_send_err(req, HTTPD_500_INTERNAL_SERVER_ERROR, "Camera not initialized");
    return ESP_FAIL;
  }

  const unsigned long startMs = millis();
  digitalWrite(PRIVACY_LED_PIN, HIGH); // Visual indicator while snapshot is taken

  camera_fb_t *fb = esp_camera_fb_get();
  if (fb == nullptr) {
    digitalWrite(PRIVACY_LED_PIN, LOW);
    captureFailCount++;
    Serial.printf("[t=%lu ms] [HTTP] /capture FAILED (fb=nullptr)\n", millis());
    httpd_resp_send_err(req, HTTPD_500_INTERNAL_SERVER_ERROR, "Camera capture failed");
    return ESP_FAIL;
  }

  uint8_t *jpgBuf = nullptr;
  size_t   jpgLen = 0;
  bool     needFreeJpg = false;

  if (fb->format == PIXFORMAT_JPEG) {
    jpgBuf = fb->buf;
    jpgLen = fb->len;
  } else {
    bool ok = frame2jpg(fb, CAM_SW_JPEG_QUALITY, &jpgBuf, &jpgLen);
    // Return DMA frame buffer immediately once encoded into JPEG buffer
    esp_camera_fb_return(fb);
    fb = nullptr;
    if (!ok || jpgBuf == nullptr || jpgLen == 0) {
      digitalWrite(PRIVACY_LED_PIN, LOW);
      captureFailCount++;
      Serial.printf("[t=%lu ms] [HTTP] /capture FAILED (frame2jpg error)\n", millis());
      httpd_resp_send_err(req, HTTPD_500_INTERNAL_SERVER_ERROR, "JPEG encode failed");
      return ESP_FAIL;
    }
    needFreeJpg = true;
  }

  const unsigned long captureMs = millis() - startMs;

  char captureMsHeader[16];
  snprintf(captureMsHeader, sizeof(captureMsHeader), "%lu", captureMs);

  httpd_resp_set_type(req, "image/jpeg");
  httpd_resp_set_hdr(req, "Cache-Control", "no-store, no-cache, must-revalidate");
  httpd_resp_set_hdr(req, "X-Home-Guardian-Device", DEVICE_ID);
  httpd_resp_set_hdr(req, "X-Home-Guardian-Sensor", cameraSensorName);
  httpd_resp_set_hdr(req, "X-Home-Guardian-Pixel-Mode", cameraPixelMode);
  httpd_resp_set_hdr(req, "X-Capture-Ms", captureMsHeader);

  esp_err_t res = httpd_resp_send(req, (const char *)jpgBuf, jpgLen);

  // CRITICAL: Always free/return buffers immediately after sending
  if (fb != nullptr) {
    esp_camera_fb_return(fb);
  }
  if (needFreeJpg && jpgBuf != nullptr) {
    free(jpgBuf);
  }
  digitalWrite(PRIVACY_LED_PIN, LOW);

  if (res == ESP_OK) {
    captureCount++;
    lastCaptureDurMs = captureMs;
    lastCaptureBytes = jpgLen;
    Serial.printf("[t=%lu ms] [HTTP] GET /capture -> 200 OK | %u bytes | %lu ms | mode=%s | total=%lu\n",
                  millis(), (unsigned)jpgLen, captureMs, cameraPixelMode, (unsigned long)captureCount);
  } else {
    captureFailCount++;
    Serial.printf("[t=%lu ms] [HTTP] GET /capture -> send err=0x%x\n", millis(), res);
  }
  return res;
}

bool startLocalHttpServer() {
  if (httpServer != nullptr) {
    return true;
  }

  httpd_config_t config = HTTPD_DEFAULT_CONFIG();
  config.server_port    = HTTP_PORT;
  config.max_uri_handlers = 4;

  esp_err_t err = httpd_start(&httpServer, &config);
  if (err != ESP_OK) {
    Serial.printf("ERROR: httpd_start failed err=0x%x\n", err);
    return false;
  }

  static const httpd_uri_t healthUri = {
    .uri      = "/health",
    .method   = HTTP_GET,
    .handler  = healthHandler,
    .user_ctx = nullptr
  };
  static const httpd_uri_t captureUri = {
    .uri      = "/capture",
    .method   = HTTP_GET,
    .handler  = captureHandler,
    .user_ctx = nullptr
  };

  httpd_register_uri_handler(httpServer, &healthUri);
  httpd_register_uri_handler(httpServer, &captureUri);
  Serial.printf("[HTTP] Local LAN snapshot server listening on http://%s:%u (/health, /capture)\n",
                WiFi.localIP().toString().c_str(), HTTP_PORT);
  return true;
}

void publishOnlineStatus() {
  time_t epochNow = 0;
  char isoBuf[32];
  bool ntpSynced = formatUtcIso(isoBuf, sizeof(isoBuf), epochNow);

  const String ipStr = WiFi.localIP().toString();
  char statusBuf[576];
  snprintf(
    statusBuf, sizeof(statusBuf),
    "{\"device_id\":\"%s\",\"location\":\"%s\",\"status\":\"online\","
    "\"fw_name\":\"%s\",\"fw_version\":\"%s\",\"ip\":\"%s\","
    "\"capture_url\":\"http://%s/capture\",\"health_url\":\"http://%s/health\","
    "\"camera_ok\":%s,\"sensor\":\"%s\",\"pixel_mode\":\"%s\",\"framesize\":\"%s\","
    "\"rssi_dbm\":%d,\"psram_free_bytes\":%u,\"ntp_synced\":%s,\"utc_iso8601\":%s}",
    DEVICE_ID, LOCATION, FW_NAME, FW_VERSION,
    ipStr.c_str(), ipStr.c_str(), ipStr.c_str(),
    cameraOk ? "true" : "false",
    cameraSensorName, cameraPixelMode, CAM_FRAMESIZE_NAME,
    WiFi.RSSI(), ESP.getFreePsram(),
    ntpSynced ? "true" : "false", isoBuf
  );

  // Retained=true so Mac YOLO worker & DuckDB Bronze/Silver immediately see cam01 online + LAN IP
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
    Serial.printf("[t=%lu ms] [WIFI] CONNECTED | ip=%s | rssi=%d dBm\n",
                  nowMs, WiFi.localIP().toString().c_str(), WiFi.RSSI());
    if (!ntpConfigured) {
      configTime(0, 0, NTP_SERVER_1, NTP_SERVER_2);
      ntpConfigured = true;
      Serial.printf("[t=%lu ms] [NTP] Requested UTC sync\n", nowMs);
    }
    startLocalHttpServer();
  } else if (!wifiConnected && wasWifiConnected) {
    wasWifiConnected = false;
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
    // Refresh retained status once after NTP sync completes so UTC timestamp is populated
    if (!publishedNtpOnline && time(nullptr) >= MIN_VALID_EPOCH) {
      publishOnlineStatus();
    }
    return;
  }

  if (nowMs - lastMqttRetryMs >= MQTT_RETRY_MS) {
    lastMqttRetryMs = nowMs;
    const char *lwtPayload =
      "{\"device_id\":\"cam01\",\"location\":\"livingroom\",\"status\":\"offline\"}";
    Serial.printf("[t=%lu ms] [MQTT] Connecting to %s:%u...\n",
                  nowMs, MQTT_BROKER_HOST, MQTT_BROKER_PORT);

    bool ok = mqttClient.connect(
      MQTT_CLIENT_ID,
      TOPIC_STATUS,
      1,
      true,
      lwtPayload
    );

    if (ok) {
      Serial.printf("[t=%lu ms] [MQTT] CONNECTED (LWT armed on %s)\n", nowMs, TOPIC_STATUS);
      publishedNtpOnline = false;
      publishOnlineStatus();
    } else {
      Serial.printf("[t=%lu ms] [MQTT] Connect failed, rc=%d (retry in %lu ms)\n",
                    nowMs, mqttClient.state(), MQTT_RETRY_MS);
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
  Serial.printf("CAM_PINS:    SIOD=%d SIOC=%d XCLK=%d PCLK=%d VSYNC=%d HREF=%d "
                "Y2..Y9=%d,%d,%d,%d,%d,%d,%d,%d LED=%d\n",
                CAM_PIN_SIOD, CAM_PIN_SIOC, CAM_PIN_XCLK, CAM_PIN_PCLK,
                CAM_PIN_VSYNC, CAM_PIN_HREF,
                CAM_PIN_Y2, CAM_PIN_Y3, CAM_PIN_Y4, CAM_PIN_Y5,
                CAM_PIN_Y6, CAM_PIN_Y7, CAM_PIN_Y8, CAM_PIN_Y9,
                PRIVACY_LED_PIN);
  Serial.printf("CAM_INIT:    %s | SENSOR=%s (PID=0x%04x) | MODE=%s | SIZE=%s\n",
                cameraOk ? "OK" : "FAILED",
                cameraSensorName, cameraPid, cameraPixelMode, CAM_FRAMESIZE_NAME);
  Serial.printf("PSRAM:       found=%s | total=%u B | free=%u B\n",
                psramFound() ? "true" : "false", ESP.getPsramSize(), ESP.getFreePsram());
  Serial.printf("FREE_HEAP:   %u bytes\n", ESP.getFreeHeap());
  Serial.println("========================================");
}

void setup() {
  Serial.begin(115200);
  delay(1000);

  pinMode(PRIVACY_LED_PIN, OUTPUT);
  digitalWrite(PRIVACY_LED_PIN, LOW);

  cameraOk = initCamera();

  WiFi.mode(WIFI_STA);
  WiFi.setAutoReconnect(true);
  WiFi.setSleep(false); // Keep LAN /capture latency crisp (<150 ms)

  mqttClient.setServer(MQTT_BROKER_HOST, MQTT_BROKER_PORT);
  mqttClient.setBufferSize(1024);
  mqttClient.setKeepAlive(15);

  printBootBanner();

  lastWifiRetryMs = millis();
  lastHeartbeatMs = lastWifiRetryMs;
  Serial.printf("[t=%lu ms] [WIFI] Connecting to SSID=\"%s\"...\n", lastWifiRetryMs, WIFI_SSID);
  WiFi.begin(WIFI_SSID, WIFI_PASSWORD);
}

void loop() {
  const unsigned long nowMs = millis();
  serviceNetwork(nowMs);

  if (nowMs - lastHeartbeatMs >= SERIAL_HEARTBEAT_MS) {
    lastHeartbeatMs = nowMs;
    Serial.printf("[t=%lu ms] [HB] wifi=%s ip=%s rssi=%d mqtt=%s cam=%s captures=%lu psram_free=%u\n",
                  nowMs,
                  (WiFi.status() == WL_CONNECTED) ? "up" : "down",
                  WiFi.localIP().toString().c_str(),
                  (WiFi.status() == WL_CONNECTED) ? WiFi.RSSI() : 0,
                  mqttClient.connected() ? "up" : "down",
                  cameraOk ? cameraSensorName : "ERR",
                  (unsigned long)captureCount,
                  ESP.getFreePsram());
  }
  delay(10);
}
