/*
 * EGB 4143 Real-Time Embedded Systems - Practical Tasks #2
 * Question 10: Integrated Design - Unmanned Telecom Shelter Guardian
 *
 * Board   : Seeed Studio XIAO ESP32-C3
 * SDK     : ESP-IDF v5.2+ (uses driver/i2c_master.h), FreeRTOS
 *
 * Mechanisms used
 *   Message buffer : Task 1 -> Task 2, one sensor sample per message
 *   Event group    : Button ISR -> Task 1 (BUTTON bit)
 *                    Task 2 -> Task 3 (ALARM_AIR / ALARM_LIGHT / ALARM_TEMP bits)
 *   Task notify    : Task 2 -> Task 3, "new analysis result ready"
 *   Mutex          : Task 1 and Task 3 share the PC terminal and the OLED
 *
 * Tasks
 *   Task 1 Data Generation (prio 2): every 1 s make AQ / light / temperature,
 *          send through message buffer, print under mutex. If the BUTTON bit is
 *          set, the next sample(s) are made abnormal.
 *   Task 2 Analyser        (prio 3): receive sample, compare with thresholds,
 *          set / clear alarm bits in the event group, notify Task 3.
 *   Task 3 Emergency Resp. (prio 4): on notification, if an alarm bit is set
 *          print "Abnormal ...: value" under mutex and switch buzzer ON;
 *          when all values are normal again switch buzzer OFF.
 *   Button ISR: debounced, sets BUTTON bit with xEventGroupSetBitsFromISR().
 *
 * Pin map (XIAO ESP32-C3)
 *   Button   : GPIO3  (D1)  to GND, internal pull-up, falling-edge interrupt
 *   Buzzer   : GPIO5  (D3)  active buzzer, HIGH = ON (via NPN if > 20 mA)
 *   Alarm LED: GPIO4  (D2)  red LED + 330 ohm, mirrors buzzer
 *   OLED     : SDA GPIO8 (D8), SCL GPIO9 (D9), SSD1306 0.91" 128x32
 */

#include <stdio.h>
#include <string.h>
#include <stdint.h>
#include <stdbool.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/semphr.h"
#include "freertos/event_groups.h"
#include "freertos/message_buffer.h"
#include "driver/gpio.h"
#include "driver/i2c_master.h"
#include "esp_timer.h"
#include "esp_random.h"
#include "esp_log.h"

/* ------------------------------------------------------------------ */
/*  Named constants                                                    */
/* ------------------------------------------------------------------ */
static const char *TAG = "Q10";

/* Pins */
#define BUTTON_GPIO             GPIO_NUM_3
#define BUZZER_GPIO             GPIO_NUM_2
#define ALARM_LED_GPIO          GPIO_NUM_4
#define BUZZER_ON_LEVEL         1
#define BUZZER_OFF_LEVEL        0

/* OLED (SSD1306 128x32, I2C) - 4 text lines x 21 chars */
#define OLED_SDA_GPIO           GPIO_NUM_8
#define OLED_SCL_GPIO           GPIO_NUM_9
#define OLED_I2C_ADDR           0x3C
#define OLED_I2C_FREQ_HZ        400000
#define OLED_WIDTH              128
#define OLED_HEIGHT             32
#define OLED_PAGES              (OLED_HEIGHT / 8)
#define OLED_CHAR_W             6
#define OLED_MAX_CHARS          (OLED_WIDTH / OLED_CHAR_W)   /* 21 */
#define OLED_CTRL_CMD           0x00
#define OLED_CTRL_DATA          0x40
#define OLED_I2C_TIMEOUT_MS     100

/* Thresholds (Question 10 table) */
#define AQ_ABNORMAL_ABOVE       80          /* index      */
#define LIGHT_ABNORMAL_ABOVE    800         /* lux        */
#define TEMP_ABNORMAL_ABOVE     30.0f       /* deg C      */

/* Normal generation bands (Question 10 "Normal" column) */
#define AQ_NORMAL_MIN           20
#define AQ_NORMAL_MAX           60
#define LIGHT_NORMAL_MIN        100
#define LIGHT_NORMAL_MAX        500
#define TEMP_NORMAL_MIN_X10     200         /* 20.0 C */
#define TEMP_NORMAL_MAX_X10     250         /* 25.0 C */

/* Abnormal values injected after a button press */
#define AQ_ABN_MIN              81
#define AQ_ABN_MAX              100
#define LIGHT_ABN_MIN           801
#define LIGHT_ABN_MAX           1000
#define TEMP_ABN_MIN_X10        305         /* 30.5 C */
#define TEMP_ABN_MAX_X10        350         /* 35.0 C */

/* Set to 1 to draw every value from the full "Random range" column instead
 * of the normal band (gives occasional natural alarms). */
#define USE_FULL_RANDOM_RANGE   0
#define AQ_FULL_MAX             100
#define LIGHT_FULL_MAX          1000
#define TEMP_FULL_MIN_X10       150
#define TEMP_FULL_MAX_X10       300

/* Timing */
#define SAMPLE_PERIOD_MS        1000
#define ABNORMAL_SAMPLES        3           /* samples made abnormal per press (3 s alarm) */
#define BUTTON_DEBOUNCE_US      (200 * 1000)
#define MUTEX_WAIT_MS           200

/* Event group bits */
#define EVT_BUTTON              (1u << 0)   /* ISR  -> Task 1 */
#define EVT_ALARM_AIR           (1u << 1)   /* Task 2 -> Task 3 */
#define EVT_ALARM_LIGHT         (1u << 2)
#define EVT_ALARM_TEMP          (1u << 3)
#define EVT_ALARM_ALL           (EVT_ALARM_AIR | EVT_ALARM_LIGHT | EVT_ALARM_TEMP)

/* Message buffer: 4-byte length header + sizeof(sample_t) per message */
#define MSG_HEADER_BYTES        sizeof(size_t)
#define MSG_QUEUE_DEPTH         4
#define MSG_BUFFER_SIZE_BYTES   ((MSG_HEADER_BYTES + sizeof(sample_t)) * MSG_QUEUE_DEPTH)

/* Tasks */
#define TASK1_STACK             3072
#define TASK2_STACK             3072
#define TASK3_STACK             3072
#define TASK1_PRIO              2
#define TASK2_PRIO              3
#define TASK3_PRIO              4

/* ------------------------------------------------------------------ */
/*  Types and globals                                                  */
/* ------------------------------------------------------------------ */
typedef struct {
    uint32_t seq;           /* sample number          */
    uint16_t air_quality;   /* index 0..100           */
    uint16_t light_lux;     /* 0..1000 lux            */
    float    temp_c;        /* 15..35 deg C           */
} sample_t;                 /* 12 bytes               */

static MessageBufferHandle_t   s_msg_buf     = NULL;
static EventGroupHandle_t      s_events      = NULL;
static SemaphoreHandle_t       s_out_mutex   = NULL;   /* PC terminal + OLED */
static TaskHandle_t            s_task3       = NULL;

static sample_t                s_last_sample;          /* Task 2 -> Task 3 copy */
static portMUX_TYPE            s_sample_lock = portMUX_INITIALIZER_UNLOCKED;

static volatile int64_t        s_last_press_us = 0;

static i2c_master_bus_handle_t s_i2c_bus     = NULL;
static i2c_master_dev_handle_t s_oled_dev    = NULL;
static bool                    s_oled_ok     = false;
static uint8_t s_fb[OLED_WIDTH * OLED_PAGES];

/* ------------------------------------------------------------------ */
/*  5x7 font, ASCII 0x20..0x7E, column-major, LSB = top row            */
/* ------------------------------------------------------------------ */
static const uint8_t FONT5X7[][5] = {
    {0x00,0x00,0x00,0x00,0x00},{0x00,0x00,0x5F,0x00,0x00},{0x00,0x07,0x00,0x07,0x00},
    {0x14,0x7F,0x14,0x7F,0x14},{0x24,0x2A,0x7F,0x2A,0x12},{0x23,0x13,0x08,0x64,0x62},
    {0x36,0x49,0x55,0x22,0x50},{0x00,0x05,0x03,0x00,0x00},{0x00,0x1C,0x22,0x41,0x00},
    {0x00,0x41,0x22,0x1C,0x00},{0x08,0x2A,0x1C,0x2A,0x08},{0x08,0x08,0x3E,0x08,0x08},
    {0x00,0x50,0x30,0x00,0x00},{0x08,0x08,0x08,0x08,0x08},{0x00,0x60,0x60,0x00,0x00},
    {0x20,0x10,0x08,0x04,0x02},{0x3E,0x51,0x49,0x45,0x3E},{0x00,0x42,0x7F,0x40,0x00},
    {0x42,0x61,0x51,0x49,0x46},{0x21,0x41,0x45,0x4B,0x31},{0x18,0x14,0x12,0x7F,0x10},
    {0x27,0x45,0x45,0x45,0x39},{0x3C,0x4A,0x49,0x49,0x30},{0x01,0x71,0x09,0x05,0x03},
    {0x36,0x49,0x49,0x49,0x36},{0x06,0x49,0x49,0x29,0x1E},{0x00,0x36,0x36,0x00,0x00},
    {0x00,0x56,0x36,0x00,0x00},{0x08,0x14,0x22,0x41,0x00},{0x14,0x14,0x14,0x14,0x14},
    {0x00,0x41,0x22,0x14,0x08},{0x02,0x01,0x51,0x09,0x06},{0x32,0x49,0x79,0x41,0x3E},
    {0x7E,0x11,0x11,0x11,0x7E},{0x7F,0x49,0x49,0x49,0x36},{0x3E,0x41,0x41,0x41,0x22},
    {0x7F,0x41,0x41,0x22,0x1C},{0x7F,0x49,0x49,0x49,0x41},{0x7F,0x09,0x09,0x01,0x01},
    {0x3E,0x41,0x41,0x51,0x32},{0x7F,0x08,0x08,0x08,0x7F},{0x00,0x41,0x7F,0x41,0x00},
    {0x20,0x40,0x41,0x3F,0x01},{0x7F,0x08,0x14,0x22,0x41},{0x7F,0x40,0x40,0x40,0x40},
    {0x7F,0x02,0x04,0x02,0x7F},{0x7F,0x04,0x08,0x10,0x7F},{0x3E,0x41,0x41,0x41,0x3E},
    {0x7F,0x09,0x09,0x09,0x06},{0x3E,0x41,0x51,0x21,0x5E},{0x7F,0x09,0x19,0x29,0x46},
    {0x46,0x49,0x49,0x49,0x31},{0x01,0x01,0x7F,0x01,0x01},{0x3F,0x40,0x40,0x40,0x3F},
    {0x1F,0x20,0x40,0x20,0x1F},{0x7F,0x20,0x18,0x20,0x7F},{0x63,0x14,0x08,0x14,0x63},
    {0x03,0x04,0x78,0x04,0x03},{0x61,0x51,0x49,0x45,0x43},{0x00,0x7F,0x41,0x41,0x00},
    {0x02,0x04,0x08,0x10,0x20},{0x00,0x41,0x41,0x7F,0x00},{0x04,0x02,0x01,0x02,0x04},
    {0x40,0x40,0x40,0x40,0x40},{0x00,0x01,0x02,0x04,0x00},{0x20,0x54,0x54,0x54,0x78},
    {0x7F,0x48,0x44,0x44,0x38},{0x38,0x44,0x44,0x44,0x20},{0x38,0x44,0x44,0x48,0x7F},
    {0x38,0x54,0x54,0x54,0x18},{0x08,0x7E,0x09,0x01,0x02},{0x08,0x14,0x54,0x54,0x3C},
    {0x7F,0x08,0x04,0x04,0x78},{0x00,0x44,0x7D,0x40,0x00},{0x20,0x40,0x44,0x3D,0x00},
    {0x00,0x7F,0x10,0x28,0x44},{0x00,0x41,0x7F,0x40,0x00},{0x7C,0x04,0x18,0x04,0x78},
    {0x7C,0x08,0x04,0x04,0x78},{0x38,0x44,0x44,0x44,0x38},{0x7C,0x14,0x14,0x14,0x08},
    {0x08,0x14,0x14,0x18,0x7C},{0x7C,0x08,0x04,0x04,0x08},{0x48,0x54,0x54,0x54,0x20},
    {0x04,0x3F,0x44,0x40,0x20},{0x3C,0x40,0x40,0x20,0x7C},{0x1C,0x20,0x40,0x20,0x1C},
    {0x3C,0x40,0x30,0x40,0x3C},{0x44,0x28,0x10,0x28,0x44},{0x0C,0x50,0x50,0x50,0x3C},
    {0x44,0x64,0x54,0x4C,0x44},{0x00,0x08,0x36,0x41,0x00},{0x00,0x00,0x7F,0x00,0x00},
    {0x00,0x41,0x36,0x08,0x00},{0x08,0x04,0x08,0x10,0x08},
};
#define FONT_FIRST_CHAR         0x20
#define FONT_LAST_CHAR          0x7E

/* ------------------------------------------------------------------ */
/*  Minimal SSD1306 driver - callers must hold s_out_mutex            */
/* ------------------------------------------------------------------ */
static esp_err_t oled_cmd(uint8_t cmd)
{
    uint8_t buf[2] = { OLED_CTRL_CMD, cmd };
    return i2c_master_transmit(s_oled_dev, buf, sizeof(buf), OLED_I2C_TIMEOUT_MS);
}

static esp_err_t oled_init(void)
{
    i2c_master_bus_config_t bus_cfg = {
        .i2c_port = I2C_NUM_0,
        .sda_io_num = OLED_SDA_GPIO,
        .scl_io_num = OLED_SCL_GPIO,
        .clk_source = I2C_CLK_SRC_DEFAULT,
        .glitch_ignore_cnt = 7,
        .flags.enable_internal_pullup = true,
    };
    ESP_ERROR_CHECK(i2c_new_master_bus(&bus_cfg, &s_i2c_bus));

    i2c_device_config_t dev_cfg = {
        .dev_addr_length = I2C_ADDR_BIT_LEN_7,
        .device_address = OLED_I2C_ADDR,
        .scl_speed_hz = OLED_I2C_FREQ_HZ,
    };
    ESP_ERROR_CHECK(i2c_master_bus_add_device(s_i2c_bus, &dev_cfg, &s_oled_dev));

    /* SSD1306 128x32 init sequence */
    static const uint8_t init_seq[] = {
        0xAE,       /* display off                        */
        0xD5, 0x80, /* clock divide                       */
        0xA8, 0x1F, /* multiplex 32 (OLED_HEIGHT - 1)     */
        0xD3, 0x00, /* display offset 0                   */
        0x40,       /* start line 0                       */
        0x8D, 0x14, /* charge pump on                     */
        0x20, 0x00, /* horizontal addressing mode         */
        0xA1,       /* segment remap                      */
        0xC8,       /* COM scan descending                */
        0xDA, 0x02, /* COM pins config for 128x32         */
        0x81, 0x8F, /* contrast                           */
        0xD9, 0xF1, /* pre-charge                         */
        0xDB, 0x40, /* VCOMH                              */
        0xA4,       /* display follows RAM                */
        0xA6,       /* normal (not inverted)              */
        0xAF,       /* display on                         */
    };
    for (size_t i = 0; i < sizeof(init_seq); i++) {
        esp_err_t err = oled_cmd(init_seq[i]);
        if (err != ESP_OK) {
            return err;
        }
    }
    return ESP_OK;
}

static void oled_clear(void)
{
    memset(s_fb, 0, sizeof(s_fb));
}

/* Draw text on one of 4 text lines (page 0..3), clipped to 21 chars */
static void oled_text(uint8_t line, const char *s)
{
    if (line >= OLED_PAGES) {
        return;
    }
    uint16_t x = 0;
    for (; *s && x + OLED_CHAR_W <= OLED_WIDTH; s++) {
        char c = *s;
        if (c < FONT_FIRST_CHAR || c > FONT_LAST_CHAR) {
            c = '?';
        }
        const uint8_t *g = FONT5X7[c - FONT_FIRST_CHAR];
        for (int col = 0; col < 5; col++) {
            s_fb[line * OLED_WIDTH + x + col] = g[col];
        }
        s_fb[line * OLED_WIDTH + x + 5] = 0x00;
        x += OLED_CHAR_W;
    }
}

/* Push the whole frame buffer to the display */
static esp_err_t oled_flush(void)
{
    static uint8_t tx[1 + sizeof(s_fb)];
    oled_cmd(0x21); oled_cmd(0x00); oled_cmd(OLED_WIDTH - 1);   /* column range */
    oled_cmd(0x22); oled_cmd(0x00); oled_cmd(OLED_PAGES - 1);   /* page range   */
    tx[0] = OLED_CTRL_DATA;
    memcpy(&tx[1], s_fb, sizeof(s_fb));
    return i2c_master_transmit(s_oled_dev, tx, sizeof(tx), OLED_I2C_TIMEOUT_MS);
}

/* Blank one text line before rewriting it */
static void oled_clear_line(uint8_t line)
{
    if (line < OLED_PAGES) {
        memset(&s_fb[line * OLED_WIDTH], 0, OLED_WIDTH);
    }
}

/* ------------------------------------------------------------------ */
/*  Helpers                                                            */
/* ------------------------------------------------------------------ */
static uint32_t rand_range(uint32_t lo, uint32_t hi)
{
    return lo + (esp_random() % (hi - lo + 1));
}

static void buzzer_set(bool on)
{
    gpio_set_level(BUZZER_GPIO,    on ? BUZZER_ON_LEVEL : BUZZER_OFF_LEVEL);
    gpio_set_level(ALARM_LED_GPIO, on ? 1 : 0);
}

/* ------------------------------------------------------------------ */
/*  Button ISR: short, FromISR API only, no printing                   */
/* ------------------------------------------------------------------ */
static void IRAM_ATTR button_isr(void *arg)
{
    int64_t now = esp_timer_get_time();
    if (now - s_last_press_us < BUTTON_DEBOUNCE_US) {
        return;                                     /* bounce, ignore */
    }
    s_last_press_us = now;

    BaseType_t woken = pdFALSE;
    xEventGroupSetBitsFromISR(s_events, EVT_BUTTON, &woken);
    portYIELD_FROM_ISR(woken);
}

static void gpio_setup(void)
{
    gpio_config_t out = {
        .pin_bit_mask = (1ULL << BUZZER_GPIO) | (1ULL << ALARM_LED_GPIO),
        .mode = GPIO_MODE_OUTPUT,
        .pull_up_en = GPIO_PULLUP_DISABLE,
        .pull_down_en = GPIO_PULLDOWN_DISABLE,
        .intr_type = GPIO_INTR_DISABLE,
    };
    ESP_ERROR_CHECK(gpio_config(&out));
    buzzer_set(false);

    gpio_config_t in = {
        .pin_bit_mask = (1ULL << BUTTON_GPIO),
        .mode = GPIO_MODE_INPUT,
        .pull_up_en = GPIO_PULLUP_ENABLE,           /* active-low button */
        .pull_down_en = GPIO_PULLDOWN_DISABLE,
        .intr_type = GPIO_INTR_NEGEDGE,
    };
    ESP_ERROR_CHECK(gpio_config(&in));
    ESP_ERROR_CHECK(gpio_install_isr_service(0));
    ESP_ERROR_CHECK(gpio_isr_handler_add(BUTTON_GPIO, button_isr, NULL));
}

/* ------------------------------------------------------------------ */
/*  Task 1: Data Generation                                            */
/* ------------------------------------------------------------------ */
static void task1_data_generation(void *arg)
{
    TickType_t last_wake    = xTaskGetTickCount();
    uint32_t   seq          = 0;
    uint32_t   abnormal_left = 0;       /* samples still to be made abnormal  */
    uint32_t   hazard_index = 0;        /* 0 = temp, 1 = air, 2 = light       */
    uint32_t   hazard       = 0;
    char       line[OLED_MAX_CHARS + 8];

    for (;;) {
        /* Button pressed? (bit set by ISR, cleared here on read) */
        EventBits_t bits = xEventGroupClearBits(s_events, EVT_BUTTON);
        if (bits & EVT_BUTTON) {
            abnormal_left = ABNORMAL_SAMPLES;
            hazard = hazard_index;                  /* temp, air, light in turn */
            hazard_index = (hazard_index + 1) % 3;
        }

        sample_t s;
        s.seq = ++seq;
#if USE_FULL_RANDOM_RANGE
        s.air_quality = (uint16_t)rand_range(0, AQ_FULL_MAX);
        s.light_lux   = (uint16_t)rand_range(0, LIGHT_FULL_MAX);
        s.temp_c      = rand_range(TEMP_FULL_MIN_X10, TEMP_FULL_MAX_X10) / 10.0f;
#else
        s.air_quality = (uint16_t)rand_range(AQ_NORMAL_MIN, AQ_NORMAL_MAX);
        s.light_lux   = (uint16_t)rand_range(LIGHT_NORMAL_MIN, LIGHT_NORMAL_MAX);
        s.temp_c      = rand_range(TEMP_NORMAL_MIN_X10, TEMP_NORMAL_MAX_X10) / 10.0f;
#endif
        if (abnormal_left > 0) {
            abnormal_left--;
            if (hazard == 0) {
                s.temp_c = rand_range(TEMP_ABN_MIN_X10, TEMP_ABN_MAX_X10) / 10.0f;
            } else if (hazard == 1) {
                s.air_quality = (uint16_t)rand_range(AQ_ABN_MIN, AQ_ABN_MAX);
            } else {
                s.light_lux = (uint16_t)rand_range(LIGHT_ABN_MIN, LIGHT_ABN_MAX);
            }
        }

        /* Hand the sample to the Analyser */
        if (xMessageBufferSend(s_msg_buf, &s, sizeof(s), 0) != sizeof(s)) {
            ESP_LOGW(TAG, "Message buffer full, sample %lu dropped", (unsigned long)s.seq);
        }

        /* Print values on PC + OLED under the shared mutex */
        if (xSemaphoreTake(s_out_mutex, pdMS_TO_TICKS(MUTEX_WAIT_MS)) == pdTRUE) {
            printf("[T1 #%03lu] Air Quality: %3u | Light: %4u lux | Temp: %4.1f C\n",
                   (unsigned long)s.seq, s.air_quality, s.light_lux, s.temp_c);
            if (s_oled_ok) {
                snprintf(line, sizeof(line), "AQ%3u L%4u T%4.1f", s.air_quality, s.light_lux, s.temp_c);
                oled_clear_line(0);
                oled_text(0, line);
                snprintf(line, sizeof(line), "Sample #%lu", (unsigned long)s.seq);
                oled_clear_line(3);
                oled_text(3, line);
                oled_flush();
            }
            xSemaphoreGive(s_out_mutex);
        }

        vTaskDelayUntil(&last_wake, pdMS_TO_TICKS(SAMPLE_PERIOD_MS));
    }
}

/* ------------------------------------------------------------------ */
/*  Task 2: Analyser                                                   */
/* ------------------------------------------------------------------ */
static void task2_analyser(void *arg)
{
    sample_t s;

    for (;;) {
        size_t n = xMessageBufferReceive(s_msg_buf, &s, sizeof(s), portMAX_DELAY);
        if (n != sizeof(s)) {
            continue;
        }

        EventBits_t set_bits = 0;
        if (s.air_quality > AQ_ABNORMAL_ABOVE)  { set_bits |= EVT_ALARM_AIR;   }
        if (s.light_lux   > LIGHT_ABNORMAL_ABOVE) { set_bits |= EVT_ALARM_LIGHT; }
        if (s.temp_c      > TEMP_ABNORMAL_ABOVE)  { set_bits |= EVT_ALARM_TEMP;  }

        /* Clear alarms that are no longer active, set the new ones */
        xEventGroupClearBits(s_events, EVT_ALARM_ALL & ~set_bits);
        if (set_bits) {
            xEventGroupSetBits(s_events, set_bits);
        }

        /* Give Task 3 a copy of the values it may need to print */
        portENTER_CRITICAL(&s_sample_lock);
        s_last_sample = s;
        portEXIT_CRITICAL(&s_sample_lock);

        xTaskNotifyGive(s_task3);               /* "result ready" */
    }
}

/* ------------------------------------------------------------------ */
/*  Task 3: Emergency Response                                         */
/* ------------------------------------------------------------------ */
static void task3_emergency(void *arg)
{
    bool     buzzer_on = false;
    sample_t s;
    char     line[OLED_MAX_CHARS + 8];

    for (;;) {
        ulTaskNotifyTake(pdTRUE, portMAX_DELAY);  /* wait for Task 2 */

        EventBits_t alarms = xEventGroupGetBits(s_events) & EVT_ALARM_ALL;

        portENTER_CRITICAL(&s_sample_lock);
        s = s_last_sample;
        portEXIT_CRITICAL(&s_sample_lock);

        if (alarms) {
            buzzer_set(true);
            if (xSemaphoreTake(s_out_mutex, pdMS_TO_TICKS(MUTEX_WAIT_MS)) == pdTRUE) {
                if (alarms & EVT_ALARM_AIR) {
                    printf("[T3] !!! Abnormal Air Quality: %u\n", s.air_quality);
                    snprintf(line, sizeof(line), "ALARM AIR Q: %u", s.air_quality);
                }
                if (alarms & EVT_ALARM_LIGHT) {
                    printf("[T3] !!! Abnormal Light Intensity: %u lux\n", s.light_lux);
                    snprintf(line, sizeof(line), "ALARM LIGHT: %u", s.light_lux);
                }
                if (alarms & EVT_ALARM_TEMP) {
                    printf("[T3] !!! Abnormal Temperature: %.1f C\n", s.temp_c);
                    snprintf(line, sizeof(line), "ALARM TEMP: %.1fC", s.temp_c);
                }
                if (!buzzer_on) {
                    printf("[T3] Buzzer ON\n");
                }
                if (s_oled_ok) {
                    oled_clear_line(1); oled_text(1, line);
                    oled_clear_line(2); oled_text(2, "Buzzer: ON");
                    oled_flush();
                }
                xSemaphoreGive(s_out_mutex);
            }
            buzzer_on = true;
        } else if (buzzer_on) {
            buzzer_set(false);
            buzzer_on = false;
            if (xSemaphoreTake(s_out_mutex, pdMS_TO_TICKS(MUTEX_WAIT_MS)) == pdTRUE) {
                printf("[T3] Values normal again - Buzzer OFF\n");
                if (s_oled_ok) {
                    oled_clear_line(1); oled_text(1, "Status: NORMAL");
                    oled_clear_line(2); oled_text(2, "Buzzer: OFF");
                    oled_flush();
                }
                xSemaphoreGive(s_out_mutex);
            }
        }
    }
}

/* ------------------------------------------------------------------ */
/*  app_main                                                           */
/* ------------------------------------------------------------------ */
void app_main(void)
{
    s_out_mutex = xSemaphoreCreateMutex();
    s_events    = xEventGroupCreate();
    s_msg_buf   = xMessageBufferCreate(MSG_BUFFER_SIZE_BYTES);
    if (!s_out_mutex || !s_events || !s_msg_buf) {
        ESP_LOGE(TAG, "RTOS object creation failed");
        return;
    }

    gpio_setup();

    s_oled_ok = (oled_init() == ESP_OK);
    if (s_oled_ok) {
        oled_clear();
        oled_text(0, "Telecom Shelter");
        oled_text(1, "Status: NORMAL");
        oled_text(2, "Buzzer: OFF");
        oled_flush();
    } else {
        ESP_LOGW(TAG, "OLED not found - PC terminal only");
    }

    printf("Q10 Shelter Guardian: message buffer %u bytes (%u x (%u + %u))\n",
           (unsigned)MSG_BUFFER_SIZE_BYTES, (unsigned)MSG_QUEUE_DEPTH,
           (unsigned)MSG_HEADER_BYTES, (unsigned)sizeof(sample_t));
    printf("Thresholds: AQ > %d, Light > %d lux, Temp > %.1f C. Press button to inject a hazard.\n",
           AQ_ABNORMAL_ABOVE, LIGHT_ABNORMAL_ABOVE, TEMP_ABNORMAL_ABOVE);

    /* Consumers first so they are already blocked when data arrives */
    xTaskCreate(task3_emergency,       "Task3_Emergency", TASK3_STACK, NULL, TASK3_PRIO, &s_task3);
    xTaskCreate(task2_analyser,        "Task2_Analyser",  TASK2_STACK, NULL, TASK2_PRIO, NULL);
    xTaskCreate(task1_data_generation, "Task1_DataGen",   TASK1_STACK, NULL, TASK1_PRIO, NULL);
} 