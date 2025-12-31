#include <stdio.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"

#include "nvs_flash.h"
#include "esp_wifi.h"
#include "esp_event.h"
#include "esp_netif.h"

#include "mqtt_client.h"

/*static const char ca_cert_pem[] = "-----BEGIN CERTIFICATE-----\n"
                                  "MIIDdzCCAl+gAwIBAgIJAK8D+5f0f6KDMA0GCSqGSIb3DQEBCwUAME0xSzBJBgNV\n"
                                  "BAMMQkVNUFMgQ2VydGlmaWNhdGUgQXV0aG9yaXR5IC0gRzIwHhcNMjAwNTAxMDAw\n"
                                  "MDAwWhcNMzAwNDI5MDAwMDAwWjBNMUswSQYDVQQDEwJFTVBTIENTZXJ0aWZpY2F0\n"
                                  "ZSBBdXRob3JpdHkgLSBHMjCCASIwDQYJKoZIhvcNAQEBBQADggEPADCCAQoCggEB\n"
                                  "AN+FJfn8ME3lm7iu6bkm2KKU7igOfe3PRNkIS1V6p4VTk0bq3X3ENu0O5m8o9cAG\n"
                                  "k6/7jmn6P7Yk1KXr/1L6y2X2ZTl1fV8qUe4m2XgE1v5p+N0kqvD8f+qCk4iO8r7H\n"
                                  "h6ZkZBz4v7i5bKZl1nI3mLZ4sXnQIDAQABo1AwTjAdBgNVHQ4EFgQUmL9Bcnp+N\n"
                                  "5LF8Z4ZkZKzY1tG6sUwHwYDVR0jBBgwFoAUmL9Bcnp+N5LF8Z4ZkZKzY1tG6sUw\n"
                                  "DAYDVR0TBAUwAwEB/zANBgkqhkiG9w0BAQsFAAOCAQEAGv3F4Fv7lPZz3Q2P8h\n"
                                  "-----END CERTIFICATE-----\n";
                                  */

/*const char *password = "1959";
const char *client_id = "mqttx_ed1fcbc3";
const char *username = "AHMED";
*/

extern const uint8_t server_cert_pem_start[] asm("_binary_server_cert_pem_start");
extern const uint8_t server_cert_pem_end[] asm("_binary_server_cert_pem_end");


esp_mqtt_client_handle_t client;
QueueHandle_t mqtt_queue;
QueueHandle_t mqtt_queue_start;
static TaskHandle_t wifi_reconnect_task_handle = NULL;
#define loop_delay 10
static void MQTT_Task(void);
uint16_t masg = {0};
typedef enum
{
    MQTT_CONNECTED,
    MQTT_DATA
} mqtt_queue_type_t;

typedef struct
{
    mqtt_queue_type_t type;
    char topic[64];
    char payload[128];
    int payload_len;
} mqtt_msg_t;

// WiFi event handler
static void wifi_event_handler(void *arg, esp_event_base_t event_base, int32_t event_id, void *event_data)
{
    uint16_t masg = {0};
    if (event_base == WIFI_EVENT &&
        event_id == WIFI_EVENT_STA_CONNECTED)
    {
        xQueueSend(mqtt_queue_start, &masg, 0);
    }
    if (event_base == WIFI_EVENT &&
        event_id == WIFI_EVENT_STA_DISCONNECTED)
    {
        xTaskNotifyGive(wifi_reconnect_task_handle);
    }
}

// MQTT event handler
static void mqtt_event_handler(void *arg, esp_event_base_t event_base, int32_t event_id, void *event_data)
{
    esp_mqtt_event_handle_t event = event_data;
    esp_mqtt_client_handle_t client = event->client;

    if (event_id == MQTT_EVENT_CONNECTED)
    {
        mqtt_msg_t msg = {
            .type = MQTT_CONNECTED,
        };

        xQueueSend(mqtt_queue, &msg, 0);
    }
    if (event_id == MQTT_EVENT_DATA)
    {
        mqtt_msg_t msg = {0};
        msg.type = MQTT_DATA;

        int tlen = event->topic_len < sizeof(msg.topic) - 1 ? event->topic_len : sizeof(msg.topic) - 1;
        memcpy(msg.topic, event->topic, tlen);
        msg.topic[tlen] = '\0';

        int plen = event->data_len < sizeof(msg.payload) - 1 ? event->data_len : sizeof(msg.payload) - 1;
        memcpy(msg.payload, event->data, plen);
        msg.payload[plen] = '\0';
        msg.payload_len = plen;

        xQueueSend(mqtt_queue, &msg, 0);
    }
}

// WiFi reconnect task
static void wifi_reconnect_task(void *arg)
{
    while (1)
    {
        ulTaskNotifyTake(pdTRUE, portMAX_DELAY);

        esp_wifi_connect();
        printf("wifi_start.\n");

        vTaskDelay(pdMS_TO_TICKS(3000));
    }
}

static void MQTT_START(void)
{

    uint16_t masg = {0};
    while (1)
    {
        if (xQueueReceive(mqtt_queue_start, &masg, portMAX_DELAY))
        {
            esp_mqtt_client_start(client);
           // printf("CA Certificate:\n%s\n", ca_cert_pem);
            printf("MQTT_START.\n");
        }
    }
}

static void MQTT_Task(void)
{
    mqtt_msg_t msg;
    while (1)
    {
        if (xQueueReceive(mqtt_queue, &msg, portMAX_DELAY))
        {
            if (msg.type == MQTT_CONNECTED)
            {
                /* subscribe */
                esp_mqtt_client_subscribe(client, "test/sub", 1);

                /* publish */
                esp_mqtt_client_publish(client, "test/pub", "hello from esp32 mqtt5", 0, 1, 0);
            }
            if (msg.type == MQTT_DATA)
            {
                printf("Topic: %s\n", msg.topic);
                printf("Data : %s\n", msg.payload);
            }
        }
    }
}
// Initialize WiFi in station mode
void wifi_init_sta(void)
{
    nvs_flash_init();

    esp_netif_init();
    esp_event_loop_create_default();
    esp_netif_create_default_wifi_sta();

    esp_event_handler_register(WIFI_EVENT, ESP_EVENT_ANY_ID, &wifi_event_handler, NULL);

    wifi_init_config_t cfg = WIFI_INIT_CONFIG_DEFAULT();
    esp_wifi_init(&cfg);

    wifi_config_t wifi_config = {
        .sta = {
            .ssid = "Redmi Note 14",
            .password = "a1234567",
        },
    };

    esp_wifi_set_mode(WIFI_MODE_STA);
    esp_wifi_set_config(WIFI_IF_STA, &wifi_config);
    esp_wifi_start();
    esp_wifi_connect();
    printf("wifi_start.\n");
}

void app_main(void)
{
    wifi_init_sta();
    mqtt_queue = xQueueCreate(10, sizeof(mqtt_msg_t));
    mqtt_queue_start = xQueueCreate(10, sizeof(masg));
    xTaskCreate(MQTT_Task, "MQTT_Task", 4096, NULL, 6, &wifi_reconnect_task_handle);
    xTaskCreate(wifi_reconnect_task, "wifi_reconnect_task", 2048, NULL, 7, NULL);
    xTaskCreate(MQTT_START, "MQTT_START", 2048, NULL, 5, NULL);

    esp_mqtt_client_config_t mqtt_cfg = {
    .broker = {
        .address.uri = "mqtts://xa291d87.ala.eu-central-1.emqxsl.com:8883",
        .verification = {
            .certificate = (const char *)server_cert_pem_start,
        },
    },
    .credentials = {
        .client_id = "mqttx_ed1fcbc3",
        .username = "AHMED",
        .authentication = {
            .password = "1959",
        },
    },
    .session.protocol_ver = MQTT_PROTOCOL_V_5,
};


    client = esp_mqtt_client_init(&mqtt_cfg);
    esp_mqtt_client_register_event(client, ESP_EVENT_ANY_ID, mqtt_event_handler, client);

    while (1)
    {
        vTaskDelay(pdMS_TO_TICKS(loop_delay));
    }
}
