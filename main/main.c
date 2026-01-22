#include <stdio.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"

#include "nvs_flash.h"
#include "esp_wifi.h"
#include "esp_event.h"
#include "esp_netif.h"
#include "esp_log.h"

#include "mqtt_client.h"

static const char *TAG = "MQTT";

extern const uint8_t server_cert_pem_start[] asm("_binary_server_cert_pem_start");
extern const uint8_t server_cert_pem_end[] asm("_binary_server_cert_pem_end");

esp_mqtt_client_handle_t client;
QueueHandle_t mqtt_queue;
QueueHandle_t mqtt_queue_start;
static TaskHandle_t wifi_reconnect_task_handle = NULL;
#define loop_delay 10
static void MQTT_Task(void *arg);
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
    if (event_base == WIFI_EVENT)
    {
        switch (event_id)
        {

        case WIFI_EVENT_WIFI_READY:
            break;
        case WIFI_EVENT_SCAN_DONE:
            break;
        case WIFI_EVENT_STA_START:
            break;
        case WIFI_EVENT_STA_STOP:
            break;
        case WIFI_EVENT_STA_CONNECTED:
            xQueueSend(mqtt_queue_start, &masg, 0);
            break;
        case WIFI_EVENT_STA_DISCONNECTED:
            xTaskNotifyGive(wifi_reconnect_task_handle);
            break;
        case WIFI_EVENT_STA_AUTHMODE_CHANGE:
            break;

        default:
            break;
        }
    }
}

// MQTT event handler
static void mqtt_event_handler(void *arg, esp_event_base_t event_base, int32_t event_id, void *event_data)
{
    esp_mqtt_event_handle_t event = event_data;

    {
        switch (event_id)
        {

        case MQTT_EVENT_BEFORE_CONNECT:
            break;
        case MQTT_EVENT_CONNECTED:
            mqtt_msg_t msg = {
                .type = MQTT_CONNECTED,
            };

            xQueueSend(mqtt_queue, &msg, 0);
            break;

        case MQTT_EVENT_DISCONNECTED:
            break;

        case MQTT_EVENT_SUBSCRIBED:
            break;

        case MQTT_EVENT_PUBLISHED:
            break;

        case MQTT_EVENT_DATA:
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
        break;

        case MQTT_EVENT_ERROR:
        {
            esp_mqtt_error_codes_t *err = event->error_handle;
            if (!err)
            {
                ESP_LOGE(TAG, "MQTT error but no error_handle");
                break;
            }

            /* TCP / TLS / SSL errors */
            if (err->error_type == MQTT_ERROR_TYPE_TCP_TRANSPORT)
            {

                ESP_LOGE(TAG, "TCP/TLS transport error");

                if (err->esp_tls_last_esp_err != ESP_OK)
                {
                    ESP_LOGE(TAG, "TLS esp_err: 0x%x",
                             err->esp_tls_last_esp_err);
                }

                if (err->esp_tls_stack_err != 0)
                {
                    ESP_LOGE(TAG, "TLS stack err: 0x%x",
                             err->esp_tls_stack_err);
                }
                if (err->esp_tls_cert_verify_flags != 0)
                {
                    ESP_LOGE(TAG, "TLS cert err: 0x%x",
                             err->esp_tls_cert_verify_flags);
                }

                if (err->esp_transport_sock_errno != 0)
                {
                    ESP_LOGE(TAG, "Socket errno: %d",
                             err->esp_transport_sock_errno);
                }
            }

            /* Broker refused connection */
            else if (err->error_type == MQTT_ERROR_TYPE_CONNECTION_REFUSED)
            {

                ESP_LOGE(TAG, "Connection refused by broker");

                switch (err->connect_return_code)
                {

                case MQTT_CONNECTION_REFUSE_PROTOCOL:
                    ESP_LOGE(TAG, "Wrong MQTT protocol version");
                    break;

                case MQTT_CONNECTION_REFUSE_ID_REJECTED:
                    ESP_LOGE(TAG, "Client ID rejected");
                    break;

                case MQTT_CONNECTION_REFUSE_SERVER_UNAVAILABLE:
                    ESP_LOGE(TAG, "Server unavailable");
                    break;

                case MQTT_CONNECTION_REFUSE_BAD_USERNAME:
                    ESP_LOGE(TAG, "Bad username");
                    break;

                case MQTT_CONNECTION_REFUSE_NOT_AUTHORIZED:
                    ESP_LOGE(TAG, "Not authorized (user/pass)");
                    break;

                default:
                    ESP_LOGE(TAG, "Unknown connect return code: %d",
                             err->connect_return_code);
                    break;
                }
            }

            /* Subscribe failed */
            else if (err->error_type == MQTT_ERROR_TYPE_SUBSCRIBE_FAILED)
            {
                ESP_LOGI(TAG, "Subscription acknowledged, msg_id=%d", event->msg_id);

                break;
            }

            else
            {
                ESP_LOGE(TAG, "Unknown MQTT error type: %d",
                         err->error_type);
            }
            break;
        }

        case MQTT_EVENT_DELETED:
            break;

        default:
            break;
        }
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

static void MQTT_START(void *arg)
{

    uint16_t masg = {0};
    while (1)
    {
        if (xQueueReceive(mqtt_queue_start, &masg, portMAX_DELAY))
        {
            vTaskDelay(pdMS_TO_TICKS(3000));
            esp_mqtt_client_start(client);
            printf("MQTT_START.\n");
        }
    }
}

static void MQTT_Task(void *arg)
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
    xTaskCreate(wifi_reconnect_task, "wifi_reconnect_task", 2048, NULL, 5, NULL);
    xTaskCreate(MQTT_START, "MQTT_START", 2048, NULL, 7, NULL);
    esp_mqtt_client_register_event(client, ESP_EVENT_ANY_ID, wifi_event_handler, NULL);

    esp_mqtt_client_config_t mqtt_cfg = {
        .broker = {
            .address.uri = "mqtts://u1371c01.ala.us-east-1.emqxsl.com:8883",
            .verification = {
                .certificate = (const char *)server_cert_pem_start,
            },
        },
        .credentials = {
            .client_id = "mqttx_f691debe",
            .username = "AHMED",
            .authentication = {
                .password = "1959",
            },
        },
        .session.protocol_ver = MQTT_PROTOCOL_V_5,
    };

    client = esp_mqtt_client_init(&mqtt_cfg);
    esp_mqtt_client_register_event(client, ESP_EVENT_ANY_ID, mqtt_event_handler, NULL);

    while (1)
    {
        vTaskDelay(pdMS_TO_TICKS(loop_delay));
    }
}
