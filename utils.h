#include "message.h"
#include "client.h"

#define BUFFER_SIZE 2000
#define MAX_NUM_CONNECTIONS 100
#define TOPIC_MAX_SIZE 51
#define RECEIVE_BUFFER_SIZE sizeof(tcp_msg)