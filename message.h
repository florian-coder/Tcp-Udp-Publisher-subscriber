#include <arpa/inet.h>

using namespace std;

struct tcp_msg
{
    int udp_port;
    in_addr udp_ip;
    char topic[51];
    char data_type[11];
    char data[1501];
};

struct udp_msg
{
    char topic[50];
    char data_type;
    char data[1500];
};