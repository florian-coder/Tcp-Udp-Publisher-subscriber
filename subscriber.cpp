#include <iostream>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <cstdlib>
#include <unistd.h>
#include <string.h>
#include <poll.h>
#include <netinet/tcp.h>
#include <cmath>
#include <iomanip>
#include <vector>
#include "utils.h"

using namespace std;

void close_connection(int server_socket)
{
    close(server_socket);
    exit(0);
}

void send_request_to_server(int server_socket, char *buffer, int bytes_to_send)
{
    int bytes_sent = send(server_socket, buffer, bytes_to_send, 0);
    if (bytes_sent == -1)
    {
        cout << "error: failed to send request to server" << "\n";
        exit(1);
    }
}

void handle_subscribe(int server_socket, char *buffer, int bytes_read)
{
    buffer[bytes_read - 1] = '\0';
    char *topic = buffer + strlen("subscribe ");
    send(server_socket, buffer, strlen(buffer) + 1, 0);
    cout << "Subscribed to topic " << topic << "\n";
}

void handle_unsubscribe(int server_socket, char *buffer, int bytes_read)
{
    buffer[bytes_read - 1] = '\0';
    char *topic = buffer + strlen("unsubscribe ");
    send(server_socket, buffer, strlen(buffer) + 1, 0);
    cout << "Unsubscribed from topic " << topic << "\n";

    send_request_to_server(server_socket, buffer, bytes_read - 1);
}

void handle_int_msg(const tcp_msg *msg)
{
    int value;
    memcpy(&value, msg->data, sizeof(int));
    cout << value << "\n";
}

void handle_short_real_msg(const tcp_msg *msg)
{
    uint16_t value;
    memcpy(&value, msg->data, sizeof(uint16_t));
    cout << fixed << setprecision(2) << value / 100.0 << "\n";
}

void handle_float_msg(const tcp_msg *msg)
{
    float value;
    uint8_t precision;
    memcpy(&value, msg->data, sizeof(float));
    memcpy(&precision, msg->data + sizeof(float), sizeof(uint8_t));
    cout << fixed << setprecision(precision) << value << "\n";
}

void handle_string_msg(const tcp_msg *msg)
{
    cout << msg->data << "\n";
}

void process_message_from_server(char *buffer)
{
    tcp_msg *msg = (tcp_msg *)buffer;

    cout << inet_ntoa(msg->udp_ip) << ":" << msg->udp_port << " - "
         << msg->topic << " - " << msg->data_type << " - ";

    if (strcmp(msg->data_type, "INT") == 0)
    {
        handle_int_msg(msg);
    }
    else if (strcmp(msg->data_type, "SHORT_REAL") == 0)
    {
        handle_short_real_msg(msg);
    }
    else if (strcmp(msg->data_type, "FLOAT") == 0)
    {
        handle_float_msg(msg);
    }
    else if (strcmp(msg->data_type, "STRING") == 0)
    {
        handle_string_msg(msg);
    }
}

void handle_stdin_input(int server_socket, char *buffer)
{
    int bytes_read = read(STDIN_FILENO, buffer, RECEIVE_BUFFER_SIZE);
    if (bytes_read == -1)
    {
        cout << "error: failed to read input from stdin" << "\n";
        exit(1);
    }

    if (strncmp(buffer, "exit", 4) == 0)
    {
        close_connection(server_socket);
    }
    else if (strncmp(buffer, "subscribe", strlen("subscribe")) == 0)
    {
        handle_subscribe(server_socket, buffer, bytes_read);
    }
    else if (strncmp(buffer, "unsubscribe", strlen("unsubscribe")) == 0)
    {
        handle_unsubscribe(server_socket, buffer, bytes_read);
    }
}

void handle_server_input(int server_socket, char *buffer)
{
    int bytes_received = recv(server_socket, buffer, RECEIVE_BUFFER_SIZE, 0);

    if (bytes_received == -1)
    {
        cout << "error: failed to receive message from server" << "\n";
        exit(1);
    }

    if (bytes_received == 0)
    {
        close_connection(server_socket);
    }
    else
    {
        process_message_from_server(buffer);
    }
}

int setup_connection(const char *client_id, const char *server_ip, int port)
{
    struct sockaddr_in server_address;
    socklen_t address_length = sizeof(struct sockaddr);

    int server_socket = socket(AF_INET, SOCK_STREAM, 0);
    if (server_socket < 0)
    {
        cout << "error: failed to create tcp socket" << "\n";
        exit(1);
    }

    server_address.sin_family = AF_INET;
    server_address.sin_port = htons(port);
    inet_aton(server_ip, &server_address.sin_addr);

    int result = connect(server_socket, (struct sockaddr *)&server_address, address_length);
    if (result == -1)
    {
        cout << "error: failed to connect to server" << "\n";
        exit(1);
    }

    int optval = 1;
    setsockopt(server_socket, IPPROTO_TCP, TCP_NODELAY, &optval, sizeof(int));

    result = send(server_socket, client_id, strlen(client_id) + 1, 0);
    if (result == -1)
    {
        cout << "error: failed to send client id to server" << "\n";
        exit(1);
    }

    return server_socket;
}

int main(int argc, char *argv[])
{
    setvbuf(stdout, NULL, _IONBF, BUFSIZ);
    char *buffer = (char *)malloc(RECEIVE_BUFFER_SIZE * sizeof(char));

    int server_socket = setup_connection(argv[1], argv[2], atoi(argv[3]));

    struct pollfd poll_arr[2];
    poll_arr[0].fd = STDIN_FILENO;
    poll_arr[0].events = POLLIN;

    poll_arr[1].fd = server_socket;
    poll_arr[1].events = POLLIN;

    while (1)
    {
        int event_count = poll(poll_arr, 2, -1);
        if (event_count == -1)
        {
            cout << "error: poll failed" << "\n";
            exit(1);
        }

        for (int i = 0; i < 2; ++i)
        {
            memset(buffer, 0, RECEIVE_BUFFER_SIZE);

            if (poll_arr[i].fd == STDIN_FILENO && (poll_arr[i].revents & POLLIN))
            {
                handle_stdin_input(server_socket, buffer);
            }
            else if (poll_arr[i].fd == server_socket && (poll_arr[i].revents & POLLIN))
            {
                handle_server_input(server_socket, buffer);
            }
        }
    }

    free(buffer);
    return 0;
}
