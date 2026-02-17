#include <iostream>
#include <sys/socket.h>
#include <arpa/inet.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <cstdlib>
#include <unistd.h>
#include <string.h>
#include <stdlib.h>
#include <poll.h>
#include <sstream>
#include <map>
#include <set>
#include <vector>
#include <cmath>
#include <numeric>
#include "utils.h"
#include <regex>

using namespace std;

string to_regex(const string &pattern)
{
    string regex_pattern;
    const string special_chars = R"(\.^$|()[]{}*+?)";

    for (char c : pattern)
    {
        if (c == '*')
        {
            regex_pattern += ".*";
        }
        else if (c == '+')
        {
            regex_pattern += "[^/]+";
        }
        else
        {
            if (special_chars.find(c) < special_chars.size())
                regex_pattern += '\\'; // escape special char
            regex_pattern += c;
        }
    }

    return "^" + regex_pattern + "$";
}

bool match(const string &pattern, const string &topic)
{
    string regex_pattern = to_regex(pattern);
    regex re(regex_pattern);
    return regex_match(topic, re);
}

void update_poll_arr(struct pollfd poll_arr[MAX_NUM_CONNECTIONS], int fd, int &nr_connections)
{
    auto new_end = remove_if(poll_arr, poll_arr + nr_connections, [fd](const pollfd &p)
                             { return p.fd == fd; });

    nr_connections = distance(poll_arr, new_end);
}

bool has_client_unsubscribed(string client_id, string topic, map<string, unordered_set<string>> &client_unsubscribed_topics)
{
    bool is_unsubscribed = false;
    if (client_unsubscribed_topics.count(client_id))
    {
        for (const auto &unsubscribed_pattern : client_unsubscribed_topics[client_id])
        {
            if (match(unsubscribed_pattern, topic))
            {
                is_unsubscribed = true;
                break;
            }
        }
    }

    return is_unsubscribed;
}

void send_message_to_clients(const tcp_msg &message, const string &topic,
                             map<string, int> &client_send_sockets,
                             map<string, int> &client_status,
                             map<string, unordered_set<string>> &topic_subscribers,
                             map<string, unordered_set<string>> &client_unsubscribed_topics)
{
    unordered_set<string> already_sent; // Track clients who have already received the message

    for (const auto &[subscribed_pattern, clients] : topic_subscribers)
    {
        if (match(subscribed_pattern, topic))
        {
            for (const auto &client_id : clients)
            {
                // skip sending if client unsubscribed from a matching topic
                if (has_client_unsubscribed(client_id, topic, client_unsubscribed_topics))
                {
                    continue;
                }

                // send if the client is online and hasn't received the message on this topic
                if (client_status[client_id] == 1 && already_sent.find(client_id) == already_sent.end())
                {
                    int socket_fd = client_send_sockets[client_id];
                    int sent_bytes = send(socket_fd, (char *)&message, sizeof(message), 0);
                    if (sent_bytes == -1)
                    {
                        perror("send");
                        exit(EXIT_FAILURE);
                    }
                    already_sent.insert(client_id); // message on this topic sent to client
                }
            }
        }
    }
}

void handle_int(const udp_msg *buffer, tcp_msg &to_send_message,
                map<string, int> &client_send_sockets,
                map<string, int> &client_status,
                map<string, unordered_set<string>> &topic_subscribers,
                map<string, unordered_set<string>> &client_unsubscribed_topics)
{
    strcpy(to_send_message.data_type, "INT");

    uint8_t sign;
    memcpy(&sign, buffer->data, sizeof(uint8_t));

    int number;
    memcpy(&number, buffer->data + 1, sizeof(int));
    number = ntohl(number);

    if (sign == 1)
    {
        number = -number;
    }

    memcpy(to_send_message.data, &number, sizeof(int));

    send_message_to_clients(
        to_send_message,
        to_send_message.topic,
        client_send_sockets,
        client_status,
        topic_subscribers,
        client_unsubscribed_topics);
}

void handle_short_real(const udp_msg *buffer, tcp_msg &to_send_message,
                       map<string, int> &client_send_sockets, map<string, int> &client_status, map<string, unordered_set<string>> &topic_subscribers,
                       map<string, unordered_set<string>> &client_unsubscribed_topics)
{
    strcpy(to_send_message.data_type, "SHORT_REAL");

    uint16_t message_short;
    memcpy(&message_short, buffer->data, sizeof(uint16_t));
    message_short = ntohs(message_short);
    memcpy(to_send_message.data, &message_short, sizeof(uint16_t));

    send_message_to_clients(to_send_message, to_send_message.topic, client_send_sockets, client_status, topic_subscribers, client_unsubscribed_topics);
}

void handle_float(const udp_msg *buffer, tcp_msg &msg,
                  map<string, int> &client_sockets,
                  map<string, int> &client_status,
                  map<string, unordered_set<string>> &topic_subscribers,
                  map<string, unordered_set<string>> &client_unsubscribed_topics)
{
    strcpy(msg.data_type, "FLOAT");

    uint8_t sign = 0, power = 0;
    uint32_t raw_value = 0;
    float result;

    // extract sign
    memcpy(&sign, buffer->data, sizeof(uint8_t));

    // extract value and convert
    memcpy(&raw_value, buffer->data + 1, sizeof(uint32_t));
    raw_value = ntohl(raw_value);

    // extract power
    memcpy(&power, buffer->data + 1 + sizeof(uint32_t), sizeof(uint8_t));

    // compute float
    float divisor = pow(10, power);
    result = (sign == 1) ? (-1.0f * raw_value / divisor) : (raw_value / divisor);

    // copy data and power
    memcpy(msg.data, &result, sizeof(float));
    memcpy(msg.data + sizeof(float), &power, sizeof(uint8_t));

    send_message_to_clients(msg, msg.topic, client_sockets, client_status, topic_subscribers, client_unsubscribed_topics);
}

void handle_string(const udp_msg *buffer, tcp_msg &to_send_message,
                   map<string, int> &client_send_sockets, map<string, int> &client_status, map<string, unordered_set<string>> &topic_subscribers,
                   map<string, unordered_set<string>> &client_unsubscribed_topics)
{
    strcpy(to_send_message.data_type, "STRING");

    memcpy(to_send_message.data, buffer->data, 1500);
    memcpy(to_send_message.data + 1500, "\0", 1);

    send_message_to_clients(to_send_message, to_send_message.topic, client_send_sockets, client_status, topic_subscribers, client_unsubscribed_topics);
}

void initialize_sockets(int &socket_udp, int &socket_tcp, struct sockaddr_in &sockaddr_udp,
                        struct sockaddr_in &sockaddr_tcp, int port)
{
    sockaddr_udp.sin_family = AF_INET;
    sockaddr_udp.sin_port = htons(port);
    sockaddr_udp.sin_addr.s_addr = INADDR_ANY;

    sockaddr_tcp.sin_family = AF_INET;
    sockaddr_tcp.sin_port = htons(port);
    sockaddr_tcp.sin_addr.s_addr = INADDR_ANY;

    socket_udp = socket(PF_INET, SOCK_DGRAM, 0);
    if (socket_udp == -1)
    {
        perror("Error creating UDP socket");
        exit(1);
    }

    socket_tcp = socket(AF_INET, SOCK_STREAM, 0);
    if (socket_tcp == -1)
    {
        perror("Error creating TCP socket");
        exit(1);
    }

    int enable = 1;
    if (setsockopt(socket_tcp, SOL_SOCKET, SO_REUSEADDR, &enable, sizeof(enable)) < 0 ||
        setsockopt(socket_udp, SOL_SOCKET, SO_REUSEADDR, &enable, sizeof(enable)) < 0)
    {
        perror("setsockopt failed");
        exit(1);
    }

    if (bind(socket_udp, (struct sockaddr *)&sockaddr_udp, sizeof(sockaddr_udp)) < 0 ||
        bind(socket_tcp, (struct sockaddr *)&sockaddr_tcp, sizeof(sockaddr_tcp)) < 0)
    {
        perror("Bind failed");
        exit(1);
    }

    if (listen(socket_tcp, 10) < 0)
    {
        perror("Listen failed");
        exit(1);
    }
}

// Function to read input from stdin
int read_from_stdin(char *buffer, int buffer_size)
{
    int read_bytes = read(STDIN_FILENO, buffer, buffer_size);
    if (read_bytes == -1)
    {
        cerr << "Error reading" << endl;
        exit(1);
    }
    return read_bytes;
}

// Function to handle the "exit" command
void handle_exit_command(char *buffer, struct pollfd poll_arr[], int &num_connections)
{
    free(buffer);
    for (int i = 0; i < num_connections; ++i)
    {
        close(poll_arr[i].fd);
    }
    exit(0);
}

void handle_stdin_input(char *buffer, int buffer_size, struct pollfd poll_arr[], int &num_connections)
{
    int read_bytes = read_from_stdin(buffer, buffer_size);

    if (strncmp(buffer, "exit", 4) == 0)
    {
        handle_exit_command(buffer, poll_arr, num_connections);
    }

    cout << "Command is invalid" << endl;
}

void handle_udp_message(int socket_udp, char *buffer, socklen_t &udp_length,
                        sockaddr_in &udp_addr, tcp_msg &to_send_message,
                        map<string, int> &client_send_socket,
                        map<string, int> &client_status,
                        map<string, unordered_set<string>> &topic_subscribers,
                        map<string, unordered_set<string>> &client_unsubscribed_topics)
{
    udp_msg *msg = (udp_msg *)buffer;

    int recv_bytes = recvfrom(socket_udp, buffer, BUFFER_SIZE, 0,
                              (struct sockaddr *)&udp_addr, &udp_length);
    if (recv_bytes == -1)
    {
        cout << "recv udp err" << endl;
        exit(1);
    }

    // Fill message info
    to_send_message.udp_ip = udp_addr.sin_addr;
    to_send_message.udp_port = ntohs(udp_addr.sin_port);
    strncpy(to_send_message.topic, msg->topic, 50);
    to_send_message.topic[50] = '\0';

    uint8_t message_data_type = msg->data_type;

    switch (message_data_type)
    {
    case 0:
        handle_int(msg, to_send_message, client_send_socket, client_status, topic_subscribers, client_unsubscribed_topics);
        break;
    case 1:
        handle_short_real(msg, to_send_message, client_send_socket, client_status, topic_subscribers, client_unsubscribed_topics);
        break;
    case 2:
        handle_float(msg, to_send_message, client_send_socket, client_status, topic_subscribers, client_unsubscribed_topics);
        break;
    case 3:
        handle_string(msg, to_send_message, client_send_socket, client_status, topic_subscribers, client_unsubscribed_topics);
        break;
    default:
        cerr << "Unknown data type: " << (int)message_data_type << endl;
        break;
    }
}

void handle_new_tcp_connection(int socket_tcp,
                               struct pollfd *poll_arr,
                               int &num_connections,
                               char *buffer,
                               struct sockaddr_in &client_addr,
                               socklen_t &tcp_length,
                               int &nagle_disable,
                               map<int, Client> &corresponding_client_socket,
                               map<string, int> &client_status,
                               map<string, int> &client_send_socket)
{
    int new_sock = accept(socket_tcp, (struct sockaddr *)&client_addr, &tcp_length);
    if (new_sock == -1)
    {
        cout << "accept connection err\n";
        exit(1);
    }

    if (setsockopt(new_sock, IPPROTO_TCP, TCP_NODELAY, &nagle_disable, sizeof(int)) == -1)
    {
        cout << "setsockopt err\n";
        exit(1);
    }

    poll_arr[num_connections].fd = new_sock;
    poll_arr[num_connections].events = POLLIN;
    poll_arr[num_connections].revents = 0;
    num_connections++;

    int bytes_received = recv(new_sock, buffer, 11, 0);
    if (bytes_received == -1)
    {
        cout << "recv err tcp\n";
        exit(1);
    }

    string client_id = buffer;

    if (client_status.count(client_id) == 1)
    {
        if (client_status[client_id] == 1)
        {
            cout << "Client " << client_id << " already connected.\n";
            close(new_sock);
            update_poll_arr(poll_arr, new_sock, num_connections);
            return;
        }

        client_status[client_id] = 1;

        for (auto it = corresponding_client_socket.begin(); it != corresponding_client_socket.end(); ++it)
        {
            if (it->second.id == client_id)
            {
                Client client_copy = it->second;
                corresponding_client_socket.erase(it);
                corresponding_client_socket[new_sock] = client_copy;
                break;
            }
        }
    }
    else
    {
        Client new_client;
        new_client.id = client_id;
        corresponding_client_socket[new_sock] = new_client;
        client_status[client_id] = 1;
    }

    client_send_socket[client_id] = new_sock;

    cout << "New client " << client_id << " connected from "
         << inet_ntoa(client_addr.sin_addr) << ":" << ntohs(client_addr.sin_port) << ".\n";
}

void handle_tcp_client_command(int client_fd, char *buffer,
                               map<int, Client> &corresponding_client_socket,
                               map<string, unordered_set<string>> &topic_subscribers,
                               map<string, unordered_set<string>> &client_unsubscribed_topics,
                               map<string, int> &client_status,
                               map<string, int> &client_send_socket,
                               struct pollfd *poll_arr, int &num_connections)
{
    int received = recv(client_fd, buffer, BUFFER_SIZE, 0);
    if (received == -1)
    {
        cout << "RECV ERROR\n";
        exit(1);
    }

    string client_id = corresponding_client_socket[client_fd].id;

    if (received == 0)
    {
        cout << "Client " << client_id << " disconnected.\n";
        client_status[client_id] = 0;
        client_send_socket.erase(client_id);
        close(client_fd);
        update_poll_arr(poll_arr, client_fd, num_connections);
        return;
    }

    char *cmd = strtok(buffer, " ");
    if (cmd == nullptr)
        return;

    if (strcmp(cmd, "subscribe") == 0)
    {
        char *topic = strtok(nullptr, " ");
        if (topic)
            topic_subscribers[topic].insert(client_id);
    }
    else if (strcmp(cmd, "unsubscribe") == 0)
    {
        char *topic = strtok(nullptr, " ");
        if (topic)
            client_unsubscribed_topics[client_id].insert(topic);
    }
}

int main(int argc, char *argv[])
{
    setvbuf(stdout, NULL, _IONBF, BUFSIZ);
    char *buffer = (char *)malloc(BUFFER_SIZE * sizeof(char));

    int res;
    int num_connections = 3;
    int nagle_disable = 1;

    struct sockaddr_in sockaddr_udp, sockaddr_tcp;
    int port = atoi(argv[1]);
    int socket_udp, socket_tcp;
    initialize_sockets(socket_udp, socket_tcp, sockaddr_udp, sockaddr_tcp, port);
    struct pollfd poll_arr[MAX_NUM_CONNECTIONS];

    map<int, Client> corresponding_client_socket;
    map<string, int> client_status;
    map<string, unordered_set<string>> topic_subscribers;
    map<string, int> client_send_socket;
    map<string, unordered_set<string>> client_unsubscribed_topics;

    tcp_msg to_send_message;
    udp_msg received_message;

    struct sockaddr_in new_tcp_connection_socket_addr;
    struct sockaddr_in new_udp_connectioon_socket_addr;
    socklen_t tcp_length = sizeof(struct sockaddr);
    socklen_t udp_length = sizeof(struct sockaddr);

    int fd_num_max = socket_tcp;

    int new_tcp_conn_socket;

    poll_arr[STDIN_FILENO].fd = 0;
    poll_arr[STDIN_FILENO].events = POLLIN;

    poll_arr[1].fd = socket_tcp;
    poll_arr[1].events = POLLIN;

    poll_arr[2].fd = socket_udp;
    poll_arr[2].events = POLLIN;

    while (1)
    {
        int number_events = poll(poll_arr, num_connections, -1);
        if (number_events == -1)
            exit(1);

        for (int i = 0; i < num_connections; i++)
        {
            memset(buffer, 0, BUFFER_SIZE); // clear bufffer

            if (poll_arr[i].revents & POLLIN)
            {
                if (poll_arr[i].fd == STDIN_FILENO)
                {
                    handle_stdin_input(buffer, BUFFER_SIZE, poll_arr, num_connections);
                }
                else if (poll_arr[i].fd == socket_tcp)
                {
                    handle_new_tcp_connection(socket_tcp,
                                              poll_arr,
                                              num_connections,
                                              buffer,
                                              new_tcp_connection_socket_addr,
                                              tcp_length,
                                              nagle_disable,
                                              corresponding_client_socket,
                                              client_status,
                                              client_send_socket);
                }

                else if (poll_arr[i].fd == socket_udp)
                {
                    handle_udp_message(socket_udp, buffer, udp_length,
                                       new_udp_connectioon_socket_addr, to_send_message,
                                       client_send_socket, client_status,
                                       topic_subscribers, client_unsubscribed_topics);
                }
                else
                {
                    handle_tcp_client_command(poll_arr[i].fd, buffer,
                                              corresponding_client_socket,
                                              topic_subscribers,
                                              client_unsubscribed_topics,
                                              client_status,
                                              client_send_socket,
                                              poll_arr, num_connections);
                }
            }
        }
    }

    return 0;
}
