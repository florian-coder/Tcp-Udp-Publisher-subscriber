# TCP-UDP Publisher-Subscriber

A lightweight publish–subscribe system where UDP publishers send messages to a central server, and TCP subscribers receive them based on topic subscriptions. The server supports wildcard topic matching (`+` for one segment, `*` for any sequence) using regex and handles reconnects using persistent client IDs.

## Project Structure

Files:
- `server.cpp` – server implementation
- `subscriber.cpp` – TCP client (subscriber) implementation
- `message.h` – message structures
- `utils.h` – common includes + defines
- `client.h` – client structure (stores client ID)
- `Makefile`

## Build

```bash
make
````

## Run

### Start server

```bash
./server <PORT>
```

### Start subscriber (TCP client)

```bash
./subscriber <ID> <SERVER_IP> <SERVER_PORT>
```

## How it Works

### Server (`server.cpp`)

The server opens **two sockets**:

* one for **TCP clients** (subscribers)
* one for **UDP clients** (publishers)

The TCP socket is set to listen for new connections. The server uses a `poll`-based loop to multiplex:

* `STDIN`
* TCP listening socket
* UDP socket
* all active TCP client sockets

`poll_arr` stores all file descriptors and is checked continuously for events.

#### STDIN

If an event occurs on `STDIN`, the server checks if the command is `exit` (the only accepted server command).
On `exit`, the server frees resources and closes all sockets (implicitly disconnecting all clients).

#### TCP connection (new client)

When a new TCP client connects:

1. The server `accept`s the connection and gets a new socket fd.
2. The fd is added to the `poll` vector.
3. The client sends its **ID** via `recv`.
4. The server checks the ID in a map that stores client status:

   * `1` = online
   * `0` = offline

Cases:

* **ID already online**: considered an invalid reconnect; the server closes the connection and removes the fd from `poll` (via `update_poll_fds`).
* **ID known but offline**: valid reconnect; server marks it online and replaces the old fd with the new one. Subscriptions/unsubscriptions remain from the previous session.
* **New ID**: server adds it to the status map and to the map that links `ID -> TCP fd`.

#### UDP message received (publisher -> server)

When a UDP message arrives, the server:

1. Extracts source **IP** and **port**
2. Builds a `tcp_msg` containing:

   * source IP + port
   * topic
   * parsed data formatted for TCP delivery

Message parsing is done based on `data_type`:

* **Type 0 (INT)**: read sign + integer value, convert from network to host byte order, apply sign.
* **Type 1 (SHORT_REAL)**: read 2-byte unsigned value, convert endianness.
* **Type 2 (FLOAT)**: read sign + integer part + exponent, compute final value (scaled by power of 10).
* **Type 3 (STRING)**: copy text payload and add `\0`.

After parsing, the server determines which subscribers should receive the message:

* It iterates through stored subscription patterns.
* If a pattern matches the message topic, it checks the subscriber list.
* For each subscriber, it also checks the subscriber’s unsubscribed patterns to avoid conflicts.
* A message is sent only if:

  * the client is **online**
  * the client **did not unsubscribe** from a matching pattern
  * the message was **not already sent** to that client (prevents duplicates when multiple patterns match the same topic, e.g. `upb/precis/100` matching both `upb/precis/+` and `upb/precis/*`)

#### TCP message received (subscriber commands)

When receiving data from an existing TCP client socket:

* `recv` returns **0 bytes**: client disconnected
  → server closes the socket, marks the client offline, removes fd from `poll`
* Otherwise: parse command

  * `subscribe <TOPIC>`: add to subscription set (`topic_subscribers[topic]`)
  * `unsubscribe <TOPIC>`: add to `client_unsubscribed_topics`

---

### Subscriber (`subscriber.cpp`)

On startup, the subscriber:

1. Creates a TCP socket and connects to the server using `<SERVER_IP> <SERVER_PORT>`
2. Sends its **ID** to register

Then it builds a `pollfd` vector monitoring:

* `STDIN`
* the TCP socket

It runs a loop calling `poll` and handling events:

#### STDIN commands

User input commands:

* `exit`: closes socket and terminates the subscriber
* `subscribe <TOPIC>` / `unsubscribe <TOPIC>`: sent to server for handling

#### TCP socket events (messages from server)

* If `recv` returns **0 bytes**: server closed → subscriber exits
* Otherwise: parse the received `tcp_msg` and print it

Output format follows:

```
<IP>:<PORT> - <TOPIC> - <TYPE> - <VALUE>
```

Type-specific printing:

* **INT**: print signed integer
* **SHORT_REAL**: `uint16_t / 100.00`, printed with `fixed << setprecision(2)`
* **FLOAT**: print using decimal exponent precision (`setprecision(power)`)
* **STRING**: print raw string

---

## Topic Matching (Wildcards + Regex)

The server uses regex-based matching for subscription patterns.

### Supported Wildcards

* `*` matches **any sequence of characters**, including `/`
* `+` matches **exactly one topic segment** (between two `/`)

### Pattern -> Regex conversion

A helper like `to_regex()` converts patterns into a `std::regex`.

Examples:

* `upb/+/100/*` → `^upb/[^/]+/100/.*$`
* `*/pressure` → `^.*/pressure$`

### Matching

A helper like `match()` uses `std::regex_match` to decide if a published topic matches a subscription pattern.

### Unsubscribe behavior

Clients may unsubscribe using patterns as well.
The server stores these patterns in `client_unsubscribed_topics` and checks them before sending messages.

---

## Headers

### `client.h`

Defines the client structure that stores the client ID.

### `utils.h`

Common header that includes all required system headers and project defines. Included by both server and subscriber.

### `message.h`

Message structures:

* `tcp_msg`

  * source port
  * source IP
  * topic (51 bytes to allow `\0` when topic is exactly 50 bytes)
  * data type (string format)
  * payload data

* `udp_msg`

  * topic (50 bytes)
  * `data_type` (1 byte)
  * payload buffer (1500 bytes)
  * used by the server to parse UDP publisher messages

```
```
