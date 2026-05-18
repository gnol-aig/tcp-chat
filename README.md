# TCP Chat Server
An event-driven multi-client TCP chat server written in C using Linux POSIX sockets and the poll() I/O multiplexing API.

## Features
- Multi-client TCP chat server
- Event-driven architecture using poll()
- Nonblocking client sockets
- Dynamic client connection management
- Broadcast messaging system
- Graceful client disconnect handling
- Python benchmarking and stress testing tools
- Concurrent connection support
- Linux systems programming focused implementation

## Technologies
- C
- POSIX Sockets
- Linux poll()
- Nonblocking I/O
- TCP/IP Networking
- Python (benchmarking tools)
- CMake

## Architecture Overview
The server uses an event-driven architecture built around the Linux poll() system call.


## Performance Overview
### Connection Performance
| Metric | Result |
| :--- | :--- |
| **Successful Connections** | 200 |
| **Connection Errors** | 0 |
| **Mean Connection Time** | 0.060 ms |

### Broadcast Latency
| Metric | Result |
| :--- | :--- |
| **Mean Latency** | 0.049 ms |
| **Median Latency** | 0.041 ms |
| **p95 Latency** | 0.104 ms |

### Throughput
| Metric | Result |
| :--- | :--- |
| **Sender Throughput** | ~197k messages/sec |
| **Delivery Ratio** | 100% |
