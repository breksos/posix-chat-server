# POSIX Chat Server

A multi-threaded TCP chat server written in C using POSIX threads and semaphores. Supports chat rooms, private messages, and rate-limited file transfers. Built as a systems programming final project.

## Architecture

```
                    ┌─────────────────────────────────┐
  client1 ──TCP──►  │  chatserver                     │
  client2 ──TCP──►  │  ┌──────────┐  pthread/client   │
  client3 ──TCP──►  │  │ clients[]│  mutex-protected   │
                    │  └──────────┘                   │
                    │  sem_t upload_slots (max 5)      │
                    │  server.log                      │
                    └─────────────────────────────────┘
```

Each connected client gets its own `pthread`. All shared state (client list, room membership) is protected by a `pthread_mutex`. File uploads are rate-limited with a POSIX semaphore (max 5 concurrent transfers).

## Features

| Feature | Details |
|---------|---------|
| Chat rooms | `/join`, `/leave` — up to 15 users per room |
| Broadcast | `/broadcast <msg>` — sends to all users in room |
| Private message | `/whisper <user> <msg>` — cross-room DM |
| File transfer | `/sendfile <file> <user>` — same room only |
| Upload queue | Semaphore-limited to 5 concurrent uploads |
| File validation | `.txt`, `.pdf`, `.jpg`, `.png` only, max 3 MB |
| Logging | All events timestamped to `server.log` |
| Graceful shutdown | `SIGINT` disconnects all clients and flushes log |

## Build & Run

```bash
make

# Terminal 1 — start server on port 5000
./chatserver 5000

# Terminal 2+ — connect clients
./chatclient 127.0.0.1 5000
```

## Commands

```
/join <room>              Join or switch to a room (alphanumeric name, max 32 chars)
/leave                    Leave current room
/broadcast <message>      Send message to everyone in your room
/whisper <user> <message> Send a private message to any connected user
/sendfile <file> <user>   Send a file to a user in your room
/exit                     Disconnect
```

## Concurrency Model

- **Client threads:** Each client runs in a detached `pthread`, isolated by the mutex on the client list.
- **Upload semaphore:** `sem_t upload_slots` initialized to 5 — threads block on `sem_wait()` if the queue is full, preventing server overload.
- **Shutdown:** `SIGINT` sets an atomic flag, closes all sockets, and calls `sem_destroy()` before exiting.

## Requirements

- Linux
- GCC with `-pthread`

## Example Log

See [`example_log.txt`](example_log.txt) for a sample session with two clients, room switching, file transfer, and graceful shutdown.
