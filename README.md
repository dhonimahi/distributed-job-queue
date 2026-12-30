# Distributed Job Queue System (TLS/TCP)

A fault-tolerant **Distributed Job Queue System** built with low-level Python TCP sockets, SSL/TLS encryption, and multithreading. Multiple clients submit arithmetic jobs concurrently while worker nodes pull, safely evaluate, and return results through a centralized server.

> **Course Context:** Computer Networks (CN) Project — Semester 4

## Features

- **SSL/TLS-secured communication** with X.509 certificate verification (CN + Subject Alternative Name).
- **Centralized multithreaded server** handling concurrent clients and workers via thread-safe queue and lock primitives.
- **Fault tolerance** — automatically re-queues an in-flight job if its assigned worker disconnects unexpectedly.
- **Safe task evaluation** — workers use an AST-based arithmetic evaluator (`+`, `-`, `*`, `/`, `//`, `%`, `**`) instead of raw `eval()`.
- **Tkinter GUI client** with thread-safe result polling (`root.after`), Enter-to-submit, and response-time tracking.
- **Configurable hosts/ports** via CLI flags (`--host`, `--port`) or environment variables (`SERVER_HOST`, `SERVER_PORT`).

## Architecture

```mermaid
flowchart LR
    C1["Client (Tkinter GUI)"] -- "TLS / TCP: SUBMIT, GET_RESULT" --> S["Job Queue Server\n(Central Queue + Threads)"]
    S -- "TLS / TCP: JOB / NO_JOB" --> W1["Worker Node 1\n(Safe AST Eval)"]
    S -- "TLS / TCP: JOB / NO_JOB" --> W2["Worker Node 2\n(Safe AST Eval)"]
    W1 -- "DONE:job_id:result" --> S
    W2 -- "DONE:job_id:result" --> S
```

## Wire Protocol

| Direction | Message | Description |
| :--- | :--- | :--- |
| Client → Server | `SUBMIT:<job_id>:<expr>` | Enqueues a new arithmetic job |
| Server → Client | `ACK:<job_id>` | Confirms job was queued |
| Client → Server | `GET_RESULT:<job_id>` | Polls status/result of a job |
| Server → Client | `RESULT:<job_id>:<value\|NOT_READY>` | Returns result or pending status |
| Worker → Server | `WORKER` | Identifies connection as a worker node |
| Server → Worker | `JOB:<job_id>:<expr>` / `NO_JOB` | Assigns work or signals idle queue |
| Worker → Server | `DONE:<job_id>:<result>` | Reports evaluated result |

## Project Structure

```text
.
├── job_queue_project/
│   ├── generate_cert.py   # Self-signed TLS certificate & key generator
│   ├── server.py          # Multithreaded TLS job queue server
│   ├── worker.py          # Worker node with safe AST expression evaluator
│   └── client.py          # Tkinter desktop client GUI
├── Distributed Job Queue System.docx
├── requirements.txt
├── LICENSE
└── README.md
```

*(Generated `server.crt`, `server.key`, and backup archives are excluded via `.gitignore`.)*

## Getting Started

### 1. Install Dependencies

Requires Python 3.10+ (with Tkinter enabled for the GUI client).

```bash
pip install -r requirements.txt
```

### 2. Generate TLS Certificate

For local testing (`127.0.0.1`):

```bash
python job_queue_project/generate_cert.py
```

For LAN deployment, pass the server's reachable IP or hostname:

```bash
python job_queue_project/generate_cert.py --host <SERVER_IP>
```

> **Note:** Never commit `server.key`. Copy only `server.crt` to remote worker/client machines so they can verify the server.

### 3. Start the Server

```bash
python job_queue_project/server.py --host 0.0.0.0 --port 5001
```

### 4. Start One or More Workers

```bash
python job_queue_project/worker.py --host 127.0.0.1 --port 5001
```

### 5. Launch the Client GUI

```bash
python job_queue_project/client.py --host 127.0.0.1 --port 5001
```

Submit expressions such as `2+3`, `(10+5)*4`, or `2**8` to see concurrent execution and round-trip times.

## Security Notes

- **Private keys stay local:** `.gitignore` blocks `*.key` and `*.crt`.
- **No arbitrary code execution:** `worker.py` parses tasks with `ast.parse(..., mode="eval")` and rejects anything outside numeric literals and basic arithmetic operators.
- **Exponent guard:** `**` exponents larger than `1000` are rejected to avoid resource exhaustion.

## License

MIT License — see [LICENSE](LICENSE).
