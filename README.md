# Scalable Online Exam Server (TCP Transport, Load Testing & Hardening)

A fault-tolerant, durable TCP examination server implemented in Python using two concurrency architectures (**V1: Thread-per-connection** on port `9000` and **V3: Asyncio event-driven** on port `9001`), backed by **SQLite WAL mode** (`PRAGMA synchronous=FULL`) with durable group commit.

## Setup (Ubuntu / WSL)
```bash
cd ~/online-exam-server
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

## Start the Servers
Threaded Server (port `9000`):
```bash
python -m app.server_threaded
```

Asyncio Server (port `9001`):
```bash
python -m app.server_async
```

## Run the Complete Automated Test Suite
```bash
python -m unittest discover -s tests -v
```

## Load Testing & Transport Experiments
Single-scenario load tests (example: 2,000 clients against asyncio):
```bash
python -m loadtest.client --host 127.0.0.1 --port 9001 --clients 2000 --scenario login_burst --burst-window 10
python -m loadtest.client --host 127.0.0.1 --port 9001 --clients 2000 --scenario exam_flow --burst-window 30 --save-rounds 2 --save-interval 30
python -m loadtest.client --host 127.0.0.1 --port 9001 --clients 2000 --scenario submit_burst --burst-window 0
```

Run the full E1–E8 benchmark suite and regenerate charts & HTML report:
```bash
python -m loadtest.run_experiments
python -m loadtest.run_extra_experiments
python docs/generate_charts.py
python docs/build_printable_report.py
```

## Documentation & Demo
- Technical Report (Markdown): [docs/REPORT.md](docs/REPORT.md)
- Printable Report (HTML -> Browser Print to PDF): [docs/REPORT.html](docs/REPORT.html)
- 10-Minute Live Demo & Viva Q&A: [docs/DEMO_AND_VIVA.md](docs/DEMO_AND_VIVA.md)
- Live Student Demo Script: `python -m loadtest.demo_student --port 9001`
