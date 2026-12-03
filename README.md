# 🌐 Distributed Systems Playground

A living repository of code experiments, prototypes, and implementations exploring core concepts in distributed systems engineering and system design. 

This repo serves as a personal sandbox for building things from scratch, breaking them, simulating network failures, and understanding how scalable systems work under the hood.

---

## 🎯 Goals & Focus Areas

* **Consensus & Coordination:** Raft, Paxos, leader election, distributed locks.
* **Storage & Replication:** Key-value stores, write-ahead logs (WAL), consistent hashing, sharding, quorum reads/writes.
* **Messaging & Streaming:** Pub/Sub brokers, message queues, event-driven architectures.
* **Resilience & Fault Tolerance:** Rate limiters, circuit breakers, gossip protocols, failure detectors.
* **Time & Ordering:** Lamport timestamps, vector clocks, Hybrid Logical Clocks (HLC).

---

## 🗂️ Repository Index

*A quick overview of the experiments currently in this repository.*

| Directory | Topic / Concept | Description | Status |
| :--- | :--- | :--- | :--- |
| [`/consistent-hashing`](./consistent-hashing) | Partitioning | Implementation of a hash ring with virtual nodes. | ✅ Complete |
| [`/raft-consensus`](./raft-consensus) | Consensus | Basic leader election and log replication prototype. | 🚧 In Progress |
| [`/rate-limiter`](./rate-limiter) | Traffic Control | Token bucket and sliding window rate limiters. | 📝 Planned |
| [`/kv-store`](./kv-store) | Storage Engine | Simple LSM-tree / WAL-backed key-value store. | 📝 Planned |

*(Note: Update this table as new folders are added!)*

---

## 🛠️ Tech Stack & Tools

* **Languages:** `[e.g., Go, Rust, Python, Java]`
* **Communication:** `[e.g., gRPC, Protobuf, Raw TCP/UDP, HTTP/REST]`
* **Infrastructure / Testing:** `[e.g., Docker, Docker Compose, Chaos Mesh]`

---

## 🚀 Running the Experiments

Each directory is self-contained and includes its own `README.md` with specific instructions, architecture notes, and trade-offs.

To run a typical experiment locally:

```bash
# 1. Clone the repository
git clone https://github.com/pradeepkr007/Distributed_systems.git
cd <your-repo-name>

# 2. Navigate to a specific experiment
cd consistent-hashing

# 3. Follow the local setup or run command (e.g., using Docker or language CLI)
docker-compose up --build
```

---

## 📚 References & Inspiration

Resources that heavily influence the experiments in this repo:
* *Designing Data-Intensive Applications* by Martin Kleppmann
* *Distributed Systems* (MIT 6.5840 / 6.824)
* *Database Internals* by Alex Petrov
* [Jepsen](https://jepsen.io) analyses and fault-injection concepts

---

## ⚠️ Disclaimer

The code in this repository is written for **learning and experimentation**. It prioritizes clarity and conceptual understanding over production readiness, security, or edge-case hardening.

---

## 📄 License

This project is licensed under the [MIT License](LICENSE).
