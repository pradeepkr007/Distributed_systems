# 🌐 Distributed Systems Playground

A living repository of code experiments, prototypes, and implementations exploring core concepts in distributed systems engineering and system design. 

This repo serves as a personal sandbox for building things from scratch, breaking them, simulating network failures, and understanding how scalable systems work under the hood.

---

## 🎯 Goals & Focus Areas
* **Messaging & Streaming:** Pub/Sub brokers, message queues, event-driven architectures.
* **Resilience & Fault Tolerance:** Rate limiters, circuit breakers, gossip protocols, failure detectors.
* **Storage & Replication:** Key-value stores, write-ahead logs (WAL), consistent hashing, sharding, quorum reads/writes.


---

## 🗂️ Repository Index

*A quick overview of the experiments currently in this repository.*

| Directory | Topic / Concept | Description | Status |
| :--- | :--- | :--- | :--- |
| [`/notifications_system`](./notifications_system) | Partitioning / Queuing / Load Handling | Implementation of a distributed scalable notification system. | ✅ Complete |
| [`/distributed-logging`](./distributed-logging) | Partitioning / Queuing / Load Handling | Implementation of a distributed Logging system. | ✅ Complete |


*(Note: Update this table as new folders are added!)*

---

## 🛠️ Tech Stack & Tools

* **Languages:** `[ Python, Java]`
* **Communication:** `[ HTTP/REST]`
* **Infrastructure / Testing:** `[ Docker Compose ]`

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
