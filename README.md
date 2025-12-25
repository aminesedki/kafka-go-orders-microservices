# Orders Microservices with Kafka and Golang

A simple event-driven microservices project built around **Apache Kafka**. The system demonstrates how multiple services communicate asynchronously using Kafka topics, with Docker Compose for local development and **Kafka UI** for observability.

---

## 🧭 Architecture Overview

![Architecture Diagram](docs/architecture.png)

> 📐 **Architecture diagram** showing services, Kafka topics, and data flow.

### Runtime Logs Example

Below is an example of real-time logs produced by the services while processing orders:

![Kafka Logs Screenshot](docs/logs.png)

> 📸 **Runtime logs screenshot** showing services producing and consuming Kafka events.

### Services & Topics

- **Orders Service**
  - Produces order events to **`order-details`** topic

- **Transaction Service**
  - Consumes from **`order-details`**
  - Processes payments / transactions
  - Produces results to **`order-processed`**

- **Notification Service**
  - Consumes from **`order-processed`**
  - Sends notifications (email, SMS, etc.)

- **Analytics Service**
  - Consumes from **`order-processed`**
  - Aggregates metrics such as total orders and revenue

- **Kafka**
  - Message broker (KRaft mode, no Zookeeper)

- **Kafka UI**
  - Web interface to inspect brokers, topics, messages, and consumer groups

---

## 📦 Kafka Topics

| Topic Name        | Produced By         | Consumed By                         |
|------------------|---------------------|-------------------------------------|
| `order-details`  | Orders Service      | Transaction Service                 |
| `order-processed`| Transaction Service | Notification Service, Analytics     |

Topics are automatically created at startup by a **Kafka init container**.

---

## 🐳 Local Development (Docker Compose)

### Prerequisites

- Docker
- Docker Compose v2+

### Start the full stack (detached)

```bash
docker compose up -d --build
```

This starts Kafka, Kafka UI, and all microservices in the background.

### Run a single service manually

You can also run an individual service in the foreground (useful for debugging):

```bash
docker compose run --rm order
```

Example: run analytics only

```bash
docker compose run --rm analytics
```

### View logs

Follow logs for all services:

```bash
docker compose logs -f
```

Follow logs for a specific service:

```bash
docker compose logs -f order
docker compose logs -f analytics
```

### Stop & clean everything

```bash
docker compose down -v
```

---

## 🌐 Kafka UI

Access Kafka UI at:

```
http://localhost:8080
```

You can:
- Browse topics
- Inspect messages
- Monitor consumer groups

---

## 🔌 Kafka Configuration

Inside containers, services connect to Kafka using:

```
kafka:29092
```

This value is injected via the environment variable:

```bash
KAFKA_BOOTSTRAP_SERVERS=kafka:29092
```

---

## 🧠 Design Principles

- Event-driven architecture
- Loose coupling via Kafka topics
- One topic per domain event
- Consumers validate message schema defensively
- Infrastructure managed via Docker Compose

## 📄 License

MIT License

---

If you’re new to Kafka or event-driven systems, this project is intentionally simple and designed for learning and experimentation.

