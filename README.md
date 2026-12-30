# Grid Telemetry Platform

A monitoring platform for simulated power substations, running on Kubernetes. It collects readings in real time, detects faults and reports them to Telegram.

> **Status:** in development. The architecture is designed; the services are being built.

## Architecture

![Architecture diagram](docs/architecture.svg)

Editable source: [docs/architecture.drawio](docs/architecture.drawio)

1. **Simulator** generates voltage, current, frequency, transformer temperature and breaker state for each substation.
2. **Kafka** buffers the readings, so consumers can fail and catch up later.
3. **Writer** stores the readings in TimescaleDB.
4. **Detector** reads the same stream independently and opens or closes incidents.
5. **Notifier** sends new incidents to Telegram.

## Design goals

- **No data loss within the Kafka retention window.** Consumers commit offsets only after the database write, and duplicate readings are ignored.
- **Autoscaling by backlog.** KEDA scales Writer and Detector by Kafka consumer lag instead of CPU.
- **Two separate alert paths.** Notifier reports substation faults; Alertmanager reports failures of the platform itself, even when the database is down.

## Stack

| Area | Tools |
|---|---|
| Services | Python, asyncio |
| Streaming | Apache Kafka, Strimzi |
| Storage | PostgreSQL, TimescaleDB |
| Platform | Docker, Kubernetes (k3d), Helm, KEDA |
| Observability | Prometheus, Alertmanager, Grafana, Loki, Alloy |
| Testing and CI | pytest, GitHub Actions |
