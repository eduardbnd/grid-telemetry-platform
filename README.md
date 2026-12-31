# Grid Telemetry Platform

[![CI](https://github.com/eduardbnd/grid-telemetry-platform/actions/workflows/ci.yaml/badge.svg)](https://github.com/eduardbnd/grid-telemetry-platform/actions/workflows/ci.yaml)

A monitoring platform for 1,000 simulated power substations, running on Kubernetes. It collects readings in real time, detects faults and reports them to Telegram. It adds pods when the load grows and recovers from failures without losing readings.

This is a demo project that runs on one laptop. The substations are simulated; everything after the simulator is real.

![Substations dashboard with an open incident](docs/images/substations.png)

## Architecture

![Architecture diagram](docs/architecture.svg)

Editable source: [docs/architecture.drawio](docs/architecture.drawio)

1. **Simulator** sends voltage, current, frequency, transformer temperature and breaker state for each substation once per second.
2. **Kafka** stores the readings on three brokers, so consumers can stop and catch up later.
3. **Writer** saves the readings to TimescaleDB.
4. **Detector** reads the same stream independently and opens or closes incidents.
5. **Notifier** sends each opened and closed incident to Telegram.

Detector knows five kinds of fault. A reading has to stay bad for several seconds before an incident opens, so a single spike does not cause an alert.

| Fault | Opens when |
|---|---|
| Transformer overheating | above 90 °C for 10 s |
| Overcurrent | above 440 A for 10 s |
| Voltage out of range | below 9.5 kV or above 11 kV for 5 s |
| Circuit breaker open | immediately |
| No data | silent for 15 s while other substations keep sending |

<img src="docs/images/telegram.png" alt="Telegram messages about two faults" width="460">

## Design decisions

- **Save first, commit second.** Writer and Detector commit their Kafka offsets only after the database transaction. After a crash some readings are processed twice, and the primary key drops the copies.
- **Scaling by backlog, not by CPU.** KEDA watches how many readings are waiting in Kafka. While the database is down it ignores the backlog, because more pods would not help.
- **Incidents and messages cannot diverge.** Detector writes incidents to the database, and Notifier marks a message as sent only after Telegram accepts it. If Telegram is unavailable, the messages wait.
- **Two separate alert paths.** Notifier reports substation faults. Alertmanager reports failures of the platform itself, so it works even when the database is down.

## Test results

All tests ran on one laptop. "Sent" is the number of messages in Kafka, and "stored" is the number of rows in the database.

| Test | Result |
|---|---|
| Three node failures, one after another | 326,588 readings sent, 326,588 stored |
| Ten times the load (10,000 readings per second) | Writer scaled from 2 to 12 pods and back, Detector from 2 to 10 and back; 2,027,348 readings without gaps |
| Database down for 75 s | 455,585 readings sent, 455,585 stored |
| Six database restarts in one minute | No service crashed; 1,265,118 readings sent, 1,265,118 stored since the cluster was created |
| Telegram unavailable | Messages were delivered after it came back |
| Time from a confirmed fault to the Telegram message | 0.5 to 1.1 s |
| Everything from scratch with `make up` | about 6 minutes, with the service image layers already cached |

### Ten times the load

The backlog grows, KEDA adds pods, and they are removed when the load drops.

![Platform dashboard during the load test](docs/images/autoscaling.png)

### Database failure

The database was switched off at 23:34:39 for 75 seconds. The simulator kept sending, and about 81,000 readings waited in Kafka. When the database came back, KEDA added pods and the backlog was cleared in less than a minute. The short dip in sent readings at 23:36 is the simulator being paused to compare the totals.

![Platform dashboard during the database failure](docs/images/recovery.png)

Alertmanager reported the failure and the recovery to Telegram without using the database. These messages are from a repeat of the test:

<img src="docs/images/telegram-platform.png" alt="Telegram messages about the database failure and recovery" width="460">

### Problems the tests revealed

- **One DNS pod could stop Kafka for a minute.** When its node died, the brokers could not find each other to elect a new controller. Now every node has a DNS pod, and pods ask the local one first.
- **More Writers made the system slower.** Twelve pods used up the 25 database connections. The limit is now 100.
- **A database shutdown could crash a Writer.** If the connection closed in the middle of a query, the driver raised an error that the retry code did not expect. Kubernetes restarted the pod and no readings were lost. Now the service retries without a restart.
- **Averages hid a fault.** Grafana averaged readings over a minute and showed 62 °C instead of 96 °C. Temperature and current charts now show the maximum.

## Run it

You need Docker with about 11 GB of memory, [k3d](https://k3d.io), kubectl, Helm and make.

```sh
cp .env.example .env   # add your Telegram bot token and chat ID
make up                # create the cluster and install everything
make grafana           # open http://localhost:3000, no login needed
```

After `make up`, the pods are spread across three nodes. Each Kafka broker runs on its own node, so Kafka keeps working when one node fails:

```console
$ kubectl get pods -n grid -o custom-columns=NAME:.metadata.name,STATUS:.status.phase,NODE:.spec.nodeName
NAME                                       STATUS    NODE
database-0                                 Running   k3d-grid-telemetry-agent-0
detector-94fdf595f-9dp25                   Running   k3d-grid-telemetry-agent-1
detector-94fdf595f-w8czw                   Running   k3d-grid-telemetry-agent-0
kafka-broker-0                             Running   k3d-grid-telemetry-agent-0
kafka-broker-1                             Running   k3d-grid-telemetry-agent-1
kafka-broker-2                             Running   k3d-grid-telemetry-agent-2
kafka-entity-operator-7ff9b69889-tpzr5     Running   k3d-grid-telemetry-agent-1
kafka-extra-metrics-d694b55d-5kvp7         Running   k3d-grid-telemetry-agent-0
notifier-5d89b8685c-n2ntc                  Running   k3d-grid-telemetry-agent-1
simulator-6ddcc9fb5-t6grw                  Running   k3d-grid-telemetry-agent-2
strimzi-cluster-operator-6f97c554f-7jb7s   Running   k3d-grid-telemetry-agent-1
writer-799c46497c-jf7ws                    Running   k3d-grid-telemetry-agent-1
writer-799c46497c-qvx29                    Running   k3d-grid-telemetry-agent-2
```

Cause a fault and watch the dashboard and Telegram:

```sh
kubectl --context k3d-grid-telemetry -n grid exec deploy/simulator -- \
  python -m grid_telemetry.fault overheat PS-0007 --seconds 30
```

Other faults are `voltage`, `overcurrent`, `breaker_open` and `silence`.

| Command | What it does |
|---|---|
| `make load-high` / `make load-normal` | Send ten times more readings, or return to normal |
| `make stop` / `make start` | Stop the cluster and keep its data, or start it again |
| `make deploy` | Rebuild and update the services |
| `make delete` | Delete the cluster and all its data |

To run only the services, without Kubernetes and monitoring, use `docker compose up --build`.

### Tests

```sh
python3.14 -m venv .venv && .venv/bin/pip install -e '.[dev]'
make test
```

This runs the service tests, the alert rule tests and the manifest checks. GitHub Actions runs the same checks on every push and also builds the image.

## Limitations

- There is one database instance. While it is down, readings wait in Kafka. Its size limit is enough for about 7 hours at normal load, or 40 minutes at ten times the load. After that the oldest readings are deleted.
- Recovery takes time: after a node failure, writes to Kafka can pause for about 20 seconds.
- After scaling down, both Writers can end up on the same node. If it fails, readings wait in Kafka until new pods start.
- All nodes run on one laptop, and nothing outside it reports that the laptop or Prometheus has stopped.
- Kafka has no encryption or authentication inside the cluster.
- A Telegram message can arrive twice if Notifier crashes right after sending it.
- CPU limits are deliberately small, so that autoscaling is visible on a laptop.

## Stack

| Area | Tools |
|---|---|
| Services | Python, asyncio |
| Streaming | Apache Kafka, Strimzi |
| Storage | PostgreSQL, TimescaleDB |
| Platform | Docker, Kubernetes (k3d), Helm, KEDA |
| Observability | Prometheus, Alertmanager, Grafana, Loki, Alloy |
| Testing and CI | pytest, promtool, kubeconform, GitHub Actions |
