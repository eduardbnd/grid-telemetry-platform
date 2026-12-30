# Every command names the cluster explicitly, so it can never touch another one.
CONTEXT := k3d-grid-telemetry
NAMESPACE := grid
KUBECTL := kubectl --context $(CONTEXT) --namespace $(NAMESPACE)
HELM := helm --kube-context $(CONTEXT) --namespace $(NAMESPACE)
HELM_MONITORING := helm --kube-context $(CONTEXT) --namespace monitoring upgrade --install

STRIMZI_VERSION := 1.4.0
PROMETHEUS_STACK_VERSION := 96.14.0
PROMETHEUS_VERSION := v3.17.0-distroless
LOKI_VERSION := 22.8.1
ALLOY_VERSION := 1.17.0
KUBECONFORM_VERSION := v0.8.0
CRD_SCHEMAS := https://raw.githubusercontent.com/datreeio/CRDs-catalog/main/{{.Group}}/{{.ResourceKind}}_{{.ResourceAPIVersion}}.json
KEDA_VERSION := 2.21.2

.PHONY: up cluster monitoring kafka keda secrets deploy load-high load-normal grafana test test-alerts test-manifests start stop delete

up: cluster monitoring kafka keda deploy ## Create everything from scratch

cluster: ## Create the cluster
	k3d cluster create --config k8s/k3d.yaml
	# One DNS pod per node, and pods ask the one on their own node first. Otherwise a
	# dead node breaks name lookups everywhere, and Kafka cannot elect a new controller.
	kubectl --context $(CONTEXT) -n kube-system wait deploy/coredns --for=create --timeout=2m
	kubectl --context $(CONTEXT) -n kube-system scale deploy/coredns --replicas=4
	kubectl --context $(CONTEXT) -n kube-system patch service kube-dns \
		-p '{"spec":{"trafficDistribution":"PreferSameNode"}}'
	kubectl --context $(CONTEXT) -n kube-system rollout status deploy/coredns --timeout=2m

monitoring: secrets ## Install Prometheus, Alertmanager, Grafana, Loki and Alloy
	$(HELM_MONITORING) loki loki --repo https://grafana-community.github.io/helm-charts \
		--version $(LOKI_VERSION) -f k8s/loki.yaml
	$(HELM_MONITORING) alloy alloy --repo https://grafana.github.io/helm-charts \
		--version $(ALLOY_VERSION) -f k8s/alloy.yaml
	$(HELM_MONITORING) monitoring kube-prometheus-stack \
		--repo https://prometheus-community.github.io/helm-charts --version $(PROMETHEUS_STACK_VERSION) \
		-f k8s/monitoring.yaml --wait --timeout 10m

grafana: ## Open Grafana at http://localhost:3000
	kubectl --context $(CONTEXT) -n monitoring port-forward svc/monitoring-grafana 3000:80

kafka: ## Install the Strimzi operator and a three-broker Kafka
	$(HELM) upgrade --install strimzi oci://quay.io/strimzi-helm/strimzi-kafka-operator \
		--version $(STRIMZI_VERSION) --create-namespace --wait
	$(KUBECTL) apply -f k8s/kafka.yaml
	$(KUBECTL) wait kafka/kafka --for=condition=Ready --timeout=10m
	$(KUBECTL) wait kafkatopic --all --for=condition=Ready --timeout=2m

keda: ## Install the autoscaler
	helm --kube-context $(CONTEXT) upgrade --install keda keda \
		--repo https://kedacore.github.io/charts --version $(KEDA_VERSION) \
		--namespace keda --create-namespace --wait

load-high: ## Send ten times more readings
	$(KUBECTL) set env deploy/simulator INTERVAL_SECONDS=0.1

load-normal: ## Return to one reading per second from each substation
	$(KUBECTL) set env deploy/simulator INTERVAL_SECONDS=1

secrets: ## Copy the Telegram settings from .env to the cluster
	@test -f .env || { echo "Copy .env.example to .env and fill it in"; exit 1; }
	@for namespace in $(NAMESPACE) monitoring; do \
		kubectl create namespace $$namespace --dry-run=client -o yaml \
			| kubectl --context $(CONTEXT) apply -f -; \
		kubectl create secret generic telegram --from-env-file=.env -n $$namespace --dry-run=client -o yaml \
			| kubectl --context $(CONTEXT) apply -f -; \
	done

deploy: secrets ## Build the image and install the database and the services
	$(KUBECTL) create configmap database-schema --from-file=db --dry-run=client -o yaml \
		| $(KUBECTL) apply -f -
	# The tag is the image ID, so pods restart only when the code has changed.
	# Provenance data holds the build time and would change the ID on every build.
	docker build -q --provenance=false -t grid-telemetry .
	set -e; tag=$$(docker image inspect -f '{{.Id}}' grid-telemetry | cut -d: -f2 | cut -c1-12); \
	docker tag grid-telemetry grid-telemetry:$$tag; \
	k3d image import -c grid-telemetry grid-telemetry:$$tag; \
	$(HELM) upgrade --install grid-telemetry charts/grid-telemetry \
		--set image.tag=$$tag --force-conflicts --wait --timeout 3m

test: test-alerts test-manifests ## Run all tests
	.venv/bin/pytest -q

test-alerts: ## Check the alert rules on made-up data
	docker run --rm -v "$(CURDIR):/repo:ro" --entrypoint promtool \
		prom/prometheus:$(PROMETHEUS_VERSION) test rules /repo/tests/alerts_test.yaml

test-manifests: ## Check the chart and the Kafka manifests against Kubernetes schemas
	helm lint charts/grid-telemetry --set image.tag=test
	{ helm template grid-telemetry charts/grid-telemetry --set image.tag=test; echo "---"; cat k8s/kafka.yaml; } \
		| docker run --rm -i ghcr.io/yannh/kubeconform:$(KUBECONFORM_VERSION) -strict -summary \
			-schema-location default -schema-location '$(CRD_SCHEMAS)' -ignore-missing-schemas

start: ## Start a stopped cluster
	k3d cluster start grid-telemetry

stop: ## Stop the cluster and keep its data
	k3d cluster stop grid-telemetry

delete: ## Delete the cluster and all its data
	k3d cluster delete grid-telemetry
