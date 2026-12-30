# Every command names the cluster explicitly, so it can never touch another one.
CONTEXT := k3d-grid-telemetry
NAMESPACE := grid
KUBECTL := kubectl --context $(CONTEXT) --namespace $(NAMESPACE)
HELM := helm --kube-context $(CONTEXT) --namespace $(NAMESPACE)

STRIMZI_VERSION := 1.4.0

.PHONY: cluster kafka secrets deploy start stop delete

cluster: ## Create the cluster
	k3d cluster create --config k8s/k3d.yaml
	# One DNS pod per node, and pods ask the one on their own node first. Otherwise a
	# dead node breaks name lookups everywhere, and Kafka cannot elect a new controller.
	kubectl --context $(CONTEXT) -n kube-system wait deploy/coredns --for=create --timeout=2m
	kubectl --context $(CONTEXT) -n kube-system scale deploy/coredns --replicas=4
	kubectl --context $(CONTEXT) -n kube-system patch service kube-dns \
		-p '{"spec":{"trafficDistribution":"PreferSameNode"}}'
	kubectl --context $(CONTEXT) -n kube-system rollout status deploy/coredns --timeout=2m

kafka: ## Install the Strimzi operator and a three-broker Kafka
	$(HELM) upgrade --install strimzi oci://quay.io/strimzi-helm/strimzi-kafka-operator \
		--version $(STRIMZI_VERSION) --create-namespace --wait
	$(KUBECTL) apply -f k8s/kafka.yaml
	$(KUBECTL) wait kafka/kafka --for=condition=Ready --timeout=10m
	$(KUBECTL) wait kafkatopic --all --for=condition=Ready --timeout=2m

secrets: ## Copy the Telegram settings from .env to the cluster
	@test -f .env || { echo "Copy .env.example to .env and fill it in"; exit 1; }
	@$(KUBECTL) create secret generic telegram --from-env-file=.env --dry-run=client -o yaml \
		| $(KUBECTL) apply -f -

deploy: secrets ## Build the image and install the database and the services
	$(KUBECTL) create configmap database-schema --from-file=db --dry-run=client -o yaml \
		| $(KUBECTL) apply -f -
	docker build -q -t grid-telemetry .
	# The tag is the image ID, so pods restart only when the code has changed.
	set -e; tag=$$(docker image inspect -f '{{.Id}}' grid-telemetry | cut -d: -f2 | cut -c1-12); \
	docker tag grid-telemetry grid-telemetry:$$tag; \
	k3d image import -c grid-telemetry grid-telemetry:$$tag; \
	$(HELM) upgrade --install grid-telemetry charts/grid-telemetry \
		--set image.tag=$$tag --wait --timeout 5m

start: ## Start a stopped cluster
	k3d cluster start grid-telemetry

stop: ## Stop the cluster and keep its data
	k3d cluster stop grid-telemetry

delete: ## Delete the cluster and all its data
	k3d cluster delete grid-telemetry
