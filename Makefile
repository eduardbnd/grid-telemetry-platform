# Every command names the cluster explicitly, so it can never touch another one.
CONTEXT := k3d-grid-telemetry
NAMESPACE := grid
KUBECTL := kubectl --context $(CONTEXT) --namespace $(NAMESPACE)
HELM := helm --kube-context $(CONTEXT) --namespace $(NAMESPACE)

STRIMZI_VERSION := 1.4.0

.PHONY: cluster kafka start stop delete

cluster: ## Create the cluster
	k3d cluster create --config k8s/k3d.yaml
	# A single DNS pod would stop the whole platform if its node went down.
	kubectl --context $(CONTEXT) -n kube-system wait deploy/coredns --for=create --timeout=2m
	kubectl --context $(CONTEXT) -n kube-system scale deploy/coredns --replicas=3
	kubectl --context $(CONTEXT) -n kube-system rollout status deploy/coredns --timeout=2m

kafka: ## Install the Strimzi operator and a three-broker Kafka
	$(HELM) upgrade --install strimzi oci://quay.io/strimzi-helm/strimzi-kafka-operator \
		--version $(STRIMZI_VERSION) --create-namespace --wait
	$(KUBECTL) apply -f k8s/kafka.yaml
	$(KUBECTL) wait kafka/kafka --for=condition=Ready --timeout=10m
	$(KUBECTL) wait kafkatopic --all --for=condition=Ready --timeout=2m

start: ## Start a stopped cluster
	k3d cluster start grid-telemetry

stop: ## Stop the cluster and keep its data
	k3d cluster stop grid-telemetry

delete: ## Delete the cluster and all its data
	k3d cluster delete grid-telemetry
