# AI Incident Auto-Remediation Platform
# `make help` lists every target.

SHELL          := /bin/bash
.DEFAULT_GOAL  := help

PROJECT        ?= iar
IAR_VERSION    ?= 1.0.0
IAR_REGISTRY   ?= iar
SERVICES       := ingestion orchestrator executor critic tools ticketing iar-chat actuator
COMPOSE        ?= docker compose
DEMO_COMPOSE   := $(COMPOSE) -f docker-compose.yml
PROD_COMPOSE   := $(COMPOSE) -f docker-compose.yml -f docker-compose.prod.yml
UV             ?= uv
POETRY         ?= $(shell command -v poetry 2>/dev/null || echo "$(UV) tool run --from poetry==2.4.3 poetry")
KUSTOMIZE      ?= kubectl kustomize
K8S_OVERLAY    ?= demo
KIND_CLUSTER   ?= iar
# Optional CA bundle for builds behind a TLS-intercepting proxy
EXTRA_CA_CERT  ?=

export IAR_VERSION IAR_REGISTRY EXTRA_CA_CERT

ca_secret = $(if $(EXTRA_CA_CERT),--secret id=extra_ca$(comma)src=$(EXTRA_CA_CERT),)
comma := ,

##@ Demo (no API keys needed)

.PHONY: demo
demo: build up ## Build images, start the stack and run the scripted end-to-end demo
	$(DEMO_COMPOSE) --profile demo run --rm demo

.PHONY: demo-run
demo-run: ## Re-run only the scripted demo against a running stack
	$(DEMO_COMPOSE) --profile demo run --rm demo

.PHONY: demo-local
demo-local: ## Run the demo script from the host against localhost ports
	$(UV) run --frozen python scripts/demo.py

.PHONY: fire-alert
fire-alert: ## Send one sample alert: make fire-alert SOURCE=datadog
	curl -fsS -X POST -H 'content-type: application/json' --data @$(or $(FILE),scripts/samples/$(or $(SOURCE),pagerduty).json) \
	  http://localhost:8001/v1/alerts/$(or $(SOURCE),pagerduty) | python3 -m json.tool

.PHONY: alert-storm
alert-storm: ## Re-fire one alert N times (cascading failure) and show its Redis dedup window: make alert-storm SOURCE=datadog COUNT=50
	python3 scripts/alert_storm.py --source $(or $(SOURCE),pagerduty) --count $(or $(COUNT),20)

.PHONY: dedup-keys
dedup-keys: ## List the open Redis dedup windows (dedup:<hash(env+service+condition)>)
	@$(DEMO_COMPOSE) exec -T redis sh -c 'for k in $$(redis-cli --scan --pattern "dedup:*:meta"); do echo "$$k ttl=$$(redis-cli ttl $$k)s $$(redis-cli hgetall $$k | paste -sd" ")"; done'

##@ Local stack (Docker Compose)

.PHONY: up
up: ## Start infrastructure + all 8 microservices (waits until healthy)
	$(DEMO_COMPOSE) up -d --wait

.PHONY: down
down: ## Stop the stack (keeps volumes)
	$(DEMO_COMPOSE) --profile demo down

.PHONY: clean
clean: ## Stop the stack, delete its volumes and the images built here
	$(DEMO_COMPOSE) --profile demo down -v --remove-orphans
	-docker image rm $(foreach s,$(SERVICES),$(IAR_REGISTRY)/$(s):$(IAR_VERSION)) 2>/dev/null

.PHONY: ps
ps: ## Show container status
	$(DEMO_COMPOSE) ps

.PHONY: logs
logs: ## Follow logs (make logs S=executor for one service)
	$(DEMO_COMPOSE) logs -f --tail=200 $(S)

.PHONY: restart
restart: ## Restart one service: make restart S=critic
	$(DEMO_COMPOSE) restart $(S)

##@ Build

.PHONY: build
build: ## Build all service images (local tags)
	@for s in $(SERVICES); do \
	  echo ">> building $(IAR_REGISTRY)/$$s:$(IAR_VERSION)"; \
	  DOCKER_BUILDKIT=1 docker build -q $(ca_secret) --build-arg SERVICE=$$s --build-arg MODULE=$${s//-/_} \
	    -t $(IAR_REGISTRY)/$$s:$(IAR_VERSION) . >/dev/null || exit 1; \
	done

.PHONY: build-prod
build-prod: ## Production build: multi-arch, version + latest tags, SBOM and provenance (PUSH=1 to push)
	docker buildx inspect $(PROJECT)-builder >/dev/null 2>&1 || docker buildx create --name $(PROJECT)-builder >/dev/null
	@for s in $(SERVICES); do \
	  echo ">> production build $(IAR_REGISTRY)/$$s:$(IAR_VERSION)"; \
	  docker buildx build --builder $(PROJECT)-builder $(ca_secret) \
	    --platform $(or $(PLATFORMS),linux/amd64$(comma)linux/arm64) \
	    --build-arg SERVICE=$$s --build-arg MODULE=$${s//-/_} --build-arg VERSION=$(IAR_VERSION) \
	    --sbom=true --provenance=mode=max \
	    -t $(IAR_REGISTRY)/$$s:$(IAR_VERSION) -t $(IAR_REGISTRY)/$$s:latest \
	    $(if $(PUSH),--push,--output type=image$(comma)push=false) . || exit 1; \
	done

.PHONY: push
push: ## Push locally built images to $(IAR_REGISTRY)
	@for s in $(SERVICES); do docker push $(IAR_REGISTRY)/$$s:$(IAR_VERSION) || exit 1; done

.PHONY: prod-up
prod-up: ## Run the production compose profile (real LLM keys from .env, no simulated 403s, limits)
	@test -f .env || (echo "create .env from .env.example first" && exit 1)
	$(PROD_COMPOSE) up -d --wait

.PHONY: prod-down
prod-down: ## Stop the production compose profile
	$(PROD_COMPOSE) down

##@ Quality

.PHONY: dev
dev: ## Create .venv with every workspace package (editable) and the dev tools, from uv.lock
	$(UV) sync --all-packages --frozen

.PHONY: lock
lock: ## Re-resolve dependencies and update uv.lock (after editing a pyproject.toml)
	$(UV) lock

.PHONY: lock-check
lock-check: ## Fail if uv.lock is out of date with the pyproject files
	$(UV) lock --check

.PHONY: wheels
wheels: ## Build a wheel for iar-common and every service (poetry-core backend) into dist/
	$(UV) build --all-packages --wheel -o dist

.PHONY: poetry-check
poetry-check: ## Validate every package's pyproject.toml with Poetry
	@for d in libs/common $(addprefix services/,$(SERVICES)); do \
	  printf '%-24s' "$$d"; $(POETRY) check --directory $$d || exit 1; done

.PHONY: test
test: ## Run unit + LangGraph tests (no infrastructure needed)
	$(UV) run --frozen pytest -q

.PHONY: lint
lint: ## Ruff lint + byte-compile every service
	$(UV) run --frozen ruff check libs services scripts tests
	$(UV) run --frozen python -m compileall -q libs services scripts

##@ Kubernetes

.PHONY: k8s-sync
k8s-sync: ## Copy scripts/demo.py into the demo overlay (kustomize cannot read files outside it)
	cp scripts/demo.py deploy/k8s/overlays/demo/demo.py

.PHONY: k8s-render
k8s-render: k8s-sync ## Render manifests for an overlay: make k8s-render K8S_OVERLAY=prod
	$(KUSTOMIZE) deploy/k8s/overlays/$(K8S_OVERLAY)

.PHONY: k8s-validate
k8s-validate: k8s-sync ## Render both overlays and validate them with kubeconform
	@for o in demo prod; do echo ">> $$o"; $(KUSTOMIZE) deploy/k8s/overlays/$$o | kubeconform -strict -summary -ignore-missing-schemas || exit 1; done

.PHONY: k8s-deploy
k8s-deploy: k8s-sync ## Apply an overlay to the current kube context
	$(KUSTOMIZE) deploy/k8s/overlays/$(K8S_OVERLAY) | kubectl apply -f -
	kubectl -n iar rollout status deploy --timeout=300s

.PHONY: k8s-delete
k8s-delete: ## Delete an overlay from the current kube context
	$(KUSTOMIZE) deploy/k8s/overlays/$(K8S_OVERLAY) | kubectl delete --ignore-not-found -f -

.PHONY: kind-demo
kind-demo: build ## Create a kind cluster, load images, deploy the demo overlay and run the demo in it
	kind get clusters | grep -qx $(KIND_CLUSTER) || kind create cluster --name $(KIND_CLUSTER) --config deploy/kind/cluster.yaml
	@for s in $(SERVICES); do kind load docker-image --name $(KIND_CLUSTER) $(IAR_REGISTRY)/$$s:$(IAR_VERSION); done
	$(MAKE) k8s-deploy K8S_OVERLAY=demo
	kubectl -n iar wait --for=condition=complete job/db-migrate --timeout=300s
	kubectl -n iar delete job demo-run --ignore-not-found
	kubectl -n iar create job demo-run --from=cronjob/demo
	kubectl -n iar wait --for=condition=complete job/demo-run --timeout=600s || true
	kubectl -n iar logs job/demo-run

.PHONY: kind-delete
kind-delete: ## Delete the kind cluster
	kind delete cluster --name $(KIND_CLUSTER)

##@ Help

.PHONY: help
help: ## Show this help
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage: make \033[36m<target>\033[0m\n"} /^[a-zA-Z0-9_-]+:.*?##/ { printf "  \033[36m%-14s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) }' $(MAKEFILE_LIST)
