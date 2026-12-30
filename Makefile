DURATION ?= 3m
RATE ?= 5
PRE_ALLOCATED_VUS ?= 5
MAX_VUS ?= 20

.PHONY: load

load:
	RATE=$(RATE) \
	DURATION=$(DURATION) \
	PRE_ALLOCATED_VUS=$(PRE_ALLOCATED_VUS) \
	MAX_VUS=$(MAX_VUS) \
	docker compose --profile tools run --rm k6
