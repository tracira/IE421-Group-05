CXXFLAGS ?= -O2
CPPFLAGS += -Isrc
CXXFLAGS += -std=c++20 -Wall -Wextra -Wpedantic -pthread

.PHONY: all test benchmark
all: build/oms

SOURCES := src/main.cpp src/orders.cpp src/raft.cpp src/risk.cpp src/services.cpp src/storage.cpp src/tcp.cpp
HEADERS := $(wildcard src/*.hpp)

build/oms: $(SOURCES) $(HEADERS)
	mkdir -p build
	$(CXX) $(CPPFLAGS) $(CXXFLAGS) $(SOURCES) $(LDFLAGS) -o $@

test: build/oms
	python3 experiments/evaluate.py test --binary build/oms
	python3 -m experiments.selective.integration
	python3 -m experiments.selective.desk
	python3 -m experiments.incident_test
	python3 -m experiments.dashboard_test

benchmark: build/oms
	python3 experiments/evaluate.py benchmark --binary build/oms $(BENCHMARK_ARGS)

.PHONY: dashboard
dashboard: build/oms
	python3 -m experiments.dashboard
