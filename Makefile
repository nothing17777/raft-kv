CXX ?= c++
CXXFLAGS = -std=c++20 -O2 -g -Wall -Wextra -Werror -Isrc -pthread
BUILD ?= build
SEEDS ?= 20000
SAN_SEEDS ?= 2000
JOBS ?= 5
TRACE_SEED ?= 58

CORE = raft kv node linearizability sim
CORE_OBJ = $(CORE:%=$(BUILD)/%.o)

NET_OBJ = $(BUILD)/wal.o $(BUILD)/net.o

all: $(BUILD)/raftsim $(BUILD)/raftkv-server $(BUILD)/raftkv-cli

$(BUILD)/raftkv-server: $(CORE_OBJ) $(NET_OBJ) $(BUILD)/server.o
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDLIBS)

$(BUILD)/raftkv-cli: $(CORE_OBJ) $(NET_OBJ) $(BUILD)/client.o
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDLIBS)

$(BUILD)/%.o: src/%.cpp src/*.h | $(BUILD)
	$(CXX) $(CXXFLAGS) -c $< -o $@

$(BUILD)/raftsim: $(CORE_OBJ) $(BUILD)/sim_main.o
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDLIBS)

TESTS = main raft_test kv_test sim_test wal_test
TEST_OBJ = $(TESTS:%=$(BUILD)/test_%.o)

$(BUILD)/test_%.o: tests/%.cpp tests/test.h src/*.h | $(BUILD)
	$(CXX) $(CXXFLAGS) -c $< -o $@

$(BUILD)/unit_tests: $(TEST_OBJ) $(CORE_OBJ) $(NET_OBJ)
	$(CXX) $(CXXFLAGS) $^ -o $@ $(LDLIBS)

$(BUILD):
	mkdir -p $(BUILD)

test: all $(BUILD)/unit_tests
	$(BUILD)/unit_tests
	tests/sweep.sh $(BUILD)/raftsim $(SEEDS) $(JOBS)
	tests/cluster_test.sh $(BUILD)

# The same tests, built with AddressSanitizer and UndefinedBehaviorSanitizer.
sanitize:
	$(MAKE) test BUILD=build-san SEEDS=$(SAN_SEEDS) \
	  CXXFLAGS="$(CXXFLAGS) -fsanitize=address,undefined -fno-sanitize-recover=all"

sweep: $(BUILD)/raftsim
	tests/sweep.sh $(BUILD)/raftsim $(SEEDS) $(JOBS)

bench: all
	tests/bench.sh $(BUILD)

# Regenerates the run shown on the web page.
trace: $(BUILD)/raftsim
	$(BUILD)/raftsim --seed $(TRACE_SEED) --ticks 600 --trace docs/trace.json

.PHONY: all test sanitize sweep bench trace clean

clean:
	rm -rf build build-san
