PG_CONFIG ?= pg_config
BUILD_DIR ?= /tmp/neon-disaggregated-memory-test
PG_INCLUDEDIR := $(shell $(PG_CONFIG) --includedir)
PG_SERVER_INCLUDEDIR := $(shell $(PG_CONFIG) --includedir-server)
PG_LIBDIR := $(shell $(PG_CONFIG) --libdir)

PROTOCOL_INCLUDES = -Iprotocol
PG_INCLUDES = $(PROTOCOL_INCLUDES) -I../pgxn/neon -I$(PG_SERVER_INCLUDEDIR) -I$(PG_INCLUDEDIR)/internal
DM_INCLUDES = $(PROTOCOL_INCLUDES) -Irdma -Iclient -Imemory_node
DM_CXXFLAGS = -std=c++17 -O2 -g -Wall -Wextra -Werror -pthread

.PHONY: all
all: $(BUILD_DIR)/neon-dm-memory-server

$(BUILD_DIR)/rdma_test: tests/rdma_test.cpp $(BUILD_DIR)/dm_client.o $(BUILD_DIR)/rdma_manager.o $(BUILD_DIR)/dm_page.o
	$(CXX) $(DM_CXXFLAGS) $(DM_INCLUDES) $< $(BUILD_DIR)/dm_client.o $(BUILD_DIR)/rdma_manager.o $(BUILD_DIR)/dm_page.o $(PG_LIBDIR)/libpgport.a -libverbs -o $@

$(BUILD_DIR)/rdma_eintr_test.so: tests/rdma_eintr_test.cpp | $(BUILD_DIR)
	$(CXX) $(DM_CXXFLAGS) -fPIC -shared $< -ldl -o $@

$(BUILD_DIR)/corrupt_page_test: tests/corrupt_page_test.cpp $(BUILD_DIR)/rdma_manager.o
	$(CXX) $(DM_CXXFLAGS) $(DM_INCLUDES) $< $(BUILD_DIR)/rdma_manager.o -libverbs -o $@

$(BUILD_DIR)/evict_page_test: tests/evict_page_test.cpp memory_node/mempool_lru.h $(BUILD_DIR)/rdma_manager.o $(BUILD_DIR)/dm_page.o
	$(CXX) $(DM_CXXFLAGS) $(DM_INCLUDES) $< $(BUILD_DIR)/rdma_manager.o $(BUILD_DIR)/dm_page.o $(PG_LIBDIR)/libpgport.a -libverbs -o $@

$(BUILD_DIR)/rdma_manager.o: rdma/rdma_manager.cc rdma/rdma_manager.h protocol/rdma_protocol.h protocol/disaggregated_memory_page.h | $(BUILD_DIR)
	$(CXX) $(DM_CXXFLAGS) $(DM_INCLUDES) -c $< -o $@

$(BUILD_DIR)/dm_client.o: client/dm_client.cc client/dm_client.h protocol/disaggregated_memory_page.h protocol/rdma_protocol.h rdma/rdma_manager.h | $(BUILD_DIR)
	$(CXX) $(DM_CXXFLAGS) $(DM_INCLUDES) $(PG_INCLUDES) -c $< -o $@

$(BUILD_DIR)/neon-dm-memory-server: memory_node/mempool_server.cc memory_node/mempool_lru.h memory_node/ThreadPool.h memory_node/page_array.h protocol/disaggregated_memory_page.h $(BUILD_DIR)/rdma_manager.o
	$(CXX) $(DM_CXXFLAGS) $(DM_INCLUDES) $< $(BUILD_DIR)/rdma_manager.o -libverbs -o $@

.PHONY: check
check: $(BUILD_DIR)/page_slot_roundtrip_test $(BUILD_DIR)/disaggregated_memory_page_test $(BUILD_DIR)/mempool_test
	$(BUILD_DIR)/page_slot_roundtrip_test
	$(BUILD_DIR)/disaggregated_memory_page_test
	$(BUILD_DIR)/mempool_test

$(BUILD_DIR):
	mkdir -p $@

$(BUILD_DIR)/dm_page.o: protocol/disaggregated_memory_page.c protocol/disaggregated_memory_page.h | $(BUILD_DIR)
	$(CC) -std=gnu11 -O2 -Wall -Wextra -Werror -fPIC $(PG_INCLUDES) -c $< -o $@

$(BUILD_DIR)/page_slot_roundtrip_test: tests/page_slot_roundtrip_test.cpp memory_node/page_array.h $(BUILD_DIR)/dm_page.o
	$(CXX) -std=c++17 -O2 -Wall -Wextra -Werror -pthread $(PROTOCOL_INCLUDES) -Imemory_node $< $(BUILD_DIR)/dm_page.o $(PG_LIBDIR)/libpgport.a -o $@

$(BUILD_DIR)/disaggregated_memory_page_test: ../pgxn/neon/tests/disaggregated_memory_page_test.c $(BUILD_DIR)/dm_page.o
	$(CC) -std=gnu11 -O2 -Wall -Wextra -Werror $(PG_INCLUDES) $< $(BUILD_DIR)/dm_page.o $(PG_LIBDIR)/libpgport.a -o $@

$(BUILD_DIR)/mempool_test: tests/mempool_test.cpp memory_node/mempool_lru.h memory_node/ThreadPool.h memory_node/page_array.h protocol/rdma_protocol.h $(BUILD_DIR)/dm_page.o
	$(CXX) $(DM_CXXFLAGS) $(DM_INCLUDES) $< $(BUILD_DIR)/dm_page.o $(PG_LIBDIR)/libpgport.a -o $@

$(BUILD_DIR)/cache_inspect_test: tests/cache_inspect_test.cpp $(BUILD_DIR)/rdma_manager.o $(BUILD_DIR)/dm_page.o
	$(CXX) $(DM_CXXFLAGS) $(DM_INCLUDES) $< $(BUILD_DIR)/rdma_manager.o $(BUILD_DIR)/dm_page.o $(PG_LIBDIR)/libpgport.a -libverbs -o $@

$(BUILD_DIR)/buffer_policy_test.so: tests/buffer_policy_test.c ../pgxn/neon/neon_lwlsncache.h ../pgxn/neon/pagestore_client.h ../pgxn/neon/neon_pgversioncompat.h | $(BUILD_DIR)
	$(CC) -std=gnu11 -O2 -Wall -Wextra -Werror -Wno-unused-parameter -fPIC -shared $(PG_INCLUDES) $< -o $@

$(BUILD_DIR)/pvt_replay_test.so: tests/pvt_replay_test.c ../pgxn/neon/disaggregated_memory_client.h ../pgxn/neon/dm_pvt.h client/dm_client.h | $(BUILD_DIR)
	$(CC) -std=gnu11 -O2 -Wall -Wextra -Werror -Wno-unused-parameter -fPIC -shared $(PG_INCLUDES) -Iclient $< -o $@

$(BUILD_DIR)/pvt_gc_test.so: tests/pvt_gc_test.c ../pgxn/neon/dm_pvt.c ../pgxn/neon/dm_pvt.h $(BUILD_DIR)/dm_page.o
	$(CC) -std=gnu11 -O2 -Wall -Wextra -Werror -Wno-unused-parameter -fPIC -shared $(PG_INCLUDES) $< $(BUILD_DIR)/dm_page.o -o $@
