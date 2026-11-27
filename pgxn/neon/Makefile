# pgxs/neon/Makefile


MODULE_big = neon
OBJS = \
	$(WIN32RES) \
	communicator.o \
	communicator_process.o \
	extension_server.o \
	file_cache.o \
	hll.o \
	libpagestore.o \
	logical_replication_monitor.o \
	neon.o \
	neon_lwlsncache.o \
	neon_pgversioncompat.o \
	neon_perf_counters.o \
	neon_utils.o \
	neon_walreader.o \
	pagestore_smgr.o \
	relsize_cache.o \
	unstable_extensions.o \
	walproposer.o \
	walproposer_pg.o \
	neon_ddl_handler.o \
	walsender_hooks.o \
	$(NEON_CARGO_ARTIFACT_TARGET_DIR)/libcommunicator.a

PG_CPPFLAGS = -I$(libpq_srcdir) -I$(srcdir)/../../disaggregated_memory/protocol -I$(srcdir)/../../disaggregated_memory/client
SHLIB_LINK_INTERNAL = $(libpq)
SHLIB_LINK = -lcurl

UNAME_S := $(shell uname -s)
ifeq ($(UNAME_S), Darwin)
    SHLIB_LINK += -framework Security -framework CoreFoundation -framework SystemConfiguration

    # Link against object files for the current macOS version, to avoid spurious linker warnings.
    MACOSX_DEPLOYMENT_TARGET := $(shell xcrun --sdk macosx --show-sdk-version)
    export MACOSX_DEPLOYMENT_TARGET
endif

EXTENSION = neon
DATA = \
	neon--1.0.sql \
	neon--1.0--1.1.sql \
	neon--1.1--1.2.sql \
	neon--1.2--1.3.sql \
	neon--1.3--1.4.sql \
	neon--1.4--1.5.sql \
	neon--1.5--1.6.sql \
	neon--1.6--1.5.sql \
	neon--1.5--1.4.sql \
	neon--1.4--1.3.sql \
	neon--1.3--1.2.sql \
	neon--1.2--1.1.sql \
	neon--1.1--1.0.sql
PGFILEDESC = "neon - cloud storage for PostgreSQL"

EXTRA_CLEAN = \
	libwalproposer.a

WALPROP_OBJS = \
	$(WIN32RES) \
	walproposer.o \
	neon_utils.o \
	walproposer_compat.o

# libcommunicator.a is built by cargo from the Rust sources under communicator/
# subdirectory. `cargo build` also generates communicator_bindings.h.
communicator_process.o: communicator/communicator_bindings.h
file_cache.o: communicator/communicator_bindings.h

$(NEON_CARGO_ARTIFACT_TARGET_DIR)/libcommunicator.a communicator/communicator_bindings.h &:
	(cd $(srcdir)/communicator && cargo build $(CARGO_BUILD_FLAGS) $(CARGO_PROFILE))

# Force `cargo build` every time. Some of the Rust sources might have
# changed.
.PHONY: $(NEON_CARGO_ARTIFACT_TARGET_DIR)/libcommunicator.a communicator/communicator_bindings.h

.PHONY: walproposer-lib
walproposer-lib: CPPFLAGS += -DWALPROPOSER_LIB
walproposer-lib: libwalproposer.a;

.PHONY: libwalproposer.a
libwalproposer.a: $(WALPROP_OBJS)
	$(RM) $@
	$(AR) $(AROPT) $@ $^

# needs vars:
# FIND_TYPEDEF pointing to find_typedef
# INDENT pointing to pg_bsd_indent
# PGINDENT_SCRIPT pointing to pgindent (be careful with PGINDENT var name:
#   pgindent will pick it up as pg_bsd_indent path).
.PHONY: pgindent
pgindent:
	+@ echo top_srcdir=$(top_srcdir) top_builddir=$(top_builddir) srcdir=$(srcdir)
	$(FIND_TYPEDEF) . > neon.typedefs
	INDENT=$(INDENT) $(PGINDENT_SCRIPT) --typedefs neon.typedefs $(srcdir)/*.c $(srcdir)/*.h

PG_CONFIG = pg_config
ifneq ($(filter 14.%,$(lastword $(shell $(PG_CONFIG) --version))),)
OBJS += dm_pvt.o dm_pvt_recovery.o dm_pvt_sql.o dm_replay.o disaggregated_memory_client.o dm_page.o dm_rdma_manager.o dm_client.o
SHLIB_LINK += -lstdc++ -libverbs -pthread
NEON_SRC_DIR := $(abspath $(dir $(firstword $(MAKEFILE_LIST))))
DM_DIR := $(abspath $(NEON_SRC_DIR)/../../disaggregated_memory)
DM_INCLUDES = -I$(DM_DIR)/protocol -I$(DM_DIR)/rdma -I$(DM_DIR)/client
dm_pvt_sql.o: $(DM_DIR)/experiments/dm_pvt_sql.c $(NEON_SRC_DIR)/dm_pvt.h $(NEON_SRC_DIR)/disaggregated_memory_client.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -fPIC -c $< -o $@
dm_page.o: $(DM_DIR)/protocol/disaggregated_memory_page.c $(DM_DIR)/protocol/disaggregated_memory_page.h
	$(CC) $(CFLAGS) $(CPPFLAGS) -fPIC -c $< -o $@
dm_rdma_manager.o: $(DM_DIR)/rdma/rdma_manager.cc $(wildcard $(DM_DIR)/protocol/*.h) $(DM_DIR)/rdma/rdma_manager.h
	$(CXX) -std=c++17 -O2 -g -fPIC -Wall -Wextra $(DM_INCLUDES) -c $< -o $@
dm_client.o: $(DM_DIR)/client/dm_client.cc $(wildcard $(DM_DIR)/protocol/*.h) $(DM_DIR)/rdma/rdma_manager.h $(DM_DIR)/client/dm_client.h
	$(CXX) -std=c++17 -O2 -g -fPIC -Wall -Wextra $(CPPFLAGS) $(DM_INCLUDES) -c $< -o $@
endif
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
