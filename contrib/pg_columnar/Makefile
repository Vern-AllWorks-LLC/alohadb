# contrib/pg_columnar/Makefile

MODULE_big = pg_columnar
OBJS = \
	$(WIN32RES) \
	columnar_compression.o \
	columnar_customscan.o \
	columnar_metadata.o \
	columnar_reader.o \
	columnar_rowstate.o \
	columnar_storage.o \
	columnar_tableam.o \
	columnar_writer.o

EXTENSION = pg_columnar
DATA = pg_columnar--1.0.sql pg_columnar--1.0--2.0.sql pg_columnar--2.0.sql
PGFILEDESC = "pg_columnar - columnar table access method"

REGRESS = columnar_basic columnar_types columnar_skip columnar_dml columnar_ddl
ISOLATION = columnar_concurrency columnar_rowlocks columnar_updchain columnar_rewrite

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
PG_CONFIG_H := $(shell $(PG_CONFIG) --includedir-server)/pg_config.h
else
subdir = contrib/pg_columnar
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
PG_CONFIG_H := $(top_builddir)/src/include/pg_config.h
endif

# link the compression libraries the server was built with
HASH := \#
ifneq ($(shell grep -s '^$(HASH)define USE_LZ4 1' $(PG_CONFIG_H)),)
SHLIB_LINK += -llz4
endif
ifneq ($(shell grep -s '^$(HASH)define USE_ZSTD 1' $(PG_CONFIG_H)),)
SHLIB_LINK += -lzstd
endif
