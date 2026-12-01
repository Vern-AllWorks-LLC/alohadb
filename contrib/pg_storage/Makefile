# contrib/pg_storage/Makefile

EXTENSION = pg_storage
DATA = pg_storage--1.0.sql pg_storage--1.0--1.1.sql
PGFILEDESC = "pg_storage - storage schema for pg_restapi (/storage/v1)"

REGRESS = pg_storage

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/pg_storage
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif
