# contrib/pg_agenttrace/Makefile

EXTENSION = pg_agenttrace
DATA = pg_agenttrace--1.0.sql
PGFILEDESC = "pg_agenttrace - AI agent trace store (OpenTelemetry / GenAI)"

REGRESS = pg_agenttrace

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/pg_agenttrace
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif
