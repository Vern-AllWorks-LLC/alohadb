# contrib/pg_agentmem/Makefile

EXTENSION = pg_agentmem
DATA = pg_agentmem--1.0.sql pg_agentmem--1.0--1.1.sql pg_agentmem--1.1--1.2.sql
PGFILEDESC = "pg_agentmem - long-term agent memory with temporal versions, a context graph and hybrid recall"

REGRESS = agentmem agentmem_recall agentmem_integration agentmem_tenancy agentmem_graph_walk agentmem_ingest agentmem_api
# the integration test also uses these (both optional at run time)
EXTRA_INSTALL = contrib/pg_graph contrib/pg_embeddings contrib/pg_agenttrace

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/pg_agentmem
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif
