# contrib/pg_graph/Makefile

MODULE_big = pg_graph
OBJS = \
	$(WIN32RES) \
	pg_graph.o \
	graph_algo.o \
	cypher.o

EXTENSION = pg_graph
DATA = pg_graph--1.0.sql pg_graph--1.0--1.1.sql pg_graph--1.1--1.2.sql \
	pg_graph--1.2--1.3.sql
PGFILEDESC = "pg_graph - property graphs over ordinary tables"

REGRESS = graph_schema graph_traversal graph_algorithms graph_gnn graph_cypher \
	graph_cypher_semantics graph_cypher_write graph_cypher_more

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/pg_graph
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif
