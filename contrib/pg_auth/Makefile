# contrib/pg_auth/Makefile

MODULE_big = pg_auth
OBJS = \
	$(WIN32RES) \
	pg_auth.o

EXTENSION = pg_auth
DATA = pg_auth--1.0.sql
PGFILEDESC = "pg_auth - Supabase-compatible authentication"

REGRESS = pg_auth

# libcurl (optional): SMTP delivery and the OAuth code exchange.  Expanded
# lazily: with_libcurl comes from Makefile.global, included below.
PG_CPPFLAGS = $(if $(filter yes,$(with_libcurl)),-DUSE_PG_AUTH_CURL $(LIBCURL_CPPFLAGS))
SHLIB_LINK = $(if $(filter yes,$(with_libcurl)),$(LIBCURL_LDFLAGS) $(LIBCURL_LDLIBS))

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/pg_auth
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif

