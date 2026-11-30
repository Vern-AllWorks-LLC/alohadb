# contrib/pg_auth/Makefile

MODULE_big = pg_auth
OBJS = \
	$(WIN32RES) \
	pg_auth.o \
	auth_cbor.o \
	auth_webauthn.o

EXTENSION = pg_auth
DATA = pg_auth--1.0.sql
PGFILEDESC = "pg_auth - Supabase-compatible authentication"

REGRESS = pg_auth pg_auth_webauthn

# libcurl (optional): SMTP delivery, SMS providers and the OAuth code
# exchange; OpenSSL (optional): WebAuthn.  Expanded lazily: with_libcurl and
# with_ssl come from Makefile.global, included below.
PG_CPPFLAGS = $(if $(filter yes,$(with_libcurl)),-DUSE_PG_AUTH_CURL $(LIBCURL_CPPFLAGS))
SHLIB_LINK = $(if $(filter yes,$(with_libcurl)),$(LIBCURL_LDFLAGS) $(LIBCURL_LDLIBS)) \
	$(if $(filter openssl,$(with_ssl)),-lcrypto)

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

