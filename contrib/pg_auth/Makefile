# contrib/pg_auth/Makefile

MODULE_big = pg_auth
OBJS = \
	$(WIN32RES) \
	pg_auth.o \
	auth_cbor.o \
	auth_webauthn.o \
	auth_saml.o

EXTENSION = pg_auth
DATA = pg_auth--1.0.sql pg_auth--1.0--1.1.sql pg_auth--1.1--1.2.sql pg_auth--1.2--1.3.sql
PGFILEDESC = "pg_auth - authentication API for pg_restapi (/auth/v1)"

REGRESS = pg_auth pg_auth_webauthn pg_auth_saml pg_auth_upgrade pg_auth_security

# libcurl (optional): SMTP delivery, SMS providers and the OAuth code
# exchange; OpenSSL (optional): WebAuthn.  Expanded lazily: with_libcurl and
# with_ssl come from Makefile.global, included below.
PG_CPPFLAGS = $(if $(filter yes,$(with_libcurl)),-DUSE_PG_AUTH_CURL $(LIBCURL_CPPFLAGS))
SHLIB_LINK = $(if $(filter yes,$(with_libcurl)),$(LIBCURL_LDFLAGS) $(LIBCURL_LDLIBS)) \
	$(if $(filter openssl,$(with_ssl)),-lcrypto)

# SAML 2.0 SSO (optional): libxml2 and OpenSSL.  Built when the server was
# configured with libxml and OpenSSL; "make with_libxml=no" leaves it out
# (the SSO endpoints then answer with an error).
with_pg_auth_saml = $(and $(filter yes,$(with_libxml)),$(filter openssl,$(with_ssl)))
LIBXML2_CFLAGS ?= $(shell pkg-config --cflags libxml-2.0 2>/dev/null || xml2-config --cflags 2>/dev/null)
LIBXML2_LIBS ?= $(shell pkg-config --libs libxml-2.0 2>/dev/null || echo -lxml2)
PG_CPPFLAGS += $(if $(with_pg_auth_saml),-DUSE_PG_AUTH_SAML $(LIBXML2_CFLAGS))
SHLIB_LINK += $(if $(with_pg_auth_saml),$(LIBXML2_LIBS) -lcrypto)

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

