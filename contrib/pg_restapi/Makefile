# contrib/pg_restapi/Makefile

MODULE_big = pg_restapi
OBJS = \
	$(WIN32RES) \
	pg_restapi.o \
	restapi_grpc.o \
	restapi_handler.o \
	restapi_hpack.o \
	restapi_http.o \
	restapi_otlp.o \
	restapi_otlp_pb.o \
	restapi_rpc.o \
	restapi_jwt.o \
	restapi_jwks.o \
	restapi_functions.o \
	restapi_storage.o \
	restapi_s3.o \
	restapi_multipart.o \
	restapi_postgrest.o \
	restapi_pgrst_parse.o \
	restapi_auth.o \
	restapi_tls.o \
	restapi_workers.o
# Realtime (WebSocket endpoint)
OBJS += \
	restapi_ws.o \
	restapi_ws_frame.o \
	restapi_ws_deflate.o \
	restapi_realtime.o \
	restapi_realtime_cdc.o \
	restapi_realtime_send.o \
	restapi_realtime_replay.o
# Storage image transformations: each codec library (libjpeg/libjpeg-turbo,
# libpng, libwebp) is optional and found with pkg-config; a format whose
# library is missing is refused at run time.  RESTAPI_IMAGE_CODECS=no
# builds without any.
OBJS += \
	restapi_image.o \
	restapi_image_codec.o
PKG_CONFIG ?= pkg-config
ifneq ($(RESTAPI_IMAGE_CODECS),no)
ifeq ($(shell $(PKG_CONFIG) --exists libjpeg 2>/dev/null && echo yes),yes)
PG_CPPFLAGS += -DHAVE_RESTAPI_JPEG $(shell $(PKG_CONFIG) --cflags libjpeg)
SHLIB_LINK += $(shell $(PKG_CONFIG) --libs libjpeg)
endif
ifeq ($(shell $(PKG_CONFIG) --exists libpng 2>/dev/null && echo yes),yes)
PG_CPPFLAGS += -DHAVE_RESTAPI_PNG $(shell $(PKG_CONFIG) --cflags libpng)
SHLIB_LINK += $(shell $(PKG_CONFIG) --libs libpng)
endif
ifeq ($(shell $(PKG_CONFIG) --exists libwebp 2>/dev/null && echo yes),yes)
PG_CPPFLAGS += -DHAVE_RESTAPI_WEBP $(shell $(PKG_CONFIG) --cflags libwebp)
SHLIB_LINK += $(shell $(PKG_CONFIG) --libs libwebp)
endif
endif

EXTENSION = pg_restapi
DATA = pg_restapi--1.0.sql pg_restapi--1.0--1.1.sql pg_restapi--1.1--1.2.sql \
	pg_restapi--1.2--1.3.sql
PGFILEDESC = "pg_restapi - auto-generated REST API with HTTP background worker"

REGRESS = pg_restapi pg_restapi_jwks

# libcurl (optional): the S3 byte backend of the Storage API.  Expanded
# lazily: with_libcurl comes from Makefile.global, included below.
PG_CPPFLAGS += $(if $(filter yes,$(with_libcurl)),-DUSE_RESTAPI_CURL $(LIBCURL_CPPFLAGS))
SHLIB_LINK += $(if $(filter yes,$(with_libcurl)),$(LIBCURL_LDFLAGS) $(LIBCURL_LDLIBS))

ifdef USE_PGXS
PG_CONFIG = pg_config
PGXS := $(shell $(PG_CONFIG) --pgxs)
include $(PGXS)
else
subdir = contrib/pg_restapi
top_builddir = ../..
include $(top_builddir)/src/Makefile.global
include $(top_srcdir)/contrib/contrib-global.mk
endif

# zlib (optional) lets the OTLP receiver accept gzip-compressed bodies and
# realtime WebSockets use permessage-deflate
ifeq ($(with_zlib),yes)
SHLIB_LINK += -lz
endif

# OpenSSL (always in AlohaDB builds) for native TLS (restapi_tls.c);
# without it pg_restapi.ssl cannot be turned on
ifeq ($(with_ssl),openssl)
SHLIB_LINK += -lssl -lcrypto
endif
