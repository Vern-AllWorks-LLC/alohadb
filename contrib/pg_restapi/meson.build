# Copyright (c) 2025, Vern AllWorks LLC (vernallworks.com)

pg_restapi_sources = files(
  'pg_restapi.c',
  'restapi_http.c',
  'restapi_handler.c',
  'restapi_grpc.c',
  'restapi_hpack.c',
  'restapi_otlp.c',
  'restapi_otlp_pb.c',
  'restapi_rpc.c',
  'restapi_postgrest.c',
  'restapi_pgrst_parse.c',
  'restapi_jwt.c',
  'restapi_jwks.c',
  'restapi_functions.c',
  'restapi_storage.c',
  'restapi_s3.c',
  'restapi_multipart.c',
  'restapi_auth.c',
  'restapi_tls.c',
  'restapi_workers.c',
)
# Realtime (WebSocket endpoint)
pg_restapi_sources += files(
  'restapi_ws.c',
  'restapi_ws_frame.c',
  'restapi_ws_deflate.c',
  'restapi_realtime.c',
  'restapi_realtime_cdc.c',
  'restapi_realtime_send.c',
  'restapi_realtime_replay.c',
)
# Storage image transformations (codec libraries below are optional)
pg_restapi_sources += files(
  'restapi_image.c',
  'restapi_image_codec.c',
)

if host_system == 'windows'
  pg_restapi_sources += rc_lib_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'pg_restapi',
    '--FILEDESC', 'pg_restapi - auto-generated REST API with HTTP background worker',])
endif

# zlib (optional) lets the OTLP receiver accept gzip-compressed bodies and
# realtime WebSockets use permessage-deflate
pg_restapi_deps = []
if zlib.found()
  pg_restapi_deps += zlib
endif
# OpenSSL for native TLS (restapi_tls.c); without it pg_restapi.ssl stays off
if ssl.found()
  pg_restapi_deps += ssl
endif
# libcurl (optional): the S3 byte backend of the Storage API
if libcurl.found()
  pg_restapi_deps += [libcurl, declare_dependency(compile_args: ['-DUSE_RESTAPI_CURL'])]
endif

# Royalty-free image codecs for Storage image transformations, each
# optional: JPEG (libjpeg-turbo / libjpeg), PNG (libpng), WebP (libwebp).
foreach codec : [['libjpeg', 'HAVE_RESTAPI_JPEG'],
                 ['libpng', 'HAVE_RESTAPI_PNG'],
                 ['libwebp', 'HAVE_RESTAPI_WEBP']]
  codec_dep = dependency(codec[0], required: false)
  if codec_dep.found()
    pg_restapi_deps += declare_dependency(dependencies: codec_dep,
      compile_args: '-D' + codec[1])
  endif
endforeach

pg_restapi = shared_module('pg_restapi',
  pg_restapi_sources,
  c_pch: pch_postgres_h,
  kwargs: contrib_mod_args + {
    'dependencies': contrib_mod_args['dependencies'] + pg_restapi_deps,
  },
)
contrib_targets += pg_restapi

install_data(
  'pg_restapi.control',
  'pg_restapi--1.0.sql',
  'pg_restapi--1.0--1.1.sql',
  'pg_restapi--1.1--1.2.sql',
  'pg_restapi--1.2--1.3.sql',
  kwargs: contrib_data_args,
)

tests += {
  'name': 'pg_restapi',
  'sd': meson.current_source_dir(),
  'bd': meson.current_build_dir(),
  'regress': {
    'sql': [
      'pg_restapi',
      'pg_restapi_jwks',
    ],
  },
}
