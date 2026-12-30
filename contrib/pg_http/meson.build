# Copyright (c) 2025, Vern AllWorks LLC (vernallworks.com)

pg_http_sources = files(
  'pg_http.c',
  'http_client.c',
)

if host_system == 'windows'
  pg_http_sources += rc_lib_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'pg_http',
    '--FILEDESC', 'pg_http - HTTP client extension',])
endif

# https:// URLs go through libcurl when the server is built with it
pg_http_mod_args = contrib_mod_args
if libcurl.found()
  pg_http_mod_args = contrib_mod_args + {
    'dependencies': [libcurl, contrib_mod_args['dependencies']],
  }
endif

pg_http = shared_module('pg_http',
  pg_http_sources,
  c_pch: pch_postgres_h,
  kwargs: pg_http_mod_args,
)
contrib_targets += pg_http

install_data(
  'pg_http.control',
  'pg_http--1.0.sql',
  kwargs: contrib_data_args,
)
