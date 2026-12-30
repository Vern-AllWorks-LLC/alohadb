# Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)

if not ssl.found() or ssl_library != 'openssl'
  subdir_done()
endif

pg_postquantum_sources = files(
  'pg_postquantum.c',
)

if host_system == 'windows'
  pg_postquantum_sources += rc_lib_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'pg_postquantum',
    '--FILEDESC', 'pg_postquantum - post-quantum cryptography',])
endif

pg_postquantum = shared_module('pg_postquantum',
  pg_postquantum_sources,
  c_pch: pch_postgres_h,
  kwargs: contrib_mod_args + {
    'dependencies': [ssl, contrib_mod_args['dependencies']]
  },
)
contrib_targets += pg_postquantum

install_data(
  'pg_postquantum.control',
  'pg_postquantum--1.0.sql',
  kwargs: contrib_data_args,
)

tests += {
  'name': 'pg_postquantum',
  'sd': meson.current_source_dir(),
  'bd': meson.current_build_dir(),
  'regress': {
    'sql': [
      'pg_postquantum',
    ],
  },
}
