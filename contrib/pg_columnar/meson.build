# Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)

pg_columnar_sources = files(
  'columnar_compression.c',
  'columnar_customscan.c',
  'columnar_metadata.c',
  'columnar_reader.c',
  'columnar_rowstate.c',
  'columnar_storage.c',
  'columnar_tableam.c',
  'columnar_writer.c',
)

if host_system == 'windows'
  pg_columnar_sources += rc_lib_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'pg_columnar',
    '--FILEDESC', 'pg_columnar - columnar table access method',])
endif

# lz4 and zstd are optional; the code checks USE_LZ4 / USE_ZSTD
pg_columnar = shared_module('pg_columnar',
  pg_columnar_sources,
  c_pch: pch_postgres_h,
  kwargs: contrib_mod_args + {
    'dependencies': [lz4, zstd, contrib_mod_args.get('dependencies', [])],
  },
)
contrib_targets += pg_columnar

install_data(
  'pg_columnar.control',
  'pg_columnar--1.0.sql',
  'pg_columnar--1.0--2.0.sql',
  'pg_columnar--2.0.sql',
  kwargs: contrib_data_args,
)

tests += {
  'name': 'pg_columnar',
  'sd': meson.current_source_dir(),
  'bd': meson.current_build_dir(),
  'regress': {
    'sql': [
      'columnar_basic',
      'columnar_types',
      'columnar_skip',
      'columnar_dml',
      'columnar_ddl',
    ],
  },
  'isolation': {
    'specs': [
      'columnar_concurrency',
      'columnar_rowlocks',
      'columnar_updchain',
      'columnar_rewrite',
    ],
  },
}
