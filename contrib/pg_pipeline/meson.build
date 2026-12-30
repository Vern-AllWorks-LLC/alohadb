# Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)

pg_pipeline_sources = files(
  'pg_pipeline.c',
)

if host_system == 'windows'
  pg_pipeline_sources += rc_lib_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'pg_pipeline',
    '--FILEDESC', 'pg_pipeline - task pipelines with dependencies',])
endif

pg_pipeline = shared_module('pg_pipeline',
  pg_pipeline_sources,
  c_pch: pch_postgres_h,
  kwargs: contrib_mod_args,
)
contrib_targets += pg_pipeline

install_data(
  'pg_pipeline.control',
  'pg_pipeline--1.0.sql',
  'pg_pipeline--1.0--1.1.sql',
  kwargs: contrib_data_args,
)

tests += {
  'name': 'pg_pipeline',
  'sd': meson.current_source_dir(),
  'bd': meson.current_build_dir(),
  'regress': {
    'sql': [
      'pipeline',
    ],
  },
}
