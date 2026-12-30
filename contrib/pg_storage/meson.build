# Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
#
# SQL-only extension: the storage schema served by pg_restapi at /storage/v1
# (storage.gc() is implemented in the pg_restapi library).

install_data(
  'pg_storage.control',
  'pg_storage--1.0.sql',
  'pg_storage--1.0--1.1.sql',
  kwargs: contrib_data_args,
)

tests += {
  'name': 'pg_storage',
  'sd': meson.current_source_dir(),
  'bd': meson.current_build_dir(),
  'regress': {
    'sql': [
      'pg_storage',
    ],
  },
}
