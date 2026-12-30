# Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)

install_data(
  'pg_agenttrace.control',
  'pg_agenttrace--1.0.sql',
  kwargs: contrib_data_args,
)

tests += {
  'name': 'pg_agenttrace',
  'sd': meson.current_source_dir(),
  'bd': meson.current_build_dir(),
  'regress': {
    'sql': [
      'pg_agenttrace',
    ],
  },
}
