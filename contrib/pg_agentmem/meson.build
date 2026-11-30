# Copyright (c) 2026, AlohaDB

install_data(
  'pg_agentmem.control',
  'pg_agentmem--1.0.sql',
  'pg_agentmem--1.0--1.1.sql',
  'pg_agentmem--1.1--1.2.sql',
  kwargs: contrib_data_args,
)

tests += {
  'name': 'pg_agentmem',
  'sd': meson.current_source_dir(),
  'bd': meson.current_build_dir(),
  'regress': {
    'sql': [
      'agentmem',
      'agentmem_recall',
      'agentmem_integration',
      'agentmem_tenancy',
      'agentmem_graph_walk',
      'agentmem_ingest',
      'agentmem_api',
    ],
  },
}
