# Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)

pg_raft_sources = files(
  'pg_raft.c',
)

if host_system == 'windows'
  pg_raft_sources += rc_lib_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'pg_raft',
    '--FILEDESC', 'pg_raft - Raft consensus replication worker',])
endif

pg_raft = shared_module('pg_raft',
  pg_raft_sources,
  c_pch: pch_postgres_h,
  kwargs: contrib_mod_args + {
    'dependencies': contrib_mod_args['dependencies'] + [libpq],
  },
)
contrib_targets += pg_raft

install_data(
  'pg_raft.control',
  'pg_raft--1.0.sql',
  kwargs: contrib_data_args,
)
