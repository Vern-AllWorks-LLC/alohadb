# Copyright (c) 2025, Vern AllWorks LLC (vernallworks.com)

test_simulation = shared_module('test_simulation',
  files(
    'test_simulation.c',
    'sim_prng.c',
    'sim_fault.c',
  ),
  kwargs: pg_test_mod_args,
)
test_install_libs += test_simulation

test_install_data += files(
  'test_simulation.control',
  'test_simulation--1.0.sql',
)
