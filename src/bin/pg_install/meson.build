# Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)

# packages are zip archives: pg_install needs zlib
if not zlib.found()
  subdir_done()
endif

pg_install_sources = files(
  'pg_install.c',
  'pi_zip.c',
)

if host_system == 'windows'
  pg_install_sources += rc_bin_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'pg_install',
    '--FILEDESC', 'pg_install - install, remove and package extensions',])
endif

pg_install = executable('pg_install',
  pg_install_sources,
  dependencies: [frontend_code, libpq, zlib],
  kwargs: default_bin_args,
)
bin_targets += pg_install
