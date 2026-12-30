# Copyright (c) 2025, Vern AllWorks LLC (vernallworks.com)

pg_parquetio_sources = files(
  'pg_parquetio.c',
  'csv_reader.c',
  'json_reader.c',
  'parquet_reader.c',
  'parquet_full.c',
  'pq_common.c',
  'export_common.c',
  'parquet_writer.c',
  'arrow_writer.c',
  'pq_codec.c',
  'pq_meta.c',
  'pq_io.c',
  'pq_remote.c',
  'pq_decode.c',
  'pq_scan.c',
  'pq_fdw.c',
  'pq_functions.c',
)

# Page codecs come from the libraries the server is built with; remote
# (HTTP(S) / S3) reads need libcurl and are disabled without it.
pg_parquetio_c_args = []
pg_parquetio_deps = [zlib, zstd, lz4]
pg_parquetio_curl = dependency('libcurl', required: false)
if pg_parquetio_curl.found()
  pg_parquetio_c_args += ['-DPQ_HAVE_LIBCURL']
  pg_parquetio_deps += [pg_parquetio_curl]
endif

if host_system == 'windows'
  pg_parquetio_sources += rc_lib_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'pg_parquetio',
    '--FILEDESC', 'pg_parquetio - Parquet, CSV, and JSON reader; Parquet and Arrow writer',])
endif

pg_parquetio = shared_module('pg_parquetio',
  pg_parquetio_sources,
  c_pch: pch_postgres_h,
  c_args: pg_parquetio_c_args,
  kwargs: contrib_mod_args + {
    'dependencies': contrib_mod_args.get('dependencies', []) + pg_parquetio_deps,
  },
)
contrib_targets += pg_parquetio

install_data(
  'pg_parquetio.control',
  'pg_parquetio--1.0.sql',
  'pg_parquetio--1.0--1.1.sql',
  'pg_parquetio--1.1--1.2.sql',
  'pg_parquetio--1.2--1.3.sql',
  'pg_parquetio--1.3--1.4.sql',
  kwargs: contrib_data_args,
)

tests += {
  'name': 'pg_parquetio',
  'sd': meson.current_source_dir(),
  'bd': meson.current_build_dir(),
  'regress': {
    'sql': [
      'parquet_v11',
      'parquet_write',
      'parquet_typed',
      'parquetio_fdw',
    ],
  },
}
