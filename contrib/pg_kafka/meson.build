# Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)

pg_kafka_sources = files(
  'pg_kafka.c',
  'kafka_consumer.c',
  'kinesis_consumer.c',
)

if host_system == 'windows'
  pg_kafka_sources += rc_lib_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'pg_kafka',
    '--FILEDESC', 'pg_kafka - inbound Kafka-protocol and Kinesis-API stream consumer',])
endif

# Kafka consumers need the Kafka client library (librdkafka); Kinesis
# consumers need libcurl and OpenSSL.  Without them the extension still
# loads and reports which consumer types this server cannot run.
rdkafka_dep = dependency('rdkafka', required: false)

pg_kafka_deps = [contrib_mod_args['dependencies']]
pg_kafka_c_args = []
if rdkafka_dep.found()
  pg_kafka_deps += rdkafka_dep
  pg_kafka_c_args += '-DUSE_RDKAFKA'
endif
# (Not core's USE_LIBCURL: that also requires the OAuth event loop, which
# Windows lacks.)
if libcurl.found() and ssl.found()
  pg_kafka_deps += [libcurl, ssl]
  pg_kafka_c_args += '-DUSE_KINESIS'
endif

pg_kafka = shared_module('pg_kafka',
  pg_kafka_sources,
  c_pch: pch_postgres_h,
  c_args: pg_kafka_c_args,
  kwargs: contrib_mod_args + {'dependencies': pg_kafka_deps},
)
contrib_targets += pg_kafka

install_data(
  'pg_kafka.control',
  'pg_kafka--1.0.sql',
  'pg_kafka--1.0--1.1.sql',
  kwargs: contrib_data_args,
)

tests += {
  'name': 'pg_kafka',
  'sd': meson.current_source_dir(),
  'bd': meson.current_build_dir(),
  'regress': {
    'sql': [
      'kafka',
    ],
  },
}
