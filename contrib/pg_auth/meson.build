# Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)

pg_auth_sources = files(
  'pg_auth.c',
  'auth_cbor.c',
  'auth_webauthn.c',
  'auth_saml.c',
)

if host_system == 'windows'
  pg_auth_sources += rc_lib_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'pg_auth',
    '--FILEDESC', 'pg_auth - authentication API for pg_restapi (/auth/v1)',])
endif

# libcurl (optional): SMTP delivery and the OAuth code exchange
pg_auth_deps = []
if libcurl.found()
  pg_auth_deps += [libcurl, declare_dependency(compile_args: ['-DUSE_PG_AUTH_CURL'])]
endif
# OpenSSL (optional): WebAuthn verification
if ssl.found()
  pg_auth_deps += ssl
endif

# libxml2 + OpenSSL (optional): SAML 2.0 single sign-on
if libxml.found() and libxml.version().version_compare('>=2.9') and ssl.found() and ssl_library == 'openssl'
  pg_auth_deps += [libxml, ssl, declare_dependency(compile_args: ['-DUSE_PG_AUTH_SAML'])]
endif

pg_auth = shared_module('pg_auth',
  pg_auth_sources,
  c_pch: pch_postgres_h,
  kwargs: contrib_mod_args + {
    'dependencies': contrib_mod_args['dependencies'] + pg_auth_deps,
  },
)
contrib_targets += pg_auth

install_data(
  'pg_auth.control',
  'pg_auth--1.0.sql',
  'pg_auth--1.0--1.1.sql',
  'pg_auth--1.1--1.2.sql',
  'pg_auth--1.2--1.3.sql',
  kwargs: contrib_data_args,
)

tests += {
  'name': 'pg_auth',
  'sd': meson.current_source_dir(),
  'bd': meson.current_build_dir(),
  'regress': {
    'sql': [
      'pg_auth',
      'pg_auth_webauthn',
      'pg_auth_saml',
      'pg_auth_upgrade',
      'pg_auth_security',
    ],
  },
}
