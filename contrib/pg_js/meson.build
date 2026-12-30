# Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
#
# pg_js: JavaScript procedural language and edge-function runtime.  The
# engine (engine/: vendored source, MIT licence, see NOTICE) is portable C11 built from
# the vendored source as a static library linked into the module.

pg_js_engine_sources = files(
  'engine/quickjs.c',
  'engine/libregexp.c',
  'engine/libunicode.c',
  'engine/dtoa.c',
)

# The engine is third-party code: build it with its own flags and without
# the server's warning set.
pg_js_engine_args = cc.get_supported_arguments([
  '-w',
  '-funsigned-char',
  '-fno-strict-aliasing',
])
if not get_option('cassert')
  # the engine's internal consistency assertions
  pg_js_engine_args += '-DNDEBUG'
endif

pg_js_engine = static_library('pg_js_engine',
  pg_js_engine_sources,
  c_args: pg_js_engine_args,
  pic: true,
  dependencies: [thread_dep],
  build_by_default: false,
  install: false,
)

# the web-platform prelude, embedded as a C string
pg_js_prelude_h = custom_target('pg_js_prelude.h',
  input: files('pg_js_prelude.js'),
  output: 'pg_js_prelude.h',
  command: [perl, files('gen_prelude.pl'), '@INPUT@', '@OUTPUT@'],
)

pg_js_sources = files(
  'pg_js.c',
  'pg_js_convert.c',
  'pg_js_native.c',
)

if host_system == 'windows'
  pg_js_sources += rc_lib_gen.process(win32ver_rc, extra_args: [
    '--NAME', 'pg_js',
    '--FILEDESC', 'pg_js - JavaScript procedural language and edge functions',])
endif

pg_js_deps = [declare_dependency(include_directories: include_directories('.', 'engine'))]
# libcurl (optional): fetch() for outbound HTTP; without it fetch() throws
if libcurl.found()
  pg_js_deps += [libcurl, declare_dependency(compile_args: ['-DPGJS_HAVE_CURL'])]
endif

pg_js = shared_module('pg_js',
  pg_js_sources, pg_js_prelude_h,
  link_with: pg_js_engine,
  kwargs: contrib_mod_args + {
    'dependencies': contrib_mod_args['dependencies'] + pg_js_deps,
  },
)
contrib_targets += pg_js

install_data(
  'pg_js.control',
  'pg_js--1.0.sql',
  kwargs: contrib_data_args,
)

tests += {
  'name': 'pg_js',
  'sd': meson.current_source_dir(),
  'bd': meson.current_build_dir(),
  'regress': {
    'sql': [
      'js_basic',
      'js_types',
      'js_async',
      'js_sql',
      'js_limits',
      'js_edge',
    ],
  },
}
