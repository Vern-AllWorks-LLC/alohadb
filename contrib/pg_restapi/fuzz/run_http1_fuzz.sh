#!/bin/bash
# Fuzz the HTTP/1.1 request parser and framing of pg_restapi
# (restapi_http.c) natively and under valgrind.
#
#   run_http1_fuzz.sh <pg_config> <workdir> [native-iterations] [valgrind-iterations]
#
# Builds http1_fuzz from restapi_http.c (-DRESTAPI_HTTP1_FUZZ: the parsers
# only) and an arena allocator, against a copy of the server headers with
# assertions enabled.
set -euo pipefail
PGC=$1 W=$2 N=${3:-1000000} NV=${4:-5000}
SRC=$(cd "$(dirname "$0")/.." && pwd)

mkdir -p "$W/inc"
cp -r "$("$PGC" --includedir-server)/." "$W/inc/"
sed -i 's/^#undef USE_ASSERT_CHECKING$/#define USE_ASSERT_CHECKING 1/' "$W/inc/pg_config.h"
grep -q '^#define USE_ASSERT_CHECKING' "$W/inc/pg_config.h"
cc -g -O2 -Wall -Wno-unused-function -Wno-unused-variable -DRESTAPI_HTTP1_FUZZ -I"$SRC" -I"$W/inc" \
   -o "$W/http1_fuzz" "$SRC/fuzz/http1_fuzz.c" -L"$("$PGC" --libdir)" -lpgport -lm

"$W/http1_fuzz" fuzz "$N" 1

VG=(valgrind -q --error-exitcode=1 --leak-check=full --errors-for-leak-kinds=definite)
"${VG[@]}" "$W/http1_fuzz" fuzz "$NV" 2
echo "fuzzing done: no crashes, invariant failures or valgrind errors"
