#!/bin/bash
# Fuzz the WebSocket frame parser, message reassembly, UTF-8 validator and
# binary broadcast / handshake header parsers of pg_restapi's Realtime
# endpoint (restapi_ws_frame.c) natively and under valgrind.
#
#   run_ws_fuzz.sh <pg_config> <workdir> [native-iterations] [valgrind-iterations]
#
# Builds ws_fuzz from restapi_ws_frame.c and stubs, against a copy of the
# server headers with assertions enabled; links libpgcommon/libpgport (the
# reference UTF-8 validator pg_utf8_islegal()).
set -euo pipefail
PGC=$1 W=$2 N=${3:-200000} NV=${4:-3000}
SRC=$(cd "$(dirname "$0")/.." && pwd)

mkdir -p "$W/inc"
cp -r "$("$PGC" --includedir-server)/." "$W/inc/"
sed -i 's/^#undef USE_ASSERT_CHECKING$/#define USE_ASSERT_CHECKING 1/' "$W/inc/pg_config.h"
grep -q '^#define USE_ASSERT_CHECKING' "$W/inc/pg_config.h"
cc -g -O2 -Wall -Wno-unused-function -I"$SRC" -I"$W/inc" -o "$W/ws_fuzz" \
   "$SRC/fuzz/ws_fuzz.c" "$SRC/restapi_ws_frame.c" \
   -L"$("$PGC" --libdir)" -lpgcommon -lpgport -lm

"$W/ws_fuzz" utf8 $((N * 10)) 1
"$W/ws_fuzz" roundtrip "$N" 2
"$W/ws_fuzz" mutate "$N" 3
"$W/ws_fuzz" misc "$N" 4

VG=(valgrind -q --error-exitcode=1 --leak-check=full --errors-for-leak-kinds=definite)
"${VG[@]}" "$W/ws_fuzz" utf8 $((NV * 10)) 5
"${VG[@]}" "$W/ws_fuzz" roundtrip "$NV" 6
"${VG[@]}" "$W/ws_fuzz" mutate "$NV" 7
"${VG[@]}" "$W/ws_fuzz" misc "$NV" 8
echo "WebSocket fuzzing done: no crashes, assertion failures, mismatches or valgrind errors"
