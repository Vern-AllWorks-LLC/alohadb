#!/bin/bash
# Fuzz the WebSocket frame parser, message reassembly, UTF-8 validator,
# binary broadcast / handshake header parsers (restapi_ws_frame.c) and
# permessage-deflate negotiation and (de)compression (restapi_ws_deflate.c,
# when the server was built with zlib) of pg_restapi's Realtime endpoint,
# natively and under valgrind.
#
#   run_ws_fuzz.sh <pg_config> <workdir> [native-iterations] [valgrind-iterations]
#
# Builds ws_fuzz from restapi_ws_frame.c, restapi_ws_deflate.c and stubs,
# against a copy of the server headers with assertions enabled; links
# libpgcommon/libpgport (the reference UTF-8 validator pg_utf8_islegal())
# and zlib.
set -euo pipefail
PGC=$1 W=$2 N=${3:-200000} NV=${4:-3000}
SRC=$(cd "$(dirname "$0")/.." && pwd)

mkdir -p "$W/inc"
cp -r "$("$PGC" --includedir-server)/." "$W/inc/"
sed -i 's/^#undef USE_ASSERT_CHECKING$/#define USE_ASSERT_CHECKING 1/' "$W/inc/pg_config.h"
grep -q '^#define USE_ASSERT_CHECKING' "$W/inc/pg_config.h"
ZLIB=""
grep -q '^#define HAVE_LIBZ 1' "$W/inc/pg_config.h" && ZLIB=-lz
cc -g -O2 -Wall -Wno-unused-function -I"$SRC" -I"$W/inc" -o "$W/ws_fuzz" \
   "$SRC/fuzz/ws_fuzz.c" "$SRC/restapi_ws_frame.c" "$SRC/restapi_ws_deflate.c" \
   -L"$("$PGC" --libdir)" -lpgcommon -lpgport $ZLIB -lm

"$W/ws_fuzz" utf8 $((N * 10)) 1
"$W/ws_fuzz" roundtrip "$N" 2
"$W/ws_fuzz" mutate "$N" 3
"$W/ws_fuzz" misc "$N" 4
"$W/ws_fuzz" negotiate "$N" 9
if [ -n "$ZLIB" ]; then
  "$W/ws_fuzz" deflate $((N / 4)) 10
  "$W/ws_fuzz" deflatemisc $((N / 20)) 11
fi

VG=(valgrind -q --error-exitcode=1 --leak-check=full --errors-for-leak-kinds=definite --show-possibly-lost=no)
"${VG[@]}" "$W/ws_fuzz" utf8 $((NV * 10)) 5
"${VG[@]}" "$W/ws_fuzz" roundtrip "$NV" 6
"${VG[@]}" "$W/ws_fuzz" mutate "$NV" 7
"${VG[@]}" "$W/ws_fuzz" misc "$NV" 8
"${VG[@]}" "$W/ws_fuzz" negotiate "$NV" 12
if [ -n "$ZLIB" ]; then
  "${VG[@]}" "$W/ws_fuzz" deflate $((NV / 4)) 13
  "${VG[@]}" "$W/ws_fuzz" deflatemisc $((NV / 20)) 14
fi
echo "WebSocket fuzzing done: no crashes, assertion failures, mismatches or valgrind errors"
