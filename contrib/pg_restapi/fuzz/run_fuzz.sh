#!/bin/bash
# Fuzz the HTTP/2 frame parser and the HPACK decoder of pg_restapi's
# OTLP/gRPC receiver natively and under valgrind.
#
#   run_fuzz.sh <pg_config> <workdir> [native-iterations] [valgrind-iterations]
#
# PYTHON must name a python with the h2 and hpack packages (for the seeds).
# Builds h2_fuzz from restapi_grpc.c (-DRESTAPI_H2_FUZZ), restapi_hpack.c and
# stubs, against a copy of the server headers with assertions enabled.
set -euo pipefail
PGC=$1 W=$2 N=${3:-2000000} NV=${4:-20000}
PYTHON=${PYTHON:-python3}
SRC=$(cd "$(dirname "$0")/.." && pwd)

mkdir -p "$W/inc"
cp -r "$("$PGC" --includedir-server)/." "$W/inc/"
sed -i 's/^#undef USE_ASSERT_CHECKING$/#define USE_ASSERT_CHECKING 1/' "$W/inc/pg_config.h"
grep -q '^#define USE_ASSERT_CHECKING' "$W/inc/pg_config.h"
cc -g -O2 -Wall -Wno-unused-function -DRESTAPI_H2_FUZZ -I"$SRC" -I"$W/inc" -o "$W/h2_fuzz" \
   "$SRC/fuzz/h2_fuzz.c" "$SRC/restapi_grpc.c" "$SRC/restapi_hpack.c" \
   -L"$("$PGC" --libdir)" -lpgport -lz -lm
"$PYTHON" "$SRC/fuzz/make_seeds.py" "$W/seeds"

"$W/h2_fuzz" hpackdiff "$W/seeds/hpackdiff.bin"
"$W/h2_fuzz" hpack "$W/seeds" "$N" 1
"$W/h2_fuzz" frames "$W/seeds" "$N" 2

VG=(valgrind -q --error-exitcode=1 --leak-check=full --errors-for-leak-kinds=definite)
"${VG[@]}" "$W/h2_fuzz" hpackdiff "$W/seeds/hpackdiff.bin"
"${VG[@]}" "$W/h2_fuzz" hpack "$W/seeds" "$NV" 3
"${VG[@]}" "$W/h2_fuzz" frames "$W/seeds" "$NV" 4
echo "fuzzing done: no crashes, assertion failures or valgrind errors"
