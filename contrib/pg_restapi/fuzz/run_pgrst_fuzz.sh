#!/bin/bash
# Unit-test and fuzz the /rest/v1 URL parsers (restapi_pgrst_parse.c)
# natively and under valgrind.
#
#   run_pgrst_fuzz.sh <pg_config> <workdir> [native-iterations] [valgrind-iterations]
#
# Builds pgrst_fuzz from restapi_pgrst_parse.c and an arena allocator,
# against a copy of the server headers with assertions enabled.
set -euo pipefail
PGC=$1 W=$2 N=${3:-2000000} NV=${4:-20000}
SRC=$(cd "$(dirname "$0")/.." && pwd)

mkdir -p "$W/inc"
cp -r "$("$PGC" --includedir-server)/." "$W/inc/"
sed -i 's/^#undef USE_ASSERT_CHECKING$/#define USE_ASSERT_CHECKING 1/' "$W/inc/pg_config.h"
grep -q '^#define USE_ASSERT_CHECKING' "$W/inc/pg_config.h"
cc -g -O2 -Wall -Wno-unused-function -I"$SRC" -I"$W/inc" -o "$W/pgrst_fuzz" \
   "$SRC/fuzz/pgrst_fuzz.c" "$SRC/restapi_pgrst_parse.c" \
   -L"$("$PGC" --libdir)" -lpgport -lm

"$W/pgrst_fuzz" unit
"$W/pgrst_fuzz" fuzz "$N" 1

VG=(valgrind -q --error-exitcode=1 --leak-check=full --errors-for-leak-kinds=definite)
"${VG[@]}" "$W/pgrst_fuzz" unit
"${VG[@]}" "$W/pgrst_fuzz" fuzz "$NV" 2
echo "fuzzing done: no crashes, assertion failures or valgrind errors"
