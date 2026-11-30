#!/bin/bash
# Fuzz the Storage API's multipart/form-data parser natively and under
# valgrind.  The parser has no PostgreSQL dependencies, so this needs only
# a C compiler (and valgrind).
#
#   run_multipart_fuzz.sh <workdir> [native-iterations] [valgrind-iterations]
set -euo pipefail
W=$1 N=${2:-2000000} NV=${3:-50000}
SRC=$(cd "$(dirname "$0")/.." && pwd)

mkdir -p "$W"
cc -g -O2 -Wall -Wextra -Wno-unused-parameter -o "$W/multipart_fuzz" \
   "$SRC/fuzz/multipart_fuzz.c" "$SRC/restapi_multipart.c"

"$W/multipart_fuzz" roundtrip "$N" 1
"$W/multipart_fuzz" mutate "$N" 2
"$W/multipart_fuzz" ctype "$N" 3

VG=(valgrind -q --error-exitcode=1 --leak-check=full --errors-for-leak-kinds=definite)
"${VG[@]}" "$W/multipart_fuzz" roundtrip "$NV" 4
"${VG[@]}" "$W/multipart_fuzz" mutate "$NV" 5
"${VG[@]}" "$W/multipart_fuzz" ctype "$NV" 6
echo "fuzzing done: no crashes, invariant failures or valgrind errors"
