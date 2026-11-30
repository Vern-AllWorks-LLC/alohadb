#!/bin/bash
# Fuzz the Storage image codecs and resampler (restapi_image_codec.c)
# natively and under valgrind, outside PostgreSQL.  Needs a C compiler,
# pkg-config with libjpeg, libpng and libwebp, valgrind, and a Python with
# Pillow to write the seed corpus (../image_test/make_images.py: valid
# images in every layout plus truncated, corrupt, bomb and unsupported
# inputs).
#
#   run_image_fuzz.sh <workdir> <python-with-Pillow> [native-iterations] [valgrind-iterations]
set -euo pipefail
W=$1 PY=$2 N=${3:-20000} NV=${4:-1500}
SRC=$(cd "$(dirname "$0")/.." && pwd)

mkdir -p "$W/corpus"
"$PY" -I "$SRC/image_test/make_images.py" "$W/corpus"
rm -f "$W/corpus/big.jpg"		# slow under valgrind; covered by the e2e test

DEFS=() LIBS=()
for c in libjpeg:JPEG libpng:PNG libwebp:WEBP; do
  if pkg-config --exists "${c%%:*}"; then
    DEFS+=("-DHAVE_RESTAPI_${c##*:}" $(pkg-config --cflags "${c%%:*}"))
    LIBS+=($(pkg-config --libs "${c%%:*}"))
  fi
done
cc -g -O2 -Wall -Wextra -Wno-unused-parameter -DRESTAPI_IMAGE_STANDALONE "${DEFS[@]}" \
   -o "$W/image_fuzz" "$SRC/fuzz/image_fuzz.c" "$SRC/restapi_image_codec.c" "${LIBS[@]}" -lm

"$W/image_fuzz" "$N" 1 "$W"/corpus/*
"$W/image_fuzz" "$N" 2 "$W"/corpus/*

# libjpeg-turbo's SIMD code computes on padding columns, which valgrind
# reports as uninitialised output (false positives, also for valid images);
# its plain C code is checked instead.
export JSIMD_FORCENONE=1
VG=(valgrind -q --error-exitcode=1 --leak-check=full --errors-for-leak-kinds=definite,indirect
    --show-leak-kinds=definite,indirect)
"${VG[@]}" "$W/image_fuzz" "$NV" 3 "$W"/corpus/*
"${VG[@]}" "$W/image_fuzz" "$NV" 4 "$W"/corpus/*
echo "image fuzzing done: no crashes, invariant failures, valgrind errors or leaks"
