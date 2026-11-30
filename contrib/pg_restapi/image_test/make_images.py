"""Test images for test_storage_image.sh (needs Pillow).

    python make_images.py <outdir>

Writes well-formed images in every supported layout plus malformed,
unsupported and decompression-bomb inputs.  The malformed ones are also the
seed corpus of fuzz/run_image_fuzz.sh.
"""
import io
import os
import struct
import sys
import zlib

from PIL import Image

out = sys.argv[1]
os.makedirs(out, exist_ok=True)


def save(name, data):
    with open(os.path.join(out, name), 'wb') as f:
        f.write(data)


def enc(img, fmt, **kw):
    b = io.BytesIO()
    img.save(b, fmt, **kw)
    return b.getvalue()


def gradient(w, h):
    img = Image.new('RGB', (w, h))
    px = img.load()
    for y in range(h):
        for x in range(w):
            px[x, y] = (x * 255 // max(w - 1, 1), y * 255 // max(h - 1, 1), 128)
    return img


photo = gradient(400, 300)
save('photo.jpg', enc(photo, 'JPEG', quality=90))
save('progressive.jpg', enc(photo, 'JPEG', quality=90, progressive=True))
save('gray.jpg', enc(photo.convert('L'), 'JPEG'))
save('cmyk.jpg', enc(Image.new('CMYK', (64, 48), (0, 255, 255, 0)), 'JPEG'))  # red
save('pic.webp', enc(gradient(320, 240), 'WEBP', quality=90))
save('pic.png', enc(gradient(300, 200), 'PNG'))

# raw 300 x 200, EXIF orientation 6 (rotate 90 CW): shown as 200 x 300;
# the left half of the raw image is red, so the top of the shown one is red
raw = Image.new('RGB', (300, 200), (0, 0, 255))
raw.paste((255, 0, 0), (0, 0, 150, 200))
exif = Image.Exif()
exif[0x0112] = 6
save('exif6.jpg', enc(raw, 'JPEG', quality=95, exif=exif.tobytes()))

# alpha: opaque red left half; right half fully transparent *green* (a
# resampler without premultiplication bleeds green into the edge)
alpha = Image.new('RGBA', (200, 100), (0, 255, 0, 0))
alpha.paste((255, 0, 0, 255), (0, 0, 100, 100))
save('alpha.png', enc(alpha, 'PNG'))
save('alpha.webp', enc(alpha, 'WEBP', lossless=True))
save('gray16.png', enc(Image.new('I;16', (120, 80), 30000), 'PNG'))
pal = Image.new('P', (90, 60), 1)
pal.putpalette([0, 0, 0, 255, 0, 0, 0, 255, 0] + [0] * 759)
save('palette_trns.png', enc(pal, 'PNG', transparency=0))
# large solid red, for area-averaging + DCT scaling
save('big.jpg', enc(Image.new('RGB', (3000, 2000), (220, 20, 20)), 'JPEG', quality=90))

# animated WebP: refused
frames = [Image.new('RGB', (32, 32), c) for c in ((255, 0, 0), (0, 255, 0))]
save('anim.webp', enc(frames[0], 'WEBP', save_all=True, append_images=frames[1:], duration=100))


def png_chunk(typ, data):
    return struct.pack('>I', len(data)) + typ + data + struct.pack('>I', zlib.crc32(typ + data) & 0xffffffff)


def bomb_png(w, h):
    # 1-bit grey, all zero: a few KB compressed for w*h pixels
    ihdr = struct.pack('>IIBBBBB', w, h, 1, 0, 0, 0, 0)
    row = b'\0' * (1 + (w + 7) // 8)
    comp = zlib.compressobj(9)
    data = b''.join(comp.compress(row) for _ in range(h)) + comp.flush()
    return b'\x89PNG\r\n\x1a\n' + png_chunk(b'IHDR', ihdr) + png_chunk(b'IDAT', data) + png_chunk(b'IEND', b'')


save('bomb.png', bomb_png(20000, 20000))          # 400 MP
small = enc(gradient(64, 64), 'JPEG')
i = small.find(b'\xff\xc0')                       # SOF0: height, width at +5
bomb = bytearray(small)
bomb[i + 5:i + 9] = struct.pack('>HH', 60000, 60000)
save('bomb.jpg', bytes(bomb))

png = enc(gradient(64, 64), 'PNG')
save('truncated.png', png[:len(png) // 2])
save('truncated.jpg', small[:len(small) // 2])
# a stray marker inside the entropy-coded data: libjpeg only warns
sos = small.find(b'\xff\xda')
mid = (sos + len(small)) // 2
save('corrupt_data.jpg', small[:mid] + b'\xff\xd5' + small[mid:])
bad = bytearray(png)
bad[40] ^= 0xFF                                   # inside IDAT: CRC error
save('badcrc.png', bytes(bad))
save('garbage.webp', b'RIFF\x20\0\0\0WEBPVP8 ' + os.urandom(24))
save('fake.gif', enc(gradient(16, 16), 'GIF'))
save('fake.avif', b'\0\0\0\x1cftypavif\0\0\0\0avifmif1miaf' + b'\0' * 64)
save('fake.heic', b'\0\0\0\x18ftypheic\0\0\0\0mif1heic' + b'\0' * 64)
save('text.txt', b'hello, not an image\n')
