"""Decode an image from stdin with Pillow and print facts as JSON.

{"format": "WEBP", "width": .., "height": .., "mode": "RGBA",
 "alpha": true, "max_green_visible": .., "top": [r, g, b], "bottom": [...]}
"""
import io
import json
import sys

from PIL import Image

data = sys.stdin.buffer.read()
try:
    img = Image.open(io.BytesIO(data))
    img.load()
except Exception as e:  # noqa: BLE001
    print(json.dumps({'error': str(e), 'len': len(data)}))
    sys.exit(0)
rgba = img.convert('RGBA')
w, h = rgba.size
px = rgba.load()
maxg = 0
has_alpha = False
for y in range(h):
    for x in range(w):
        r, g, b, a = px[x, y]
        if a < 255:
            has_alpha = True
        if a >= 16:
            maxg = max(maxg, g)
print(json.dumps({
    'format': img.format, 'width': w, 'height': h, 'mode': img.mode,
    'alpha': has_alpha, 'max_green_visible': maxg,
    'top': list(px[w // 2, 0][:3]), 'bottom': list(px[w // 2, h - 1][:3]),
    'center': list(px[w // 2, h // 2]),
}))
