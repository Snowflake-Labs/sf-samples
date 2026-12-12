"""Generate synthetic scanned warranty-claim forms (PNG) plus their answer key.
Each form mixes the hard cases: ticked checkboxes, handwritten-style fields and a parts table with empty cells."""
import json, random, sys
from pathlib import Path
from PIL import Image, ImageDraw, ImageFont, ImageFilter

FONT = '/usr/share/fonts/ttf-dejavu/'
PRINT = ImageFont.truetype(FONT + 'DejaVuSans.ttf', 26)
BOLD = ImageFont.truetype(FONT + 'DejaVuSans-Bold.ttf', 36)
SMALL = ImageFont.truetype(FONT + 'DejaVuSans.ttf', 22)
PRODUCTS = ['Laptop', 'Phone', 'Tablet', 'Headphones']
ISSUES = ['Cracked screen', 'Battery', 'Will not power on', 'Water damage']
NAMES = ['Maria Okafor', 'Jonas Lindqvist', 'Priya Raman', 'Tom Becker', 'Aiko Tanaka', 'Luis Moreno',
         'Grace Holloway', 'Omar Haddad', 'Nina Petrova', 'Sam Whitfield', 'Elena Rossi', 'Kwame Mensah']
PARTS = [('Display panel', 189.0), ('Battery pack', 79.5), ('Charging port', 34.0), ('Back cover', 22.0),
         ('Speaker module', 41.25), ('Labor (1 hr)', 65.0)]


def hand(draw, xy, text, rng, size=34):
    """Handwriting stand-in: oblique font, blue ink, per-letter jitter."""
    f = ImageFont.truetype(FONT + 'DejaVuSerif-BoldItalic.ttf' if rng.random() < .5 else FONT + 'DejaVuSansCondensed-Oblique.ttf', size)
    x, y = xy
    for ch in text:
        draw.text((x, y + rng.randint(-3, 3)), ch, font=f, fill=(25, 45, 140))
        x += draw.textlength(ch, font=f) + rng.randint(-1, 2)


def box(draw, x, y, label, ticked, rng):
    draw.rectangle([x, y, x + 26, y + 26], outline='black', width=2)
    if ticked:  # hand-drawn tick
        draw.line([x + 4, y + 14, x + 11, y + 23, x + 27, y - 4], fill=(25, 45, 140), width=4)
    draw.text((x + 38, y - 1), label, font=PRINT, fill='black')


def make(i, rng):
    img = Image.new('RGB', (1275, 1650), (250, 248, 242))
    d = ImageDraw.Draw(img)
    claim = f'WC-{2026}-{1040 + i * 7}'
    name = NAMES[i]
    date = f'2026-{rng.randint(6, 11):02d}-{rng.randint(1, 28):02d}'
    product = PRODUCTS[i % 4]
    issues = sorted(rng.sample(ISSUES, rng.randint(1, 2)), key=ISSUES.index)
    express = rng.random() < .5
    d.text((80, 70), 'WARRANTY CLAIM FORM', font=BOLD, fill='black')
    d.text((80, 125), 'Please print clearly. Tick all boxes that apply.', font=SMALL, fill=(60, 60, 60))
    d.text((860, 80), 'Claim no.', font=SMALL, fill='black'); d.text((860, 110), claim, font=PRINT, fill='black')
    y = 200
    for label, val in [('Customer name', name), ('Purchase date', date)]:
        d.text((80, y), label, font=PRINT, fill='black'); d.line([330, y + 34, 1180, y + 34], fill='black', width=1)
        hand(d, (345, y - 8), val, rng); y += 80
    d.text((80, y), 'Product', font=PRINT, fill='black'); y += 45
    for k, p in enumerate(PRODUCTS):
        box(d, 100 + k * 270, y, p, p == product, rng)
    y += 75; d.text((80, y), 'Issue', font=PRINT, fill='black'); y += 45
    for k, s in enumerate(ISSUES):
        box(d, 100 + (k % 2) * 520, y + (k // 2) * 50, s, s in issues, rng)
    y += 130
    box(d, 100, y, 'Express return shipping requested', express, rng)
    y += 80; d.text((80, y), 'Parts and labor', font=PRINT, fill='black'); y += 45
    cols = [100, 560, 720, 920, 1160]
    heads = ['Part', 'Qty', 'Unit price', 'Line total']
    d.rectangle([cols[0], y, cols[-1], y + 46], outline='black', width=2)
    for k, h in enumerate(heads): d.text((cols[k] + 10, y + 10), h, font=PRINT, fill='black')
    rows = rng.sample(PARTS, rng.randint(2, 4)); total = 0.0; table = []
    blank = rng.randrange(len(rows))  # one row leaves Unit price empty (hard case)
    for r, (part, price) in enumerate(rows):
        qty = rng.randint(1, 2); line = round(qty * price, 2); total += line
        ry = y + 46 + r * 46
        d.rectangle([cols[0], ry, cols[-1], ry + 46], outline='black', width=1)
        for c in cols[1:-1]: d.line([c, y, c, ry + 46], fill='black', width=1)
        hand(d, (cols[0] + 10, ry + 4), part, rng, 28); hand(d, (cols[1] + 20, ry + 4), str(qty), rng, 28)
        if r != blank: hand(d, (cols[2] + 10, ry + 4), f'{price:.2f}', rng, 28)
        hand(d, (cols[3] + 10, ry + 4), f'{line:.2f}', rng, 28)
        table.append({'part': part, 'qty': str(qty), 'unit_price': '' if r == blank else f'{price:.2f}', 'line_total': f'{line:.2f}'})
    y = y + 46 + len(rows) * 46 + 30
    d.text((720, y), 'Total', font=PRINT, fill='black'); hand(d, (930, y - 6), f'{total:.2f}', rng)
    d.text((80, y + 90), 'Customer signature', font=SMALL, fill='black'); hand(d, (330, y + 75), name.split()[0][0] + '. ' + name.split()[1], rng, 40)
    img = img.rotate(rng.uniform(-1.2, 1.2), expand=False, fillcolor=(250, 248, 242), resample=Image.BICUBIC)
    img = img.filter(ImageFilter.GaussianBlur(0.6))
    key = {'claim_number': claim, 'customer_name': name, 'purchase_date': date, 'product': product,
           'issues': ', '.join(issues), 'express_shipping': 'yes' if express else 'no', 'total': f'{total:.2f}'}
    return img, key, table


if __name__ == '__main__':
    out = Path(sys.argv[1]); out.mkdir(parents=True, exist_ok=True)
    rng = random.Random(1210); keys = []
    for i in range(12):
        img, key, table = make(i, rng)
        fn = f'claim_{i + 1:02d}.png'; img.save(out / fn, optimize=True)
        keys.append({'form_id': i + 1, 'file_name': fn, 'fields': key, 'parts': table})
    (out / 'answer_key.json').write_text(json.dumps(keys, indent=1))
    print('wrote', len(keys))
