# Sinh docs/lakehouse_architecture.png — sơ đồ kiến trúc lakehouse production
# Chạy: python docs/lakehouse_architecture_diagram.py
from pathlib import Path
from PIL import Image, ImageDraw, ImageFont
import math

ROOT = Path(__file__).parent
W, H = 2400, 1320
INK, MUTED, LINE = '#111827', '#4b5563', '#cbd5e1'
ARROW, DASHC = '#374151', '#94a3b8'
VIOLET, GREEN, BLUE, ORANGE, RED, PINK, TEAL, SLATE, PURPLE, ICE = (
    '#7e22ce', '#16a34a', '#2563eb', '#ea580c', '#dc2626', '#db2777',
    '#0d9488', '#475569', '#a855f7', '#0ea5e9')

img = Image.new('RGB', (W, H), '#f2f5fa')
d = ImageDraw.Draw(img)
F = 'C:/Windows/Fonts/'
f_title = ImageFont.truetype(F + 'seguisb.ttf', 44)
f_sub = ImageFont.truetype(F + 'segoeui.ttf', 22)
f_label = ImageFont.truetype(F + 'seguisb.ttf', 28)
f_pill = ImageFont.truetype(F + 'segoeui.ttf', 19)
f_note = ImageFont.truetype(F + 'segoeui.ttf', 20)


def center(x, y, text, font, fill=INK):
    bb = d.textbbox((0, 0), text, font=font)
    d.text((x - (bb[2] - bb[0]) // 2, y), text, font=font, fill=fill)


def circle(cx, cy, r, color):
    d.ellipse((cx - r, cy - r, cx + r, cy + r), fill=color)


# ---------------------------------------------------------------- vector icons
def icon_crawler(cx, cy, r=56, color=GREEN):
    circle(cx, cy, r, color)
    d.ellipse((cx - 30, cy - 30, cx + 30, cy + 30), outline='white', width=4)
    d.ellipse((cx - 11, cy - 30, cx + 11, cy + 30), outline='white', width=3)
    d.line((cx - 30, cy, cx + 30, cy), fill='white', width=3)
    d.arc((cx - 30, cy - 15, cx + 30, cy + 15), 200, 340, fill='white', width=3)


def icon_transfer(cx, cy, r=56, color=BLUE):
    circle(cx, cy, r, color)
    d.rounded_rectangle((cx - 32, cy - 10, cx + 32, cy + 30), radius=10, outline='white', width=5)
    d.line((cx, cy + 2, cx, cy - 26), fill='white', width=5)
    d.polygon([(cx, cy - 30), (cx - 11, cy - 14), (cx + 11, cy - 14)], fill='white')


def icon_ozone(cx, cy, r=56, color=BLUE):
    circle(cx, cy, r, color)
    d.ellipse((cx - 36, cy - 36, cx + 36, cy + 36), outline='white', width=5)
    d.ellipse((cx - 22, cy - 22, cx + 22, cy + 22), outline='white', width=4)
    d.ellipse((cx - 10, cy - 10, cx + 10, cy + 10), fill='white')
    for a in (45, 135, 225, 315):
        rr = math.radians(a)
        px, py = cx + 36 * math.cos(rr), cy + 36 * math.sin(rr)
        d.ellipse((px - 6, py - 6, px + 6, py + 6), fill='white')


def icon_iceberg(cx, cy, r=56, color=ICE):
    circle(cx, cy, r, color)
    d.polygon([(cx - 32, cy + 22), (cx - 8, cy - 28), (cx + 8, cy - 13),
               (cx + 20, cy - 24), (cx + 32, cy + 22)], fill='white')
    d.line((cx - 32, cy + 22, cx + 32, cy + 22), fill=color, width=4)


def icon_webui(cx, cy, r=56, color=PINK):
    circle(cx, cy, r, color)
    d.rounded_rectangle((cx - 34, cy - 26, cx + 34, cy + 20), radius=8, outline='white', width=5)
    d.line((cx - 12, cy + 30, cx + 12, cy + 30), fill='white', width=6)
    d.line((cx, cy + 20, cx, cy + 30), fill='white', width=6)
    d.ellipse((cx - 26, cy - 18, cx - 12, cy - 4), fill='white')


def icon_ai(cx, cy, r=56, color=PURPLE):
    circle(cx, cy, r, color)
    d.regular_polygon((cx, cy - 6, 26), 4, 45, fill='white')
    d.regular_polygon((cx + 18, cy + 20, 15), 4, 45, fill='white')
    d.regular_polygon((cx - 18, cy + 20, 13), 4, 45, fill='white')
    d.line((cx + 18, cy + 20, cx + 4, cy + 6), fill=color, width=4)


# ---------------------------------------------------------------- logos (transparent PNG)
def load_logo(name, target_h):
    im = Image.open(ROOT / name).convert('RGBA')
    ratio = target_h / im.height
    return im.resize((max(1, int(im.width * ratio)), target_h), Image.LANCZOS)


LOGO_AIRFLOW = load_logo('lg_airflow.png', 96)
LOGO_SPARK = load_logo('lg_spark.png', 96)
LOGO_POSTGRES = load_logo('lg_postgres.png', 88)


def paste_logo(cx, cy, logo, target_h):
    if logo.height != target_h:
        ratio = target_h / logo.height
        logo = logo.resize((max(1, int(logo.width * ratio)), target_h), Image.LANCZOS)
    img.paste(logo, (cx - logo.width // 2, cy - logo.height // 2), logo)


# ---------------------------------------------------------------- arrows + pills
def arrow(points, color=ARROW, width=5, dashed=False):
    for i, ((x1, y1), (x2, y2)) in enumerate(zip(points[:-1], points[1:])):
        if not dashed:
            d.line((x1, y1, x2, y2), fill=color, width=width, joint='curve')
        else:
            L = math.hypot(x2 - x1, y2 - y1)
            n = max(2, int(L // 28))
            for k in range(n):
                if k % 2:
                    continue
                xx1 = x1 + (x2 - x1) * k / n
                yy1 = y1 + (y2 - y1) * k / n
                xx2 = x1 + (x2 - x1) * (k + 1) / n
                yy2 = y1 + (y2 - y1) * (k + 1) / n
                d.line((xx1, yy1, xx2, yy2), fill=color, width=width)
    (x1, y1), (x2, y2) = points[-2], points[-1]
    a = math.atan2(y2 - y1, x2 - x1)
    L = 18
    d.polygon([(x2, y2),
               (x2 - L * math.cos(a - 0.42), y2 - L * math.sin(a - 0.42)),
               (x2 - L * math.cos(a + 0.42), y2 - L * math.sin(a + 0.42))], fill=color)


def pill(cx, cy, text):
    bb = d.textbbox((0, 0), text, font=f_pill)
    w = bb[2] - bb[0] + 24
    h = bb[3] - bb[1] + 12
    d.rounded_rectangle((cx - w // 2, cy - h // 2, cx + w // 2, cy + h // 2),
                        radius=h // 2, fill='white', outline='#d1d5db', width=2)
    d.text((cx - w // 2 + 12, cy - h // 2 + 5), text, font=f_pill, fill='#334155')


def group(box, title, color):
    x1, y1, x2, y2 = box
    d.rounded_rectangle(box, radius=20, fill='#ffffff', outline=color, width=3)
    bb = d.textbbox((0, 0), title, font=f_label)
    d.rounded_rectangle((x1 + 24, y1 - 24, x1 + bb[2] - bb[0] + 60, y1 + 24),
                        radius=14, fill=color)
    d.text((x1 + 44, y1 - 19), title, font=f_pill, fill='white')


def card(box, title, color):
    x1, y1, x2, y2 = box
    d.rounded_rectangle(box, radius=16, fill='white', outline=LINE, width=3)
    if title:
        bb = d.textbbox((0, 0), title, font=f_label)
        d.rounded_rectangle((x1 + 18, y1 - 17, x1 + bb[2] - bb[0] + 44, y1 + 17),
                            radius=10, fill=color)
        d.text((x1 + 32, y1 - 14), title, font=f_pill, fill='white')


# ---------------------------------------------------------------- header
d.text((48, 34), 'Lakehouse Pipeline — Production Architecture', font=f_title, fill=INK)
d.text((48, 96), '1 máy Lenovo · Airflow orchestration · Spark local[2] + O3FS  →  NeonDB  →  WebUI & AI Recommendation',
       font=f_sub, fill=MUTED)
d.rounded_rectangle((2060, 44, 2310, 92), radius=12, fill='#fef3c7', outline='#f59e0b', width=2)
center(2185, 60, 'PRODUCTION', f_pill, '#92400e')

# ================================================================
# LEFT — Windows Laptop
# ================================================================
group((40, 210, 780, 1090), 'Lenovo (1 machine)', SLATE)

card((80, 270, 740, 410), 'Orchestration', VIOLET)
paste_logo(215, 350, LOGO_AIRFLOW, 78)
d.text((360, 320), 'Apache Airflow', font=f_label, fill=INK)
d.text((360, 362), 'crawler · transfer · silver/gold DAGs · on Lenovo', font=f_pill, fill=MUTED)

card((80, 460, 740, 780), 'Website Crawlers', GREEN)
icon_crawler(215, 600, r=54, color=GREEN)
d.text((330, 545), '6 marketplace Việt Nam', font=f_label, fill=INK)
for i, m in enumerate(['CellphoneS', 'FPT Shop', 'Phong Vũ', 'Hoàng Hà', 'Phúc Anh', 'Thuận Computer']):
    col, row = i % 2, i // 2
    d.text((330 + col * 170, 595 + row * 38), '• ' + m, font=f_pill, fill=MUTED)

card((80, 830, 740, 990), 'Upload / Transfer', BLUE)
icon_transfer(215, 910, r=54, color=BLUE)
d.text((330, 880), 'transfer → Ozone S3G', font=f_label, fill=INK)
d.text((330, 920), 'JSONL + manifest v2 + _SUCCESS', font=f_pill, fill=MUTED)

# in-group flow
arrow([(410, 410), (410, 460)])
arrow([(410, 780), (410, 830)])
pill(410, 435, 'schedulers')
pill(410, 805, 'emit JSONL')

# ================================================================
# CENTER — Data Lakehouse
# ================================================================
group((820, 210, 1620, 1090), 'DATA LAKEHOUSE', BLUE)

card((860, 280, 1250, 560), 'Ozone Object Storage', BLUE)
icon_ozone(1055, 360, r=50, color=BLUE)
center(1055, 424, 'Apache Ozone (S3G :9878)', f_pill, INK)
d.rounded_rectangle((890, 470, 1040, 520), radius=10, fill='#e8f1ff', outline=BLUE, width=2)
center(965, 482, 'Bronze', f_pill, BLUE)
d.rounded_rectangle((1070, 470, 1220, 520), radius=10, fill='#e8f1ff', outline=BLUE, width=2)
center(1145, 482, 'Silver', f_pill, BLUE)
arrow([(1040, 495), (1070, 495)], width=4)

card((1290, 280, 1580, 560), 'Gold', ORANGE)
icon_iceberg(1435, 360, r=50, color=ICE)
center(1435, 424, 'Apache Iceberg', f_pill, INK)
center(1435, 452, '9 datasets · pinned', f_pill, MUTED)

card((860, 640, 1580, 1020), 'Transform — Spark local[2] + O3FS', ORANGE)
paste_logo(1000, 780, LOGO_SPARK, 92)
center(1000, 842, 'Apache Spark 3.5', f_pill, INK)
center(1000, 868, 'local[2] · O3FS · Hadoop 3.4', f_pill, MUTED)
arrow([(1130, 780), (1210, 780)], width=5)
icon_iceberg(1290, 780, r=50, color=ICE)
center(1290, 842, 'Iceberg', f_pill, INK)
center(1290, 868, 'atomic snapshots', f_pill, MUTED)
arrow([(1370, 780), (1450, 780)], width=5)
paste_logo(1500, 775, LOGO_AIRFLOW, 68)
center(1500, 838, 'Airflow DAGs', f_pill, INK)
center(1500, 864, 'silver_v2 · gold_v1', f_pill, MUTED)
# internal: Ozone bronze -> transform
arrow([(1055, 560), (1055, 700), (1000, 700)], width=4, color=BLUE)
pill(1080, 630, 'read Bronze')
# transform -> gold
arrow([(1435, 640), (1435, 560)], width=4, color=ORANGE)
pill(1435, 600, 'publish')

# ================================================================
# RIGHT — Consumption
# ================================================================
group((1660, 210, 2360, 1090), 'CONSUMPTION', PURPLE)

card((1700, 280, 2050, 540), 'Serving DB', TEAL)
paste_logo(1875, 360, LOGO_POSTGRES, 76)
center(1875, 424, 'NeonDB (serverless Postgres)', f_pill, INK)
center(1875, 452, 'role gold_sync · catalog tables', f_pill, MUTED)

card((2090, 280, 2320, 540), 'Web UI', PINK)
icon_webui(2205, 360, r=50, color=PINK)
center(2205, 424, 'catalog · search', f_pill, INK)
center(2205, 452, 'price · stock display', f_pill, MUTED)

card((1700, 620, 2320, 880), 'AI Recommendation', PURPLE)
icon_ai(1830, 730, r=52, color=PURPLE)
d.text((1920, 700), 'embeddings (pgvector)', font=f_label, fill=INK)
d.text((1920, 745), '• RAG semantic retrieval', font=f_pill, fill=MUTED)
d.text((1920, 778), '• similar products · ranking', font=f_pill, fill=MUTED)

# consumption flow
arrow([(2050, 410), (2090, 410)], width=5)
pill(2070, 380, 'serve')
arrow([(1875, 540), (1875, 620)], width=5, color=PURPLE)
pill(1875, 580, 'embed / RAG')

# ================================================================
# cross-group arrows
# ================================================================
# crawler -> ozone bronze
arrow([(740, 500), (860, 495)])
pill(800, 462, 'crawl → JSONL')
# gold -> neon sync
arrow([(1580, 410), (1700, 410)])
pill(1640, 372, 'sync_gold_to_neon')

# ================================================================
# notes + legend
# ================================================================
d.rounded_rectangle((40, 1150, 1200, 1300), radius=16, fill='#fffbeb', outline='#f59e0b', width=2)
d.text((68, 1170), 'GHI CHÚ', font=f_label, fill='#92400e')
notes = [
    '• Gold publish kích hoạt task sync_gold_to_neon (Airflow DAG gold_v1) → 4 bảng catalog vào NeonDB.',
    '• WebUI + AI recommendation đọc chung NeonDB (pgvector embeddings phục vụ RAG).',
    '• Supabase và dbt KHÔNG còn trong production path (dbt chỉ là demo/docs).',
]
y = 1210
for n in notes:
    d.text((68, y), n, font=f_note, fill='#78350f')
    y += 30

d.rounded_rectangle((1240, 1150, 2360, 1300), radius=16, fill='white', outline=LINE, width=2)
d.text((1268, 1170), 'LUỒNG DỮ LIỆU', font=f_label, fill=INK)
arrow([(1268, 1240), (1390, 1240)])
d.text((1410, 1226), 'data flow (solid)', font=f_note, fill=MUTED)
arrow([(1268, 1278), (1390, 1278)], color=DASHC, dashed=True)
d.text((1410, 1264), 'orchestration / trigger (dashed)', font=f_note, fill=MUTED)
d.text((1720, 1230), 'Nguồn: README · airflow/dags/gold_v1.py · NEON_SYNC_JOB_DE_SPEC.md',
       font=f_pill, fill='#94a3b8')

out = ROOT / 'lakehouse_architecture.png'
img.save(out, 'PNG', optimize=True)
print(out)
