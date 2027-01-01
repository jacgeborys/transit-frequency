"""
Paired maps of Warsaw for the MJN post, departures within a 10-minute walk (data/ from prepare.py):
  accessibility     all buildings, teal -> pale yellow, bloom at the best served ones
  inaccessibility   homes that have transit in reach but rarely, in reds (brightest = rarest); homes with
                    no stop at all in muted violet, no glow. Glow = floor area of blocks of flats with under
                    6 departures/h nearby (Gaussian), so dense estates stand out. Top estates numbered.

Counting: per line its busiest stop in reach; bus / tram one direction, metro both (one platform stop).

Usage: python prepare.py, then python make_maps.py [--map access|inaccess|pair] [--dpi 150]
(no --map: all three; access and inaccess can run at the same time, pair last)
Writes warsaw_accessibility.png, warsaw_inaccessibility.png, warsaw_pair.png next to this file.
"""
import argparse
import sys
from pathlib import Path

sys.dont_write_bytecode = True
MJN = Path('D:/QGIS/mjn_vibecoding')
sys.path.insert(0, str(MJN / 'scripts'))

import geopandas as gpd
import matplotlib
import numpy as np
matplotlib.use('Agg')
import matplotlib.patheffects as pe
import matplotlib.pyplot as plt
from matplotlib.colors import to_rgb
from matplotlib.patches import Patch
from PIL import Image
from rasterio.features import rasterize
from rasterio.transform import from_origin
from scipy.ndimage import gaussian_filter

import mapstyle as ms

OUT = Path(__file__).resolve().parent
DATE = 'środa 7.10.2026'
WIN, WIDTH = (625900, 655700, 471800, 502600), 24  # whole city; xmin, xmax, ymin, ymax (EPSG:2180); page width in
# upper bound in departures / h, colour, label
ACCESS = [(10, '#1f5266', 'poniżej 10'), (30, '#1f7a80', '10–30'), (60, '#2ba283', '30–60'),
          (120, '#63c67b', '60–120'), (240, '#b9e27e', '120–240'), (np.inf, '#fcf8b8', '240 i więcej')]
NO_STOP = '#3b3b44'
NONE = '#8d78a8'
BAD = [(4, '#ff5c4d', 'poniżej 4 na godzinę'), (6, '#cf3540', '4–6 na godzinę'), (10, '#96304a', '6–10 na godzinę')]
OK_HOME, OTHER = '#363c48', '#25252c'
CELL = 8.0
GLOW_SIGMA_M = 130
N_ESTATES = 12
ms.GREEN, ms.WATER, ms.ROAD = '#18271f', '#1b3148', '#42424c'


def burn(gdf, values, win):
    w, h = int((win[1] - win[0]) / CELL), int((win[3] - win[2]) / CELL)
    if not len(gdf):
        return np.zeros((h, w), 'float32')
    return rasterize(zip(gdf.geometry, np.asarray(values, 'float32')), out_shape=(h, w),
                     transform=from_origin(win[0], win[3], CELL, CELL), dtype='float32')


def glow(ax, groups, win, sigma_m, ref, power, top, zorder=3.5):
    """groups: (gdf, colour, weight per building). Colour = weighted blurred mix, alpha = blurred weight."""
    s = sigma_m / CELL
    acc, tot = 0, 0
    for g, colour, weight in groups:
        f = gaussian_filter(burn(g, weight, win), s)
        acc = acc + f[..., None] * np.array(to_rgb(colour))
        tot = tot + f
    rgb = acc / np.maximum(tot, 1e-6)[..., None]
    a = top * np.clip(tot / ref, 0, 1) ** power
    a[tot < 1e-4] = 0
    ax.imshow(np.dstack([rgb, a]).clip(0, 1), extent=win, origin='upper', zorder=zorder,
              interpolation='bilinear', aspect='auto')


def stroke(w=2.5):
    return [pe.withStroke(linewidth=w, foreground=ms.BG)]


def page(ctx, win, width, title, sub, note, credit_y=0.10):
    """Header strip / map / footer strip, so that text never covers the data."""
    k = width / 12
    head, foot = 1.15 * k, 2.1 * k
    mh = width * (win[3] - win[2]) / (win[1] - win[0])
    H = head + mh + foot
    fig = plt.figure(figsize=(width, H), facecolor=ms.BG)
    ax = fig.add_axes([0, foot / H, 1, mh / H], facecolor=ms.BG)
    T = lambda x, y, s, **kw: fig.text(x, y / H, s, family=ms.FONT, **kw)
    T(0.025, H - 0.18 * k, title, color=ms.FG, fontsize=25 * k, va='top', fontweight='bold')
    T(0.025, H - 0.70 * k, sub, color=ms.FG2, fontsize=12.5 * k, va='top')
    T(0.025, credit_y * k, note, color='#8a8a94', fontsize=7.8 * k, va='bottom', linespacing=1.4)
    ms.draw_base(ax, ctx, scale=1.6 * k if width < 20 else 1.2, win=win)
    return fig, ax, T, k, H, foot


def finish(ax, ctx, win, k):
    line = ctx['metro_line']
    line[line['service'].isna()].plot(ax=ax, color='white', lw=0.8 * k, alpha=0.55, zorder=6)
    pm = ctx['planned'][ctx['planned']['mode'] == 'metro']
    st = ctx['metro']
    b = st[st['stop_name'] == 'Bemowo'].geometry.iloc[0]
    ax.plot([b.x, *pm.geometry.x], [b.y, *pm.geometry.y], color='white', lw=0.8 * k, alpha=0.55,
            ls=(0, (3, 2)), zorder=6)
    ax.scatter(st.geometry.x, st.geometry.y, s=16 * k, color='white', edgecolor=ms.BG, lw=0.8 * k, zorder=8)
    ax.scatter(pm.geometry.x, pm.geometry.y, s=16 * k, color=ms.BG, edgecolor='white', lw=1.0 * k, zorder=8)
    ms.draw_districts(ax, ctx, fontsize=8.5 * k)
    ms.draw_city_limits(ax, ctx, scale=1.2 * k)
    x0, y0 = win[1] - 0.03 * (win[1] - win[0]), win[2] + 0.02 * (win[3] - win[2])
    ax.plot([x0 - 3000, x0], [y0, y0], color='white', lw=2.5 * k, zorder=10, solid_capstyle='butt')
    ax.text(x0 - 1500, y0 + 0.007 * (win[3] - win[2]), '3 km', color='white', ha='center',
            fontsize=9 * k, family=ms.FONT, zorder=10, path_effects=stroke())
    ax.set_xlim(win[0], win[1]); ax.set_ylim(win[2], win[3]); ax.set_axis_off()


def legend(fig, handles, title, k, H, foot, ncol, x=0.02):
    leg = fig.legend(handles=handles, loc='upper left', bbox_to_anchor=(x, (foot - 0.06 * k) / H), ncol=ncol,
                     frameon=False, title=title, prop={'family': ms.FONT, 'size': 10 * k}, labelcolor=ms.FG,
                     handlelength=1.5, labelspacing=0.35, columnspacing=1.6, alignment='left')
    leg.get_title().set(color=ms.FG2, family=ms.FONT, fontsize=11 * k)


NOTE = ('Liczba odjazdów: suma po liniach w zasięgu 10 minut pieszo; autobusy i tramwaje w jednym kierunku, metro w obu. '
        'Tory i główne ulice można przekroczyć tylko na przejściach.\n'
        'Budowane stacje M2 (Lazurowa, Chrzanów, Karolin) liczone jak otwarte, bez zmian tras autobusów. '
        'Osiedla zamknięte: z przejściem przez bramy. Poza Warszawą bez oceny.\n' + ms.DATA_CREDIT + '. Oprac. Jacek Gęborys')


def load():
    b = gpd.read_file(OUT / 'data/buildings_10min.gpkg')
    w = b['in_waw'].astype(bool) & ~b['unsure'].astype(bool)  # doubtful homes: grey, like outside the city
    return b[w], b[~w], ms.load_context((WIN[0], WIN[2], WIN[1], WIN[3]))


def save(fig, kind, dpi):
    p = OUT / f'warsaw_{kind}.png'
    fig.savefig(p, dpi=dpi, facecolor=ms.BG)
    plt.close(fig)
    print('Saved', p, flush=True)


def access(dpi):
    waw, out, ctx = load()
    sub = f'Odjazdy komunikacji miejskiej i kolei w zasięgu 10 minut pieszo, na godzinę, 6–22, {DATE}'
    fig, ax, T, k, H, foot = page(ctx, WIN, WIDTH, 'Warszawa: dostęp do komunikacji', sub, NOTE)
    idx = np.digitize(waw['per_h'], [c[0] for c in ACCESS])
    glow(ax, [(waw[idx == i], ACCESS[i][1], np.full((idx == i).sum(), w)) for i, w in [(3, .2), (4, .8), (5, 1.4)]],
         WIN, 70, ref=0.5, power=0.9, top=0.45)
    out.plot(ax=ax, color=OTHER, lw=0, zorder=4)
    waw[waw['per_h'] <= 0].plot(ax=ax, color=NO_STOP, lw=0, zorder=4)
    for i, (_, col, _) in enumerate(ACCESS):
        waw[(idx == i) & (waw['per_h'] > 0)].plot(ax=ax, color=col, lw=0, zorder=5)
    finish(ax, ctx, WIN, k)
    legend(fig, [Patch(color=OTHER, label='bez oceny'), Patch(color=NO_STOP, label='brak przystanku')] + [Patch(color=c, label=l) for _, c, l in ACCESS],
           'Odjazdy na godzinę', k, H, foot, 8)
    save(fig, 'accessibility', dpi)


def line_text(lines):
    """Lines reaching the estate's biggest block; rail ids are long, so only bus / tram numbers."""
    names = [x.split(':')[0] for x in str(lines or '').split()]
    names = [n for n in names if len(n) <= 3]
    return '' if not names else (', linia ' if len(names) == 1 else ', linie ') + ', '.join(names[:4])


def inaccess(dpi):
    waw, out, ctx = load()
    sub = f'Budynki mieszkalne, z których rzadko coś odjeżdża w zasięgu 10 minut pieszo, 6–22, {DATE}'
    fig, ax, T, k, H, foot = page(ctx, WIN, WIDTH, 'Warszawa: przystanek jest, ale kursów mało', sub, NOTE)
    homes = waw[waw['kind'].isin(['multi', 'house'])]
    idx = np.digitize(homes['per_h'], [c[0] for c in BAD])
    some, multi = homes['per_h'] > 0, homes['kind'] == 'multi'
    gl = [(g := homes[(idx == i) & some & multi], BAD[i][1], g['levels'].fillna(2).clip(1, 20)) for i in (0, 1)]
    glow(ax, gl, WIN, GLOW_SIGMA_M, ref=0.5, power=0.75, top=0.75)
    out.plot(ax=ax, color=OTHER, lw=0, zorder=4)
    waw[waw['kind'] == 'other'].plot(ax=ax, color=OTHER, lw=0, zorder=4)
    homes[idx == len(BAD)].plot(ax=ax, color=OK_HOME, lw=0, zorder=4)
    for m, alpha in [(~multi, 0.5), (multi, 1)]:
        homes[~some & m].plot(ax=ax, color=NONE, alpha=alpha, lw=0, zorder=5)
        for i in (2, 1, 0):
            homes[(idx == i) & some & m].plot(ax=ax, color=BAD[i][1], alpha=alpha, lw=0, zorder=5)
    finish(ax, ctx, WIN, k)
    legend(fig, [Patch(color=c, label=l) for _, c, l in BAD]
           + [Patch(color=NONE, label='brak przystanku w 10 min'), Patch(color=OK_HOME, label='10 i więcej na godzinę'),
              Patch(color=OTHER, label='niemieszkalne / bez oceny')], None, k, H, foot, 1)
    es = gpd.read_file(OUT / 'data/estates_rare.gpkg')
    es = es[(es['type'] == 'rare') & ~es['street'].isin(SKIP_STREETS)].sort_values('floor_m2', ascending=False).head(N_ESTATES)
    T(0.27, foot - 0.13 * k, 'Największe osiedla bloków z mniej niż 6 odjazdami na godzinę (wg powierzchni budynków)',
      color=ms.FG2, fontsize=10.5 * k, va='top')
    for n, (_, r) in enumerate(es.iterrows(), 1):
        ax.annotate(str(n), (r.geometry.bounds[2], r.geometry.bounds[3]), xytext=(2 * k, 2 * k),
                    textcoords='offset points', color=ms.BG, fontsize=7.5 * k, family=ms.FONT, ha='center',
                    va='center', zorder=11, bbox=dict(boxstyle='circle,pad=0.25', fc='white', ec='none'))
        rate = f"{r['per_h']:.1f}/h".replace('.', ',')
        txt = f"{n}  {r['place']}, {' '.join(r['street'].split()[-1:]) if r['street'] in SHORT else r['street']}: {rate}{line_text(r['lines'])}"
        T(0.27 + 0.36 * ((n - 1) // 6), foot - (0.38 + 0.185 * ((n - 1) % 6)) * k, txt, color=ms.FG,
          fontsize=8.8 * k, va='top')
        print(txt)
    save(fig, 'inaccessibility', dpi)


# Coloured but not labelled: a stop with ~380 departures/day is just past its 10-min limit
SKIP_STREETS = {'Przerwana'}
SHORT = {'Edmunda Jana Osmańczyka', 'Henryka I Brodatego', 'Jana Heweliusza'}


def pair():
    im = [Image.open(OUT / f'warsaw_{n}.png').convert('RGB') for n in ('accessibility', 'inaccessibility')]
    p = Image.new('RGB', (im[0].width + im[1].width + 60, im[0].height), 'black')
    p.paste(im[0], (0, 0)); p.paste(im[1], (im[0].width + 60, 0))
    p.save(OUT / 'warsaw_pair.png'); print('Saved', OUT / 'warsaw_pair.png', p.size)


if __name__ == '__main__':
    ap = argparse.ArgumentParser()
    ap.add_argument('--map', choices=['access', 'inaccess', 'pair'])
    ap.add_argument('--dpi', type=int, default=150)
    a = ap.parse_args()
    if a.map in (None, 'access'):
        access(a.dpi)
    if a.map in (None, 'inaccess'):
        inaccess(a.dpi)
    if a.map in (None, 'pair'):
        pair()
