"""
Paired Warsaw maps for the MJN post: accessibility (teal -> pale yellow) and inaccessibility (reds).

Both read the same building table, D:/QGIS/mjn_vibecoding/data/inaccessible/buildings_classified.gpkg
(5-min walk, railways / main roads crossable only at openings, 06-22 h, M2 stations under construction
counted as open), so they cannot disagree about a building. Read-only use of mjn_vibecoding.

Glow: accessibility = bloom of the best served buildings; inaccessibility = residential floor area of
poorly served homes around each point (floor area ratio, Gaussian GLOW_SIGMA_M), so dense estates
stand out and single towers don't.

Counting: max_trips sums, per line, its busiest stop in reach. Bus / tram stops are per direction (one
direction counted), metro platforms are one stop for both (both counted).

Usage: python make_maps.py [--area bemowo_wola|city] [--dpi 150]
Writes <area>_accessibility.png, <area>_inaccessibility.png, <area>_pair.png next to this file.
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
from shapely.geometry import box

import mapstyle as ms

OUT = Path(__file__).resolve().parent
DATE = 'środa 7.10.2026'
AREAS = {  # xmin, xmax, ymin, ymax (EPSG:2180), page width in, title
    'bemowo_wola': ((627900, 635900, 483700, 490900), 12, 'Bemowo i Wola'),
    'city': (ms.VIEW, 24, 'Warszawa'),
}
HOURS = 16  # 06-22
# upper bound in departures / h, colour, label
ACCESS = [(6, '#1f5266', 'poniżej 6'), (15, '#1f7a80', '6–15'), (30, '#2ba283', '15–30'),
          (60, '#63c67b', '30–60'), (120, '#b9e27e', '60–120'), (np.inf, '#fcf8b8', '120 i więcej')]
NO_STOP = '#3b3b44'
BAD = {'weak': ('#8f2636', 'poniżej 6 odjazdów / h'), 'poor': ('#c9323c', 'poniżej 2 odjazdów / h'),
       'none': ('#ff5c4d', 'brak przystanku w 5 min')}
OK_HOME, OTHER = '#363c48', '#25252c'
CELL = 5.0
GLOW_SIGMA_M = 90
N_ESTATES = 6
# Not labelled (still coloured), checked 2027-01-01: Kolejowa = just past 5 min, ~145 departures/h within
# 10 min; Siedmiogrodzka = its only departures are at the tram depot stop 'R-1 Zajezdnia Wola'
SKIP_STREETS = {'Kolejowa', 'Siedmiogrodzka'}
STREET = {'Generała Tadeusza Pełczyńskiego': 'Pełczyńskiego', 'Józefa Sowińskiego': 'Sowińskiego',
          'Edmunda Jana Osmańczyka': 'Osmańczyka', 'Ludwika Rydygiera': 'Rydygiera'}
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
    head, foot = 1.15 * k, 1.95 * k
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


def finish(ax, ctx, win, k, station_labels):
    c = lambda g: ms.clip(g, win)
    c(ctx['metro_line']).plot(ax=ax, color='white', lw=1.1 * k, alpha=0.55, zorder=6)
    pm = ctx['planned'][ctx['planned']['mode'] == 'metro']
    st = ctx['metro']
    b = st[st['stop_name'] == 'Bemowo'].geometry.iloc[0]
    ax.plot([b.x, *pm.geometry.x], [b.y, *pm.geometry.y], color='white', lw=1.1 * k, alpha=0.55,
            ls=(0, (3, 2)), zorder=6)
    for g, face, col in [(c(st), 'white', 'stop_name'), (c(pm), ms.BG, 'name')]:
        ax.scatter(g.geometry.x, g.geometry.y, s=26 * k, color=face, edgecolor='white' if face != 'white'
                   else ms.BG, lw=1.2 * k, zorder=8)
        if station_labels:
            for _, r in g.iterrows():
                ax.annotate(r[col], (r.geometry.x, r.geometry.y), xytext=(0, 6), ha='center',
                            textcoords='offset points', color='white', fontsize=8 * k, family=ms.FONT,
                            zorder=9, path_effects=stroke(), annotation_clip=True)
    if station_labels:
        frame = box(win[0], win[2], win[1], win[3]).buffer(-250)
        for _, r in ctx['districts'].iterrows():
            part = r.geometry.intersection(frame)
            if part.area > 2e6:
                p = part.representative_point()
                ax.text(p.x, p.y, r['NAZWA'].upper(), color=ms.FG2, alpha=0.8, fontsize=12 * k,
                        family=ms.FONT, ha='center', va='center', zorder=9, path_effects=stroke(3))
    else:
        ms.draw_districts(ax, ctx, fontsize=11 * k)
    ms.draw_city_limits(ax, ctx, scale=1.4 * k, win=None)
    x0, y0 = win[1] - 0.03 * (win[1] - win[0]), win[2] + 0.025 * (win[3] - win[2])
    km = 1000 if station_labels else 3000
    ax.plot([x0 - km, x0], [y0, y0], color='white', lw=2.5 * k, zorder=10, solid_capstyle='butt')
    ax.text(x0 - km / 2, y0 + 0.008 * (win[3] - win[2]), f'{km // 1000} km', color='white', ha='center',
            fontsize=9 * k, family=ms.FONT, zorder=10, path_effects=stroke())
    ax.set_xlim(win[0], win[1]); ax.set_ylim(win[2], win[3]); ax.set_axis_off()


def legend(fig, handles, title, k, H, foot, ncol, x=0.02):
    leg = fig.legend(handles=handles, loc='upper left', bbox_to_anchor=(x, (foot - 0.06 * k) / H), ncol=ncol,
                     frameon=False, title=title, prop={'family': ms.FONT, 'size': 11 * k}, labelcolor=ms.FG,
                     handlelength=1.5, columnspacing=1.6, alignment='left')
    leg.get_title().set(color=ms.FG2, family=ms.FONT, fontsize=11 * k)


NOTE = ('Liczba odjazdów: suma po liniach w zasięgu 5 minut pieszo; autobusy i tramwaje w jednym kierunku, metro w obu. '
        'Tory i główne ulice można przekroczyć tylko na przejściach.\n'
        'Budowane stacje M2 (Lazurowa, Chrzanów, Karolin) liczone jak otwarte, bez zmian tras autobusów. '
        'Poza Warszawą bez oceny.\n' + ms.DATA_CREDIT + '. Oprac. Jacek Gęborys')


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--area', choices=AREAS, default='bemowo_wola')
    ap.add_argument('--dpi', type=int, default=150)
    a = ap.parse_args()
    win, width, name = AREAS[a.area]
    local = a.area != 'city'
    b = gpd.read_file(MJN / 'data/inaccessible/buildings_classified.gpkg', bbox=(win[0], win[2], win[1], win[3]))
    b = b[~b['minor'].astype(bool)]
    waw, out = b[b['in_waw'].astype(bool)], b[~b['in_waw'].astype(bool)]
    ctx = ms.load_context((win[0], win[2], win[1], win[3]))
    saved = []

    def save(fig, kind):
        p = OUT / f'{a.area}_{kind}.png'
        fig.savefig(p, dpi=a.dpi, facecolor=ms.BG); plt.close(fig); saved.append(p); print('Saved', p)

    # --- accessibility -----------------------------------------------------------------------------
    sub = f'Odjazdy komunikacji miejskiej i kolei w zasięgu 5 minut pieszo, na godzinę, 6–22, {DATE}'
    fig, ax, T, k, H, foot = page(ctx, win, width, f'{name}: dostęp do komunikacji', sub, NOTE)
    per_h = waw['max_trips'] / HOURS
    idx = np.digitize(per_h, [c[0] for c in ACCESS])
    groups = [(waw[idx == i], ACCESS[i][1], np.full((idx == i).sum(), w)) for i, w in [(3, .35), (4, .8), (5, 1.3)]]
    glow(ax, groups, win, 45, ref=0.5, power=0.9, top=0.5)
    out.plot(ax=ax, color=OTHER, lw=0, zorder=4)
    waw[waw['max_trips'] <= 0].plot(ax=ax, color=NO_STOP, lw=0, zorder=4)
    for i, (_, col, _) in enumerate(ACCESS):
        g = waw[(idx == i) & (waw['max_trips'] > 0)]
        if len(g):
            g.plot(ax=ax, color=col, lw=0, zorder=5)
    finish(ax, ctx, win, k, local)
    legend(fig, [Patch(color=NO_STOP, label='brak przystanku')] + [Patch(color=c, label=l) for _, c, l in ACCESS],
           'Odjazdy na godzinę', k, H, foot, 7)
    save(fig, 'accessibility')

    # --- inaccessibility ---------------------------------------------------------------------------
    sub = f'Budynki mieszkalne według liczby odjazdów w zasięgu 5 minut pieszo, 6–22, {DATE}'
    fig, ax, T, k, H, foot = page(ctx, win, width, f'{name}: słaby dostęp do komunikacji', sub, NOTE)
    homes = waw[waw['kind'].isin(['multi', 'house'])]
    groups = [(g := homes[homes['cls'] == c], BAD[c][0], g['levels'].fillna(2).clip(1, 20)) for c in BAD]
    glow(ax, groups, win, GLOW_SIGMA_M, ref=1.3, power=0.9, top=0.6)
    out.plot(ax=ax, color=OTHER, lw=0, zorder=4)
    waw[waw['kind'] == 'other'].plot(ax=ax, color=OTHER, lw=0, zorder=4)
    homes[homes['cls'] == 'ok'].plot(ax=ax, color=OK_HOME, lw=0, zorder=4)
    for c in BAD:
        for kind, alpha in [('house', 0.5), ('multi', 1)]:
            g = homes[(homes['cls'] == c) & (homes['kind'] == kind)]
            if len(g):
                g.plot(ax=ax, color=BAD[c][0], alpha=alpha, lw=0, zorder=5)
    finish(ax, ctx, win, k, local)
    legend(fig, [Patch(color=v[0], label=v[1]) for v in reversed(BAD.values())]
           + [Patch(color=OK_HOME, label='6 i więcej odjazdów / h'), Patch(color=OTHER, label='niemieszkalne')],
           None, k, H, foot, 1)
    es = gpd.read_file(MJN / 'data/inaccessible/estates.gpkg')
    inside = es.within(box(win[0], win[2], win[1], win[3])) & es['district'].isin(['Bemowo', 'Wola'] if local else
                                                                                  es['district'].unique())
    es = es[inside & ~es['main_street'].isin(SKIP_STREETS)].sort_values('floor_area_m2', ascending=False).head(N_ESTATES)
    T(0.33, foot - 0.13 * k, 'Największe słabo obsłużone osiedla (powierzchnia budynków 5+ pięter, odjazdy na godzinę)'
      .replace('5+ pięter', 'od 5 kondygnacji'), color=ms.FG2, fontsize=11 * k, va='top')
    for n, (_, r) in enumerate(es.iterrows(), 1):
        x0, y0, x1, y1 = r.geometry.bounds
        ax.annotate(str(n), (x1, y1), xytext=(3, 3), textcoords='offset points', color=ms.BG, fontsize=10 * k,
                    family=ms.FONT, fontweight='bold', ha='center', va='center', zorder=11,
                    bbox=dict(boxstyle='circle,pad=0.25', fc='white', ec='none'))
        street = STREET.get(r['main_street'], r['main_street'])
        rate = ('brak przystanku' if r['median_departures'] == 0 else
                f"{r['median_departures'] / HOURS:.1f}/h".replace('.', ','))
        txt = f"{n}  {r['place']}, {street}: {r['floor_area_m2'] / 1000:.0f} tys. m², {rate}"
        T(0.33 + 0.335 * ((n - 1) // 3), foot - (0.40 + 0.235 * ((n - 1) % 3)) * k, txt, color=ms.FG,
          fontsize=9.6 * k, va='top')
        print(txt)
    save(fig, 'inaccessibility')

    im = [Image.open(p).convert('RGB') for p in saved]
    pair = Image.new('RGB', (im[0].width + im[1].width + 30, im[0].height), 'black')
    pair.paste(im[0], (0, 0)); pair.paste(im[1], (im[0].width + 30, 0))
    pair.save(OUT / f'{a.area}_pair.png'); print('Saved', OUT / f'{a.area}_pair.png', pair.size)


if __name__ == '__main__':
    main()
