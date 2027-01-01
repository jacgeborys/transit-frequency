"""
Data for make_maps.py: departures within a 10-minute walk for every Warsaw building, and the estates
that do have transit in reach but rarely (under RARE departures an hour, all lines together).

In (read-only): OSM buildings; mjn_vibecoding 03 (building kinds, BDOT10k floors, recovered 5-min values);
TransitFrequency 10-min major-barriers run of 7.10.2026 (buildings / isochrones_gates*_mb_10min.gpkg);
data/m2ext_10min (10-min walk areas of the M2 stations under construction, engine 03 --minutes 10).
Out: data/buildings_10min.gpkg, data/estates_rare.gpkg|csv

per_h = departures 06-22 / 16: per line its busiest stop in reach (bus / tram: one direction, metro: both).
10-min value = max(10-min run, 5-min run): the 5-min run is newer and a 10-min walk contains a 5-min one.
"""
import importlib.util
import sys
from pathlib import Path

import geopandas as gpd
import numpy as np
import pandas as pd

HERE = Path(__file__).resolve().parent
MJN = Path('D:/QGIS/mjn_vibecoding/data')
RUN = HERE.parent / '_data/warsaw/2026_10_04'
M2 = HERE / 'data/m2ext_10min'
BDOT = Path('D:/QGIS/bdot_basemap/Warszawa/PL.PZGiK.330.BDOT10k.1465__OT_ADJA_A.gpkg')
OSM = Path('D:/QGIS/osm_basemap/warsaw')
sys.dont_write_bytecode = True
sys.path.insert(0, str(MJN.parent / 'scripts'))
_spec = importlib.util.spec_from_file_location('m03', MJN.parent / 'scripts/03_inaccessible_buildings.py')
m03 = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(m03)
CRS, HOURS, M2_TRIPS = 'EPSG:2180', 16, 488
RARE, RECHECK, GAP_M, MIN_BUILDINGS, NEAR_M, BUSY = 6, 10, 60, 3, 300, 160


def points(g):
    return gpd.GeoDataFrame(geometry=g.representative_point(), index=g.index, crs=CRS)


def main():
    # Kinds and floors as in mjn_vibecoding 03 (its own table stops at the old map frame, 84 % of the city)
    city = m03.ms.city_polygon()
    b = gpd.read_file(OSM / 'buildings.gpkg', columns=['osm_id', 'building', 'building_levels', 'addr_street']).to_crs(CRS)
    fun, lev = m03.bdot_attributes(b)
    b['levels'] = pd.to_numeric(b['building_levels'], errors='coerce').fillna(lev)
    b = b[~(b['building'].isin(m03.MINOR) | b['building'].isna() | (b.area < 40)
            | b['addr_street'].isin(m03.EXCLUDE_STREETS))]
    untyped = b['building'] == 'yes'
    fun = fun.reindex(b.index)
    b['kind'] = np.select([b['building'].isin(m03.MULTI) | (untyped & (fun == 'budynek wielorodzinny')),
                           b['building'].isin(m03.HOUSE) | (untyped & (fun == 'budynek jednorodzinny'))],
                          ['multi', 'house'], 'other')
    b = b.reset_index(drop=True)
    b['in_waw'] = m03.ms.in_city(b, city)
    val = lambda t: b['osm_id'].map(t.groupby('osm_id')['max_trips'].max()).fillna(0)
    run = lambda f: gpd.read_file(RUN / f, ignore_geometry=True, columns=['osm_id', 'max_trips'])
    t10 = val(run('buildings_gates_mb_10min.gpkg'))
    t5 = np.maximum(val(run('buildings_gates_mb.gpkg')), val(pd.read_csv(MJN / 'inaccessible/recovered_values.csv')))
    trips = np.maximum(t10, t5)
    reach = np.zeros(len(b), bool)
    for f in ['isochrones_gates_mb_10min.gpkg', 'isochrones_gates_residents_mb_10min.gpkg']:
        iso = gpd.read_file(M2 / f).to_crs(CRS)
        reach[gpd.sjoin(b[['geometry']], iso[['geometry']], predicate='intersects').index.unique()] = True
    # buildings that already reach M2 (Bemowo) would count the same line twice
    old = gpd.read_file(RUN / 'isochrones_gates_mb_10min.gpkg').to_crs(CRS)
    m2_old = old[old['route_ids'].astype(str).str.split(',').apply(lambda r: 'M2' in r)]
    has = np.zeros(len(b), bool)
    has[gpd.sjoin(b[['geometry']], m2_old[['geometry']], predicate='intersects').index.unique()] = True
    b['m2_new'] = reach & ~has
    b['per_h'] = (trips + M2_TRIPS * b['m2_new']) / HOURS
    # Homes under RECHECK/h: recount from the residents' walk areas (own gates and private paths open, a
    # superset of the public ones) without depot stops (R-*, nobody boards there). The run takes the
    # public value whenever the public area touches the building, too low for gated estates.
    res = gpd.read_file(RUN / 'isochrones_gates_residents_mb_10min.gpkg').to_crs(CRS)
    res = res[~res['stop_id'].astype(str).str.startswith('R-')].reset_index(drop=True)
    low = b.index[b['in_waw'] & b['kind'].isin(['multi', 'house']) & (b['per_h'] < RECHECK)]
    j = gpd.sjoin(b.loc[low, ['geometry']], res[['geometry']], predicate='intersects')['index_right']
    routes = [(i, *q.rsplit(':', 1)) for i, s in res['route_trip_counts'].items() for q in str(s).split(',')]
    routes = pd.DataFrame(routes, columns=['index_right', 'route', 'n']).astype({'n': int})
    best = j.rename_axis('bld').reset_index().merge(routes, on='index_right').groupby(['bld', 'route'])['n'].max()
    new = best.groupby('bld').sum().reindex(low, fill_value=0) / HOURS + M2_TRIPS / HOURS * b.loc[low, 'm2_new']
    was = b.loc[low, 'per_h']
    f = b.loc[low, 'kind'] == 'multi'
    print(f'Recheck: blocks 0<x<{RARE}/h {((was > 0) & (was < RARE) & f).sum()} -> {((new > 0) & (new < RARE) & f).sum()}, '
          f'none {((was == 0) & f).sum()} -> {((new == 0) & f).sum()}')
    b.loc[low, 'per_h'] = new
    # Doubtful: nothing in reach although a stop is < NEAR_M away in a straight line, or rare service although
    # a busy one is. Mostly courtyards / paths missing in OSM; drawn grey, not counted.
    s = pd.read_csv(RUN / 'stops_trip_count.csv')
    s = s[~s['stop_id'].astype(str).str.startswith('R-') & (s['trip_count'] > 0)]
    s = gpd.GeoDataFrame(s, geometry=gpd.points_from_xy(s.stop_lon, s.stop_lat), crs=4326).to_crs(CRS)
    b['unsure'] = False
    lowb = b.loc[low]
    for sel, st in [(lowb['per_h'] == 0, s), (lowb['per_h'] < RARE, s[s['trip_count'] >= BUSY])]:
        ix = lowb.index[sel]
        hit = gpd.sjoin(b.loc[ix, ['geometry']], gpd.GeoDataFrame(geometry=st.buffer(NEAR_M), crs=CRS), predicate='intersects')
        b.loc[hit.index.unique(), 'unsure'] = True
    print('Doubtful, not rated:', b[b['unsure']].groupby('kind').size().to_dict())
    b['floor_m2'] = b.area * b['levels'].fillna(2)
    b = b[['osm_id', 'kind', 'levels', 'in_waw', 'm2_new', 'per_h', 'unsure', 'floor_m2', 'addr_street', 'geometry']]
    b.to_file(HERE / 'data/buildings_10min.gpkg', driver='GPKG')
    h = b[b['in_waw'] & ~b['unsure'] & b['kind'].isin(['multi', 'house'])]
    cls = pd.cut(h['per_h'], [-1, 0, 4, 6, 10, 1e4], right=True, labels=['none', '<=4', '<=6', '<=10', 'ok'])
    print(h.groupby(['kind', cls], observed=False)['floor_m2'].agg(['size', lambda s: round(s.sum() / 1e3)]).to_string())
    print('M2 under construction newly in reach:', int((b['m2_new'] & b['in_waw']).sum()))

    msi = gpd.read_file(MJN / 'msi_areas.gpkg')[['name', 'geometry']]
    dz = gpd.read_file(BDOT)
    dz = dz[dz['RODZAJ'] == 'dzielnica lub delegatura'][['NAZWA', 'geometry']].to_crs(CRS)
    flats = h[h['kind'] == 'multi']
    rows = []
    for label, sel in [('rare', flats[(flats['per_h'] > 0) & (flats['per_h'] < RARE)]), ('none', flats[flats['per_h'] == 0])]:
        merged = gpd.GeoDataFrame(geometry=[sel.buffer(GAP_M / 2).union_all()], crs=CRS).explode(ignore_index=True)
        grp = gpd.sjoin(points(sel), merged, predicate='within')['index_right']
        for _, ix in grp.groupby(grp).groups.items():
            g = sel.loc[ix]
            if len(g) < MIN_BUILDINGS:
                continue
            p = points(g)
            name = lambda lay, c: gpd.sjoin(p, lay, predicate='within')[c].mode().get(0, '')
            lines = {}
            best = g['floor_m2'].idxmax()  # lines at the biggest block
            for s in res.loc[res.intersects(g.geometry[best]), 'route_trip_counts']:
                for q in str(s).split(','):
                    r, n = q.rsplit(':', 1)
                    lines[r] = max(lines.get(r, 0), int(n))
            rows.append({'type': label, 'place': name(msi, 'name'), 'district': name(dz, 'NAZWA'),
                         'street': g['addr_street'].mode().get(0, ''), 'blocks': len(g),
                         'floor_m2': round(g['floor_m2'].sum()), 'floors': g['levels'].max(),
                         'per_h': round(np.average(g['per_h'], weights=g['floor_m2']), 1),
                         'lines': ' '.join(f'{r}:{n}' for r, n in sorted(lines.items(), key=lambda x: -x[1])),
                         'geometry': g.union_all().convex_hull})
    e = gpd.GeoDataFrame(rows, crs=CRS).sort_values(['type', 'floor_m2'], ascending=[False, False])
    e.to_file(HERE / 'data/estates_rare.gpkg', driver='GPKG')
    e.drop(columns='geometry').to_csv(HERE / 'data/estates_rare.csv', index=False, encoding='utf-8')
    pd.set_option('display.width', 250, 'display.max_colwidth', 70)
    for k, n in [('rare', 20), ('none', 10)]:
        x = e[e['type'] == k]
        print(f"\n{k}: {len(x)} estates, {x['floor_m2'].sum() / 1e6:.2f} M m2")
        print(x.drop(columns=['geometry', 'type']).head(n).to_string(index=False))


if __name__ == '__main__':
    main()
