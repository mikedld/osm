#!/usr/bin/env python3
import sqlite3
import sys
from contextlib import closing
from hashlib import sha256
from io import BytesIO
from math import cos, radians
from zipfile import ZipFile

import requests
from shapely import STRtree, from_wkb
from shapely.geometry import Point, box

from impl.common import COMMON_HTTP_HEADERS, DiffDict, cache_name, distance, overpass_query, write_diff
from impl.config import ENABLE_CACHE, PROXIES


DATA_URL = (
    "https://raw.githubusercontent.com/ArturoVazquez/atlas-archivo/4677145ef514b0030de5adce3b5fce5501a44b2a/"
    "fuentes/ign/2026/2026-08-07_ign_btn-tema-energia_extracto-alta-tension.zip"
)
SHA256 = "4ed9a3a55b929479d48dca8105cd3cd66ab93099a2ae1d5a377ba66095118d44"
GPKG_NAME = "BTN_T_energia_alta_tension.gpkg"
REF = "ref:ES:IGN:BTN"


def fetch_data():
    cache_file = cache_name(DATA_URL).with_suffix(".cache.zip")
    if ENABLE_CACHE and cache_file.exists():
        archive = cache_file.read_bytes()
    else:
        print(f"Querying URL: {DATA_URL}")
        response = requests.get(DATA_URL, headers=COMMON_HTTP_HEADERS, proxies=PROXIES, timeout=120)
        response.raise_for_status()
        archive = response.content

    if sha256(archive).hexdigest() != SHA256:
        msg = "IGN archive checksum mismatch"
        raise ValueError(msg)

    with ZipFile(BytesIO(archive)) as zipped:
        gpkg = zipped.read(GPKG_NAME)

    with closing(sqlite3.connect(":memory:")) as db:
        db.deserialize(gpkg)
        geometry = db.execute(
            "SELECT geometry_type_name, srs_id FROM gpkg_geometry_columns WHERE table_name = 'btn0719s_tra_elec'"
        ).fetchone()
        if geometry != ("POLYGON", 4258):
            msg = f"Unexpected IGN geometry metadata: {geometry}"
            raise ValueError(msg)
        rows = db.execute("SELECT id, nombre, geometry FROM btn0719s_tra_elec WHERE tipo_0719 = '01'").fetchall()
    if not rows:
        msg = "IGN archive contains no substations"
        raise ValueError(msg)

    result = []
    for identifier, name, geometry in rows:
        if not geometry or geometry[:3] != b"GP\x00":
            msg = f"Invalid GeoPackage geometry for IGN feature {identifier}"
            raise ValueError(msg)
        envelope_type = (geometry[3] >> 1) & 7
        envelope_sizes = (0, 32, 48, 48, 64)
        if envelope_type >= len(envelope_sizes):
            msg = f"Invalid GeoPackage envelope for IGN feature {identifier}"
            raise ValueError(msg)
        polygon = from_wkb(geometry[8 + envelope_sizes[envelope_type] :])
        if polygon.geom_type != "Polygon" or polygon.is_empty or not polygon.is_valid:
            msg = f"Invalid polygon for IGN feature {identifier}"
            raise ValueError(msg)
        point = polygon.representative_point()
        result.append(
            {
                "id": str(identifier),
                "name": name.split("#", 1)[0].strip() if name else "",
                "lat": point.y,
                "lon": point.x,
            }
        )

    if ENABLE_CACHE and not cache_file.exists():
        cache_file.write_bytes(archive)
    return result


def main():  # noqa: C901, PLR0912, PLR0915
    new_data = fetch_data()
    if not new_data:
        msg = "Cannot compare substations with an empty IGN dataset"
        raise ValueError(msg)
    print(len(new_data))

    old_data = [
        DiffDict(e)
        for e in overpass_query(
            """
(
nwr[power=substation](area.country);
);
""",
            country="ES",
        )
    ]

    located = []
    for d in old_data:
        if d.lat is None or d.lon is None:
            print(f"OSM {d.data['type']}/{d.data['id']} has no coordinates; skipping", file=sys.stderr)
        else:
            located.append(d)
    points = [Point(d.lon, d.lat) for d in located]
    tree = STRtree(points)
    by_ref = {}
    for index, d in enumerate(located):
        if d[REF]:
            by_ref.setdefault(d[REF], []).append(index)
    unlocated_refs = {d[REF] for d in old_data if (d.lat is None or d.lon is None) and d[REF]}
    used = set()
    result = []

    for nd in new_data:
        public_id = nd["id"]
        name = nd["name"]
        lat, lon = nd["lat"], nd["lon"]
        lat_delta = 200 / 110_000
        lon_delta = lat_delta / cos(radians(lat))
        nearby = [
            int(i)
            for i in tree.query(box(lon - lon_delta, lat - lat_delta, lon + lon_delta, lat + lat_delta))
            if distance([lat, lon], [located[i].lat, located[i].lon]) < 200
        ]
        identified = by_ref.get(public_id, [])
        if public_id in unlocated_refs:
            print(f"OSM match for IGN substation {public_id} has no coordinates; skipping", file=sys.stderr)
            continue
        if len(identified) > 1 or (identified and identified[0] not in nearby):
            print(f"Ambiguous or distant OSM match for IGN substation {public_id} ({name!r}); skipping", file=sys.stderr)
            continue
        if identified:
            index = identified[0]
        elif len(nearby) == 1 and not located[nearby[0]][REF]:
            index = nearby[0]
        elif not nearby:
            index = None
        else:
            print(f"Ambiguous or conflicting OSM match for IGN substation {public_id} ({name!r}); skipping", file=sys.stderr)
            continue
        if index in used:
            print(f"Repeated OSM match for IGN substation {public_id} ({name!r}); skipping", file=sys.stderr)
            continue

        if index is not None:
            used.add(index)
            d = located[index]
        else:
            d = DiffDict()
            d.data["type"] = "node"
            d.data["id"] = str(-10000 - len(result))
            d.data["lat"], d.data["lon"] = lat, lon

        d["power"] = "substation"
        d[REF] = public_id
        if name and not d["name"]:
            d["name"] = name
        result.append(d)

    result.sort(key=lambda d: (d[REF], d["name"]))

    write_diff("Subestaciones", REF, result)


if __name__ == "__main__":
    main()
