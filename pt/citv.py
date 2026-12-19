#!/usr/bin/env python3

import csv
import re
import sys
from pathlib import Path

from impl.common import DiffDict, distance, overpass_query, titleize, write_diff


# source: https://www.imt-ip.pt/wp-content/uploads/2026/02/Lista-CITV-atualizada.pdf
DATA_PATH = Path(__file__).with_suffix(".csv")
REF = "ref"
PLACEHOLDER_COORDINATES = [39, -18]
COORDINATES = re.compile(r"(\d{2})° (\d{2})′ (\d{2}(?:\.\d+)?)″ ([NS]), (\d{2})° (\d{2})′ (\d{2}(?:\.\d+)?)″ ([EW])")


def parse_coordinates(value):
    match = COORDINATES.fullmatch(value.strip())
    if not match:
        msg = f"invalid coordinates: {value!r}"
        raise ValueError(msg)
    lat_deg, lat_min, lat_sec, lat_dir, lon_deg, lon_min, lon_sec, lon_dir = match.groups()
    lat_min, lon_min = int(lat_min), int(lon_min)
    lat_sec, lon_sec = float(lat_sec), float(lon_sec)
    if lat_min >= 60 or lon_min >= 60 or lat_sec >= 60 or lon_sec >= 60:
        msg = f"invalid minutes or seconds: {value!r}"
        raise ValueError(msg)
    lat = (int(lat_deg) + lat_min / 60 + lat_sec / 3600) * (-1 if lat_dir == "S" else 1)
    lon = (int(lon_deg) + lon_min / 60 + lon_sec / 3600) * (-1 if lon_dir == "W" else 1)
    if not (30 <= lat <= 43 and -32 <= lon <= -6):
        msg = f"coordinates outside Portugal: {value!r}"
        raise ValueError(msg)
    return [lat, lon]


def fetch_data():
    with DATA_PATH.open(encoding="utf-8-sig", newline="") as f:
        data = list(csv.DictReader(f))
    if not data:
        msg = f"No inspection centers found in {DATA_PATH}"
        raise ValueError(msg)

    refs = set()
    result = []
    for nd in data:
        public_id = nd["Código CITV"].strip()
        if not public_id:
            print(f"Center without a CITV code: {nd['Nome do Centro']}", file=sys.stderr)
        elif not re.fullmatch(r"\d{3}", public_id) or public_id in refs:
            msg = f"Invalid or duplicate CITV code: {public_id!r}"
            raise ValueError(msg)
        if public_id:
            refs.add(public_id)
        value = nd["Coordenadas GPS (Graus, Minutos e Segundos)"].strip()
        if not value:
            print(f"Missing coordinates for {nd['Nome do Centro']}; using placeholder if unmatched", file=sys.stderr)
            result.append((nd, None))
            continue
        try:
            coord = parse_coordinates(value)
        except ValueError as exc:
            print(f"CITV {public_id}: {exc}; matching by reference only", file=sys.stderr)
            coord = None
        result.append((nd, coord))
    if not result:
        msg = f"No inspection centers found in {DATA_PATH}"
        raise ValueError(msg)
    return result


if __name__ == "__main__":
    new_data = fetch_data()
    old_data = [DiffDict(e) for e in overpass_query("nwr[amenity=vehicle_inspection](area.country)(36,-10,43,-6);")]

    old_node_ids = {(d.data["type"], d.data["id"]) for d in old_data}
    refs = {nd["Código CITV"].strip() for nd, _ in new_data if nd["Código CITV"].strip()}
    result = []
    new_node_id = -10000

    for nd, coord in new_data:
        public_id = nd["Código CITV"].strip()
        ds = [d for d in old_data if public_id and (d.data["type"], d.data["id"]) in old_node_ids and d[REF] == public_id]
        if not ds and coord:
            ds = [
                d
                for d in old_data
                if (d.data["type"], d.data["id"]) in old_node_ids
                and d[REF] not in refs
                and d.lat is not None
                and d.lon is not None
                and distance([d.lat, d.lon], coord) < 100
            ]
        if ds:
            d = ds[0]
            old_node_ids.remove((d.data["type"], d.data["id"]))
        elif coord or not nd["Coordenadas GPS (Graus, Minutos e Segundos)"].strip():
            d = DiffDict()
            d.data["type"] = "node"
            d.data["id"] = str(-int(public_id)) if public_id else str(new_node_id)
            if not public_id:
                new_node_id -= 1
            d.data["lat"], d.data["lon"] = coord or PLACEHOLDER_COORDINATES
        else:
            print(f"CITV {public_id}: no reference match; cannot place center", file=sys.stderr)
            continue
        result.append(d)

        d[REF] = public_id
        d["amenity"] = "vehicle_inspection"
        name = " ".join(nd["Nome do Centro"].split())
        if not d["name"]:
            d["name"] = name
        elif d["name"].casefold() != name.casefold():
            d["x-dld-name"] = name
        if not d["addr:street"] and not d["addr:place"] and not d["addr:housename"]:
            d["x-dld-addr"] = " ".join(nd["Morada do Centro"].split())
        if m := re.fullmatch(r"(\d{4}-\d{3})\s+(.+)", " ".join(nd["Código Postal Centro"].split())):
            if not d["addr:postcode"]:
                d["addr:postcode"] = m[1]
            elif d["addr:postcode"] != m[1]:
                d["x-dld-addr:postcode"] = m[1]
            if not d["addr:city"]:
                d["addr:city"] = titleize(m[2])

    for d in old_data:
        if (d.data["type"], d.data["id"]) in old_node_ids:
            d.kind = "del"
            result.append(d)

    result.sort(key=lambda d: d[REF])
    write_diff("Centros de Inspeção Técnica de Veículos", REF, result, osm=True)
