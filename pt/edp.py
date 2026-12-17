#!/usr/bin/env python3

import math
import re

from impl.common import DiffDict, distance, fetch_json_data, lookup_postcode, overpass_query, write_diff


DATA_URL = "https://www.edp.pt/servicesapi/StoresAndAgents/GetStoresAndAgents/"
PAGE_URL = "https://www.edp.pt/particulares/apoio-cliente/contactos/lojas-agentes/"
REF = "ref"
TYPES = {"Loja EDP", "Agente Exclusivo", "Agente de Atendimento e Venda", "Agente de Representação"}


def fetch_data():
    data = fetch_json_data(DATA_URL)
    if not isinstance(data, list) or not data:
        msg = "EDP returned an empty or invalid location list"
        raise ValueError(msg)

    ids = set()
    for location in data:
        public_id = location["Id"]
        if not isinstance(public_id, int) or isinstance(public_id, bool) or public_id <= 0 or public_id in ids:
            msg = f"Invalid or duplicate EDP location ID: {public_id!r}"
            raise ValueError(msg)
        ids.add(public_id)
        if location["TipoII"] not in TYPES:
            msg = f"Unknown EDP location type: {location['TipoII']!r}"
            raise ValueError(msg)
        if not location["Nome"].strip():
            msg = f"Missing name for EDP location {public_id}"
            raise ValueError(msg)
    return data


def coordinates(location):
    try:
        lat, lon = float(location["Latitude"]), float(location["Longitude"])
    except (TypeError, ValueError):
        lat, lon = math.nan, math.nan
    if math.isfinite(lat) and math.isfinite(lon) and 30 <= lat <= 43 and -32 <= lon <= -6:
        return [lat, lon], True

    postcode = location["CodigoPostal"].strip()
    if not re.fullmatch(r"\d{4}-\d{3}", postcode) or not (fallback := lookup_postcode(postcode)):
        msg = f"Invalid coordinates and no postcode location for EDP location {location['Id']}"
        raise ValueError(msg)
    print(f"EDP location {location['Id']}: invalid coordinates; using approximate postcode location")
    return fallback[0], False


def opening_hours(schedule):
    day_pattern = r"Segunda a Sexta|Sábado e Domingo|Sábado|Domingo"
    days = {"Segunda a Sexta": "Mo-Fr", "Sábado e Domingo": "Sa,Su", "Sábado": "Sa", "Domingo": "Su"}
    time = r"(\d{1,2})[h:](\d{2})"
    interval = rf"{time}\s*(?:às|ás|-)\s*{time}"
    parts = re.split(rf"({day_pattern})\s*:?\s*", schedule.strip())
    if parts[0].strip() or len(parts) < 3 or len(parts) % 2 == 0:
        return None

    result = []
    seen_days = set()
    for day, text in zip(parts[1::2], parts[2::2], strict=True):
        if day in seen_days:
            return None
        seen_days.add(day)
        text = text.strip().removesuffix("-").strip()
        ranges = re.split(r"\s+e\s+(?:das\s+)?", text)
        formatted = []
        for value in ranges:
            match = re.fullmatch(interval, value)
            if not match:
                return None
            start_h, start_m, end_h, end_m = map(int, match.groups())
            if start_h > 23 or end_h > 23 or start_m > 59 or end_m > 59 or (start_h, start_m) >= (end_h, end_m):
                return None
            formatted.append(f"{start_h:02}:{start_m:02}-{end_h:02}:{end_m:02}")
        result.append(f"{days[day]} {','.join(formatted)}")
    return "; ".join(result)


def compare_locations(new_data, osm_data):  # noqa: C901, PLR0912
    old_data = [DiffDict(e) for e in osm_data]
    old_node_ids = {(d.data["type"], d.data["id"]) for d in old_data}
    refs = {str(nd["Id"]) for nd in new_data}

    for nd in new_data:
        public_id = str(nd["Id"])
        coord = None
        ds = [x for x in old_data if (x.data["type"], x.data["id"]) in old_node_ids and x[REF] == public_id]
        if not ds:
            coord, valid = coordinates(nd)
            ds = [
                x
                for x in old_data
                if valid
                and (x.data["type"], x.data["id"]) in old_node_ids
                and x[REF] not in refs
                and x.lat is not None
                and x.lon is not None
                and distance([x.lat, x.lon], coord) < 75
            ]
        if len(ds) == 1:
            d = ds[0]
            old_node_ids.remove((d.data["type"], d.data["id"]))
        else:
            if coord is None:
                coord, valid = coordinates(nd)
            d = DiffDict()
            d.data["type"] = "node"
            d.data["id"] = f"-{public_id}"
            d.data["lat"], d.data["lon"] = coord
            old_data.append(d)
            if ds:
                d["x-dld-match"] = "Ambiguous EDP objects; check manually"
            if not valid:
                d["x-dld-coordinates"] = "Approximate postcode location; check manually"

        d[REF] = public_id
        d["x-dld-type"] = nd["TipoII"]
        if not d["name"]:
            d["name"] = "EDP" if nd["TipoII"] == "Loja EDP" else nd["Nome"].strip()
        d["office"] = "energy_supplier"
        d["shop"] = ""
        if nd["TipoII"] == "Loja EDP" and not d["brand"]:
            d["brand"] = "EDP"
        if d["brand"] == "EDP":
            d["brand:wikidata"] = "Q1341222"
        if d.kind == "new":
            d["x-dld-addr"] = nd["Morada"].strip()
        if not d["addr:postcode"] and re.fullmatch(r"\d{4}-\d{3}", nd["CodigoPostal"].strip()):
            d["addr:postcode"] = nd["CodigoPostal"].strip()
        if not d["addr:city"]:
            d["addr:city"] = nd["Localidade"].strip()
        if nd["TipoII"] == "Loja EDP" and not d["website"]:
            d["website"] = PAGE_URL

        schedule = nd["Horario"].strip()
        parsed = opening_hours(schedule)
        if parsed and (not d["opening_hours"] or (nd["TipoII"] == "Loja EDP" and d["source:opening_hours"] != "survey")):
            d["opening_hours"] = parsed
            d["source:opening_hours"] = "website"
        elif schedule and (not parsed or (nd["TipoII"] != "Loja EDP" and d["opening_hours"] != parsed)):
            d["x-dld-opening_hours"] = schedule

    old_data.sort(key=lambda d: d[REF])
    return old_data


if __name__ == "__main__":
    new_data = fetch_data()
    old_data = overpass_query(
        r"""
        (
            nwr[office=energy_supplier][name~"EDP",i](area.country);
            nwr[office=energy_supplier][brand~"EDP",i](area.country);
            nwr[office=energy_supplier][operator~"EDP",i](area.country);
            nwr[office][name~"EDP",i](area.country);
            nwr[office][brand~"EDP",i](area.country);
            nwr[shop][name~"EDP",i](area.country);
            nwr[shop][brand~"EDP",i](area.country);
        );
        """
    )
    write_diff("EDP", REF, compare_locations(new_data, old_data))
