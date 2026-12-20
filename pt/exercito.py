#!/usr/bin/env python3

import math
import re
from urllib.parse import urljoin, urlsplit

from impl.common import DiffDict, distance, fetch_json_data, format_phonenumber, overpass_query, write_diff


DATA_URL = "https://www.exercito.pt/pt/_api/web/lists(guid'8517FDC0-7149-45DE-BC86-C6A34670B592')/items"
HEADERS = {"Accept": "application/json; odata=verbose"}
REF = "ref_name"


def get_ref(nd):
    return (nd["Title"] or "").strip() or (nd["Nome_Pin"] or "").strip()


def fetch_data():
    url = DATA_URL
    params = {"$top": 1000}
    seen_urls = set()
    seen_ids = set()
    locations = {}
    while url:
        if url in seen_urls:
            msg = f"Repeated Army API page: {url}"
            raise ValueError(msg)
        seen_urls.add(url)
        page = fetch_json_data(url, params=params, headers=HEADERS)["d"]
        params = None
        for nd in page["results"]:
            public_id = nd["Id"]
            if not isinstance(public_id, int) or isinstance(public_id, bool) or public_id in seen_ids:
                msg = f"Invalid or duplicate Army list ID: {public_id!r}"
                raise ValueError(msg)
            seen_ids.add(public_id)
            name = nd["Cartao_Titulo"].strip()
            lat, lon = float(nd["Latitude"]), float(nd["Longitude"])
            if (
                not get_ref(nd)
                or not name
                or not (math.isfinite(lat) and math.isfinite(lon) and 30 <= lat <= 43 and -32 <= lon <= -6)
            ):
                msg = f"Invalid reference, name or coordinates for Army list ID {public_id}"
                raise ValueError(msg)
            key = (name, lat, lon)
            if key in locations:
                previous = locations[key]
                if any(
                    nd[field] != previous[field] for field in ("Title", "Morada", "CodigoPostal", "Telefone", "Mail", "Link")
                ):
                    msg = f"Conflicting duplicate Army locations: {previous['Id']} and {public_id}"
                    raise ValueError(msg)
                continue
            locations[key] = nd
        next_page = page.get("__next")
        url = urljoin(DATA_URL, next_page) if next_page else None
        if url and (urlsplit(url).scheme != "https" or urlsplit(url).hostname != "www.exercito.pt"):
            msg = f"Unexpected Army API page URL: {url}"
            raise ValueError(msg)
    if not locations:
        msg = "Army API returned no locations"
        raise ValueError(msg)
    return list(locations.values())


if __name__ == "__main__":
    new_data = fetch_data()
    old_data = [
        DiffDict(e)
        for e in overpass_query(
            r"""
            (
                nwr[military](area.country);
                nwr[military_service=army](area.country);
                nwr[landuse=military](area.country);
                nwr[operator~"Exército",i](area.country);
                nwr["operator:wikidata"=Q2542269](area.country);
                nwr[name~"Exército",i](area.country);
            );
            """
        )
    ]

    old_node_ids = {(d.data["type"], d.data["id"]) for d in old_data}
    refs = [get_ref(nd).casefold() for nd in new_data]
    result = []

    for nd in new_data:
        public_id = str(nd["Id"])
        ref = get_ref(nd)
        name = nd["Cartao_Titulo"].strip()
        coord = [float(nd["Latitude"]), float(nd["Longitude"])]
        ref_matches = [
            d for d in old_data if (d.data["type"], d.data["id"]) in old_node_ids and d[REF].casefold() == ref.casefold()
        ]
        nearby = [
            d
            for d in old_data
            if (d.data["type"], d.data["id"]) in old_node_ids
            and (not d[REF] or d[REF].casefold() not in refs or d[REF].casefold() == ref.casefold())
            and d.lat is not None
            and d.lon is not None
            and distance([d.lat, d.lon], coord) < 100
        ]
        named = [d for d in nearby if d["name"].casefold() == name.casefold()]
        shared_location = (
            sum(distance([float(other["Latitude"]), float(other["Longitude"])], coord) < 100 for other in new_data) > 1
        )
        if refs.count(ref.casefold()) == 1 and len(ref_matches) == 1:
            ds = ref_matches
        elif ref_matches:
            nearby_refs = [d for d in nearby if d in ref_matches]
            shared_ref = (
                sum(
                    other_ref == ref.casefold() and distance([float(other["Latitude"]), float(other["Longitude"])], coord) < 100
                    for other, other_ref in zip(new_data, refs, strict=True)
                )
                > 1
            )
            ds = nearby_refs if not shared_ref else []
        else:
            ds = named or (nearby if not shared_location else [])
        if len(ds) == 1:
            d = ds[0]
            old_node_ids.remove((d.data["type"], d.data["id"]))
        else:
            d = DiffDict()
            d.data["type"] = "node"
            d.data["id"] = f"-{public_id}"
            d.data["lat"], d.data["lon"] = coord
        result.append(d)

        d[REF] = ref
        d["military_service"] = "army"
        if not d["name"]:
            d["name"] = name
        elif d["name"] != name:
            d["x-dld-name"] = name
        if not d["operator"]:
            d["operator"] = "Exército Português"
        if d["operator"] == "Exército Português":
            d["operator:wikidata"] = "Q2542269"
        if not d["addr:street"] and not d["addr:place"] and not d["addr:housename"]:
            d["x-dld-addr"] = nd["Morada"].strip()
        if m := re.fullmatch(r"(\d{4}-\d{3})\s+(.+)", nd["CodigoPostal"].strip()):
            if not d["addr:postcode"]:
                d["addr:postcode"] = m[1]
            elif d["addr:postcode"] != m[1]:
                d["x-dld-addr:postcode"] = m[1]
            if not d["addr:city"]:
                d["addr:city"] = m[2]
            elif d["addr:city"].casefold() != m[2].casefold():
                d["x-dld-addr:city"] = m[2]
        if nd["Link"] and not d["website"]:
            d["website"] = urljoin("https://www.exercito.pt", nd["Link"])

        phone = (nd["Telefone"] or "").replace("\u200b", "").strip()
        if phone:
            values = re.split(r"\s*\|\s*|\s*/\s*", phone)
            numbers = [format_phonenumber(value) for value in values]
            if all(re.fullmatch(r"\+?[\d\s]+", value) for value in values) and all(
                number and not number.startswith("<ERR:") for number in numbers
            ):
                if not d["contact:phone"] and not d["phone"]:
                    d["contact:phone"] = ";".join(numbers)
            else:
                d["x-dld-phone"] = phone
        email = (nd["Mail"] or "").replace("\u200b", "").strip().rstrip(":")
        if email and re.fullmatch(r"[\w.+-]+@[\w.-]+\.[A-Za-z]{2,}", email):
            if not d["contact:email"] and not d["email"]:
                d["contact:email"] = email
        elif email:
            d["x-dld-email"] = email

    result.sort(key=lambda d: d[REF])
    write_diff("Exército Português", REF, result, osm=True)
