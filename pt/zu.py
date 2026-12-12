#!/usr/bin/env python3

import json
import re
from enum import Enum

from impl.common import (
    DiffDict,
    RedoIter,
    distance,
    fetch_json_data,
    fixup_coords,
    format_phonenumber,
    overpass_query,
    write_diff,
)


class Tag(Enum):
    SHOP = 19427
    VET = 19428
    UNKNOWN1 = 19429
    GROOM = 20509


DATA_URL = "https://sl-front.proguscommerce.com/api/locations"

REF = "ref"

SCHEDULE_DAYS_MAPPING = {
    r"segunda a domingo": "Mo-Su",
    r"segunda a quinta": "Mo-Th",
    r"segunda a sábado": "Mo-Sa",
    r"segunda a sexta": "Mo-Fr",
    r"sexta e sábado": "Fr,Sa",
    r"sábado": "Sa",
    r"domingo": "Su",
    r"domingo a quinta": "Mo-Th,Su",
    r"domin?go e feriados?": "Su,PH",
}
SCHEDULE_HOURS_MAPPING = {
    r"(\d{1})[:.](\d{2})\s*[-–]\s*(\d{2})[:.](\d{2})": r"0\1:\2-\3:\4",
    r"(\d{2})[:.](\d{2})\s*[-–]\s*(\d{2})[:.](\d{2})": r"\1:\2-\3:\4",
    r"fechado": r"off",
}
BRANCHES = {
    "Figueira Foz": "Figueira da Foz",
    "S. João da Madeira": "São João da Madeira",
}
CITIES = {
    "Portela Ralis": "Portela",
    "S. João da Madeira": "São João da Madeira",
}


def fetch_data():
    params = {
        "shopId": 9824,
        "shop": "xppygv-r2.myshopify.com",
    }
    return fetch_json_data(DATA_URL, params=params)


def schedule_time(v, mapping):
    if not isinstance(v, str):
        return ",".join(schedule_time(x, mapping) for x in v)
    sa = v
    sb = f"<ERR:{v}>"
    for sma, smb in mapping.items():
        if re.fullmatch(sma, sa) is not None:
            sb = re.sub(sma, smb, sa)
            break
    return sb


if __name__ == "__main__":
    new_data = fetch_data()

    old_data = [
        DiffDict(e)
        for e in overpass_query(
            "("
            r'nwr[shop=pet][name~"^(vet ?)?zu\\b",i](area.country);'
            r'nwr[shop=pet_grooming][name~"^(vet ?)?zu\\b",i](area.country);'
            r'nwr[amenity=veterinary][name~"^(vet ?)?zu\\b",i](area.country);'
            ");"
        )
    ]

    old_node_ids = {d.data["id"] for d in old_data}
    new_node_id = -10000

    new_data_iter = RedoIter(new_data)
    tags_left = None
    for nd in new_data_iter:
        public_id = str(nd["id"])
        branch = nd["name"].removeprefix("ZU ").strip()
        is_modelo = False
        if (m := re.fullmatch(r"(Modelo\s+)?(.+?)(\s+MDL?)?", branch)) and (m[1] or m[3]):
            branch = m[2]
            is_modelo = True
        tags_to_reset = set()

        tags = {Tag(x) for x in json.loads(nd["tags"])} if nd["tags"] else set()
        if not tags:
            tags = {Tag.SHOP}
        if not tags_left:
            tags_left = list(tags & {Tag.SHOP, Tag.VET})
            if not tags_left:
                continue
        nd_tag = tags_left.pop(0)
        if tags_left:
            new_data_iter.redo = True

        def matches_tag(x, nd_tag):
            return (nd_tag == Tag.SHOP and x["shop"] == "pet") or (nd_tag == Tag.VET and x["amenity"] == "veterinary")

        d = next((od for od in old_data if od[REF] == public_id and matches_tag(od, nd_tag)), None)
        coord = fixup_coords(nd["lat"], nd["lon"])
        if d is None:
            ds = [x for x in old_data if not x[REF] and matches_tag(x, nd_tag) and distance([x.lat, x.lon], coord) < 150]
            if len(ds) == 1:
                d = ds[0]
        if d is None:
            d = DiffDict()
            d.data["type"] = "node"
            d.data["id"] = str(new_node_id)
            d.data["lat"], d.data["lon"] = coord
            old_data.append(d)
            new_node_id -= 1
        else:
            old_node_ids.remove(d.data["id"])

        d[REF] = public_id
        if nd_tag == Tag.SHOP:
            d["shop"] = "pet"
            d["name"] = "Zu"
            d["pet_grooming"] = "yes" if Tag.GROOM in tags else ""
        elif nd_tag == Tag.VET:
            d["amenity"] = "veterinary"
            d["name"] = "Vet Zu"
        d["branch"] = BRANCHES.get(branch, branch) + (" Modelo" if is_modelo else "")

        schedule = [x.strip("; ").lower().split(": ", maxsplit=1) for x in nd["openingHours"].split("\n")]
        schedule = [
            [
                schedule_time(x[0], SCHEDULE_DAYS_MAPPING) if len(x) == 2 else "Mo-Su",
                schedule_time(re.split(r"\s*,\s*", x[-1]), SCHEDULE_HOURS_MAPPING),
            ]
            for x in schedule
        ]
        if schedule:
            d["opening_hours"] = "; ".join(" ".join(x) for x in schedule)
            d["source:opening_hours"] = "website"

        if phone := format_phonenumber(nd["phone"]):
            d["contact:phone"] = phone
        else:
            tags_to_reset.add("contact:phone")
        if email := nd["email"]:
            d["contact:email"] = email.lower()
        else:
            tags_to_reset.add("contact:email")
        d["website"] = f"https://zu.pt/a/store-locator/?id={public_id}"
        d["contact:facebook"] = "ZU.pet.shop"
        d["contact:youtube"] = "@zu.petshop"
        d["contact:instagram"] = "zu.pet.shop"
        d["contact:tiktok"] = "zu.pet.shop"

        tags_to_reset.update({"phone", "mobile", "contact:mobile", "contact:website"})

        d["source:contact"] = "website"

        d["addr:postcode"] = nd["zipCode"]
        d["addr:city"] = CITIES.get(nd["city"], nd["city"])
        if not d["addr:street"] and not d["addr:place"] and not d["addr:suburb"] and not d["addr:housename"]:
            d["x-dld-addr"] = nd["address"]

        for key in tags_to_reset:
            if d[key]:
                d[key] = ""

    for d in old_data:
        if d.data["id"] in old_node_ids:
            d.kind = "del"

    old_data.sort(key=lambda d: d[REF])

    write_diff("Zu", REF, old_data, osm=True)
