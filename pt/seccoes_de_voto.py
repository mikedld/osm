#!/usr/bin/env python3

import json
import re
from pathlib import Path

from impl.common import DiffDict, distance, overpass_query, write_diff


DATA_PATH = Path(__file__).with_suffix(".geojson")
REF = "polling_station:ref"


def load_data(path=DATA_PATH):
    data = json.loads(path.read_text(encoding="utf-8"))
    if data["type"] != "FeatureCollection" or not data["features"]:
        msg = "Expected a non-empty GeoJSON FeatureCollection"
        raise ValueError(msg)
    return data["features"]


if __name__ == "__main__":
    new_data = load_data()
    old_data = [
        DiffDict(element)
        for element in overpass_query("""
(
nwr[amenity=polling_station](area.country);
nwr[polling_station=yes](area.country);
nwr[amenity=polling_station]["operator:wikidata"=Q45];
nwr[polling_station=yes]["operator:wikidata"=Q45];
nwr[amenity=polling_station]["polling_station:country"=PT];
nwr[polling_station=yes]["polling_station:country"=PT];
);
""")
    ]
    unmatched = set(range(len(old_data)))
    refs = set()

    for feature in new_data:
        properties = feature["properties"]
        ref = str(properties["LOCAL_VOTO_ID"])
        if ref in refs:
            msg = f"Duplicate polling station reference: {ref}"
            raise ValueError(msg)
        refs.add(ref)

        geometry = feature["geometry"]
        if geometry["type"] != "Point":
            msg = f"Expected Point geometry for polling station {ref}"
            raise ValueError(msg)
        lon, lat = geometry["coordinates"]
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            msg = f"Invalid coordinates for polling station {ref}: {lat}, {lon}"
            raise ValueError(msg)

        match = next((i for i in sorted(unmatched) if old_data[i][REF] == ref), None)
        if match is None:
            nearby = [
                i
                for i in sorted(unmatched)
                if not old_data[i][REF] and distance((old_data[i].lat, old_data[i].lon), (lat, lon)) < 150
            ]
            if len(nearby) == 1:
                match = nearby[0]

        if match is None:
            station = DiffDict()
            station.data.update(type="node", id=f"-{ref}", lat=lat, lon=lon)
            old_data.append(station)
        else:
            unmatched.remove(match)
            station = old_data[match]

        station[REF] = ref
        station["polling_station"] = "yes"
        station["polling_station:zone"] = properties["CÓDIGO"]
        station["name"] = properties["LOCAL_VOTO"]
        station["addr:full"] = properties["MORADA"]

        postcode = properties["CÓDIGO_POSTAL"].strip()
        if postcode == "-":
            station["polling_station:country"] = "PT"
        else:
            match_postcode = re.fullmatch(r"(\d{4})\s*-\s*(\d{3})\s+(.+?)\s*", postcode)
            if match_postcode is None:
                msg = f"Invalid postcode for polling station {ref}: {postcode}"
                raise ValueError(msg)
            station["addr:postcode"] = f"{match_postcode[1]}-{match_postcode[2]}"
            station["addr:city"] = match_postcode[3]

    for i in unmatched:
        old_data[i].kind = "del"

    old_data.sort(key=lambda station: station[REF])
    write_diff("Secções de voto", REF, old_data, osm=True)
