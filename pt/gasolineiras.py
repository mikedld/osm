#!/usr/bin/env python3
from impl.common import DiffDict, distance, fetch_json_data, overpass_query, titleize, write_diff


REF = "ref:inspire"

TITLEIZE_FIXES = {
    "Bp": "BP",
    "Oz Energia": "OZ Energia",
}


def fetch_data():
    url = "https://servergeo.dgeg.gov.pt/arcgis/services/Visualizadores/PACVR/MapServer/WFSServer"
    params = {
        "service": "WFS",
        "version": "2.0.0",
        "request": "GetFeature",
        "typeNames": "PACVR:Postos_Abastecimento",
        "outputFormat": "GEOJSON",
    }
    return [feature["properties"] for feature in fetch_json_data(url, params=params)["features"]]


if __name__ == "__main__":
    new_data = fetch_data()

    old_data = [
        DiffDict(e)
        for e in overpass_query("""
(
nwr(36,-10,43,-6)[amenity=fuel](area.country);
);
""")
    ]

    new_node_id = -10000

    for nd in new_data:
        public_id = nd["Inspire_ID"]
        d = next((od for od in old_data if od[REF] == public_id), None)
        if d is None:
            coord = [nd["Latitude__Y_"], nd["Longitude__X_"]]
            ds = [x for x in old_data if not x[REF] and distance([x.lat, x.lon], coord) < 100]
            if len(ds) == 1:
                d = ds[0]
        if d is None:
            d = DiffDict()
            d.data["type"] = "node"
            d.data["id"] = str(new_node_id)
            d.data["lat"] = nd["Latitude__Y_"]
            d.data["lon"] = nd["Longitude__X_"]
            old_data.append(d)
            new_node_id -= 1

        d[REF] = public_id
        d["amenity"] = "fuel"

        marca = titleize(nd["Marca"])
        if marca in TITLEIZE_FIXES:
            marca = TITLEIZE_FIXES[marca]

        is_moeve = d["name"].strip().casefold() == "moeve" or any(
            brand.strip().casefold() == "moeve" for brand in d["brand"].split(";")
        )

        if marca != "Genérico" and not (marca == "Cepsa" and is_moeve):
            d["name"] = marca
            if marca not in d["brand"].split(";"):
                if d["brand"]:
                    d["brand"] += ";" + marca
                else:
                    d["brand"] = marca
    for d in old_data:
        if d.kind != "old":
            continue
        ref = d[REF]
        if ref and any(nd for nd in new_data if ref == nd["Inspire_ID"]):
            continue
        d.kind = "del"

    old_data.sort(key=lambda d: d[REF])

    write_diff("Gasolineiras", REF, old_data)
