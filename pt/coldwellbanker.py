#!/usr/bin/env python3

import re
from multiprocessing import Pool
from urllib.parse import urljoin

from impl.common import (
    DiffDict,
    distance,
    fetch_html_data,
    fixup_coords,
    format_phonenumber,
    overpass_query,
    titleize,
    write_diff,
)


DATA_URL = "https://coldwellbanker.pt/pt/agencias"

REF = "ref"

OPERATOR_FIXES = (
    # proper names
    (r"\bcmw\b", "CMW"),
    (r"\bd'aventura\b", "d'Aventura"),
    (r"\bhbrn\b", "HBRN"),
    (r"\bgoprod\b", "GoProd"),
    (r"\bmarkiclass\b", "MarkiClass"),
    (r"\bseedworks\b", "SeedWorks"),
    # abbreviations
    (r"\bsoc(\.|iedade)( de)?(?= med)", "Sociedade de"),
    # forms of ownership
    (r"(\s*[-,])?\s*\bunipessoal\b", ", Unipessoal"),
    (r"(\s*[-,.])?\s*\blda\b\.?", ", Lda."),
    # dashes
    (r"\b(?<!de)[\s>,]+\b((sociedade de )?mediação\b|(soluções|serviços) imob)", r" - \1"),
)
SCHEDULE_DAYS_MAPPING = {
    r"(de )?segunda([- ]feira)? [-a] sexta([- ]feira)?": "Mo-Fr",
    r"domingos?": "Su",
    r"domingos? e feriados?": "Su,PH",
    r"sábados?": "Sa",
    r"sábados? e domingos?": "Sa,Su",
    r"sábado, domingo(,| e) feriados?": "Sa,Su,PH",
}
SCHEDULE_HOURS_MAPPING = {
    r"(\d{1})[,.:h](\d{2})h? (?:[aàá]s|-) (\d{2})[,.:h](\d{2})h?": r"0\1:\2-\3:\4",
    r"(\d{1})[,.:h](\d{2})h? (?:[aàá]s|-) (\d{2})h": r"0\1:\2-\3:00",
    r"(\d{1})h (?:[aàá]s|-) (\d{2})h": r"0\1:00-\2:00",
    r"(\d{2})[,.:h](\d{2})h? (?:[aàá]s|-) (\d{2})[,.:h](\d{2})h?": r"\1:\2-\3:\4",
    r"(\d{2})h (?:[aàá]s|-) (\d{2})[,.:h](\d{2})": r"\1:00-\2:\3",
    r"encerrad[ao]": r"off",
}


def fetch_level1_data():
    result_tree = fetch_html_data(DATA_URL)
    return [
        {
            "id": el.xpath("./a[@title]/@href")[0].split("/")[-1],
            "name": el.xpath("./a[@title]/@title")[0],
            "url": urljoin(DATA_URL, el.xpath("./a[@title]/@href")[0]),
        }
        for el in result_tree.xpath(
            "//div[contains(@class, 'agenciesList') and contains(@class, 'propertiesListVertical')]//div[@class='details']"
        )
    ]


def fetch_level2_data(data):
    result_tree = fetch_html_data(data["url"])
    contacts_el = result_tree.xpath("//ul[contains(@class, 'contactsList')]")[0]
    return {
        **data,
        "coord": re.sub(
            r"^.*L\.marker\(\s*\[\s*([-0-9.]+)\s*,\s*([-0-9.]+)\s*\].*$",
            r"\1,\2",
            result_tree.xpath("//script[contains(./text(), 'L.marker(')]/text()")[0],
            flags=re.DOTALL,
        ).split(","),
        "phones": [x.removeprefix("tel:") for x in contacts_el.xpath(".//a[starts-with(@href, 'tel:')]/@href")],
        "emails": [x.removeprefix("mailto:") for x in contacts_el.xpath(".//a[starts-with(@href, 'mailto:')]/@href")],
        "schedule": result_tree.xpath("//h2[contains(./text(), 'Horário')]/following-sibling::div/text()")[0].strip(),
        "address": result_tree.xpath("//h2[contains(./text(), 'Localização')]/following-sibling::p/text()")[0].strip(),
        "operator": [x.strip() for x in result_tree.xpath("//div[text()[contains(., 'Licença AMI')]]//text()") if x.strip()],
    }


def fixup_branch(v):
    v = v.replace(" | ", " - ")
    v = re.sub(r"(?<=\w)\s+(?=Cascais|Lisboa)", " - ", v)
    return v


def fixup_operator(v):
    v = titleize(re.sub(r"\s*[-–]\s*", " - ", v))
    for a, b in OPERATOR_FIXES:
        v = re.sub(a, b, v, flags=re.IGNORECASE)
    return v


def schedule_time(v, mapping):
    sa = v
    sb = f"<ERR:{v}>"
    for sma, smb in mapping.items():
        if re.fullmatch(sma, sa) is not None:
            sb = re.sub(sma, smb, sa)
            break
    return sb


if __name__ == "__main__":
    new_data = fetch_level1_data()
    with Pool(4) as p:
        new_data = list(p.imap_unordered(fetch_level2_data, new_data))

    old_data = [
        DiffDict(e) for e in overpass_query('nwr[office=estate_agent][~"^(name|brand)$"~"coldwell banker",i](area.country);')
    ]

    old_node_ids = {d.data["id"] for d in old_data}

    for nd in new_data:
        public_id = nd["id"]
        branch = fixup_branch(nd["name"].removeprefix("Coldwell Banker "))
        tags_to_reset = set()

        d = next((od for od in old_data if od[REF] == public_id), None)
        coord = fixup_coords(*nd["coord"])
        if d is None:
            ds = [x for x in old_data if not x[REF] and distance([x.lat, x.lon], coord) < 250]
            if len(ds) == 1:
                d = ds[0]
        if d is None:
            d = DiffDict()
            d.data["type"] = "node"
            d.data["id"] = f"-{public_id}"
            d.data["lat"], d.data["lon"] = coord
            old_data.append(d)
        else:
            old_node_ids.remove(d.data["id"])

        d[REF] = public_id
        d["office"] = "estate_agent"
        d["name"] = "Coldwell Banker"
        d["brand"] = "Coldwell Banker"
        d["brand:wikidata"] = "Q738853"
        d["brand:wikipedia"] = "en:Coldwell Banker"
        d["branch"] = branch
        d["operator"] = fixup_operator(nd["operator"][0])

        schedule = re.split(r"(?<=[0h])(?:\s+\||\s*,)?\s+(?=sáb|dom)", nd["schedule"].lower())
        schedule = [re.split(r"(?<=[a-z])\s*(?::|\bdas?\b|(?=\bencerr))\s*", x, maxsplit=1) for x in schedule]
        schedule = [
            f"{schedule_time(x[0], SCHEDULE_DAYS_MAPPING)} {schedule_time(x[1], SCHEDULE_HOURS_MAPPING)}"
            for x in schedule
            if len(x) == 2
        ]
        if schedule:
            d["opening_hours"] = "; ".join(schedule)
            d["source:opening_hours"] = "website"

        if phones := [format_phonenumber(x) for x in nd["phones"]]:
            d["contact:phone"] = ";".join(phones)
        else:
            tags_to_reset.add("contact:phone")
        if emails := nd["emails"]:
            d["contact:email"] = ";".join(emails)
        else:
            tags_to_reset.add("contact:email")
        d["website"] = nd["url"]
        d["contact:facebook"] = "coldwellbankerportugal"
        d["contact:youtube"] = "@coldwellbankerportugal387"
        d["contact:instagram"] = "coldwellbankerportugal"
        d["contact:linkedin"] = "https://www.linkedin.com/company/coldwellbankerportugal/"

        tags_to_reset.update({"phone", "mobile", "url", "contact:mobile", "contact:website"})

        d["source:contact"] = "website"

        if m := re.match(r"(.*)(\d{4})-(\d{3})\s+(.+)", nd["address"]):
            d["addr:postcode"] = f"{m[2]}-{m[3]}"
            d["addr:city"] = m[4].split(" - ")[-1]
            address = m[1]
        else:
            address = nd["address"]
        if not d["addr:street"] and not d["addr:place"] and not d["addr:suburb"] and not d["addr:housename"]:
            d["x-dld-addr"] = address.strip(", ")

        for key in tags_to_reset:
            if d[key]:
                d[key] = ""

    for d in old_data:
        if d.data["id"] in old_node_ids:
            d.kind = "del"

    old_data.sort(key=lambda d: d[REF])

    write_diff("Coldwell Banker", REF, old_data, osm=True)
