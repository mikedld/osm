#!/usr/bin/env python3
from datetime import UTC, datetime

from impl.common import DiffDict, distance, fetch_json_data, overpass_query, write_diff


def fetch_data():
    now = datetime.now(UTC)
    return fetch_json_data(
        "https://locky.westeurope.cloudapp.azure.com/api/v2/locker/public/cache/getAll?countryCode=PT",
        headers={
            "sourceId": "10",
            "sourceName": "Frontend service",
        },
        var_headers={"sourceDate": now.isoformat()},
    )


def format_day_ranges(days):
    day_names = ["Mo", "Tu", "We", "Th", "Fr", "Sa", "Su", "PH"]
    day_ranges = []
    patterns = (
        (set(range(7)), "Mo-Su"),
        (set(range(6)), "Mo-Sa"),
        (set(range(5)), "Mo-Fr"),
    )

    for pattern, label in patterns:
        if pattern.issubset(days):
            day_ranges.append(label)
            days.difference_update(pattern)

    remaining = sorted(days)
    while remaining:
        start = remaining.pop(0)
        end = start
        while remaining and remaining[0] == end + 1:
            end = remaining.pop(0)
        day_ranges.append(day_names[start] if start == end else f"{day_names[start]}-{day_names[end]}")

    return ",".join(day_ranges)


def process_opening_hours(schedule):
    day_groups = {
        "WEEKDAYS": {0, 1, 2, 3, 4},
        "MONDAY": {0},
        "TUESDAY": {1},
        "WEDNESDAY": {2},
        "THURSDAY": {3},
        "FRIDAY": {4},
        "SATURDAY": {5},
        "SUNDAY": {6},
        "HOLIDAYS": {7},
    }
    hours2days_map = {}

    for item in schedule:
        day = item["day"]
        if day not in day_groups:
            err_msg = f"Unknown days value: {day}"
            raise KeyError(err_msg)

        open_time = item["openTime"]
        close_time = item["closeTime"]
        if open_time is None and close_time is None:
            hours = "off"
        else:
            hours = f"{open_time[:5]}-{close_time[:5]}"
            if hours == "00:00-00:00":
                hours = "00:00-24:00"

        hours2days_map.setdefault(hours, set()).update(day_groups[day])

    ret = [f"{format_day_ranges(days)} {hours}" for hours, days in hours2days_map.items()]
    opening_hours = ";".join(ret)
    if opening_hours == "Mo-Su,PH 00:00-24:00":
        return "24/7"

    return opening_hours


if __name__ == "__main__":
    new_data = fetch_data()

    old_data = [
        DiffDict(e)
        for e in overpass_query(
            """
(
    nwr[amenity=parcel_locker](area.country);
);
"""
        )
    ]

    new_node_id = -10000
    matched_data = set()

    for nd in new_data:
        tags_to_reset = set()

        public_id = nd["id"]
        d = next((od for od in old_data if od["ref"] == public_id), None)
        if d is None:
            ds = [
                x
                for x in old_data
                if not x["ref"] and distance([x.lat, x.lon], [float(nd["latitude"]), float(nd["longitude"])]) < 100
            ]
            if len(ds) == 1:
                d = ds[0]
        if d is None:
            d = DiffDict()
            d.data["type"] = "node"
            d.data["id"] = str(new_node_id)
            d.data["lat"] = float(nd["latitude"])
            d.data["lon"] = float(nd["longitude"])
            old_data.append(d)
            new_node_id -= 1

        matched_data.add(d)
        d["amenity"] = "parcel_locker"
        d["name"] = "Locky"
        d["ref_name"] = nd["name"]
        d["note"] = nd["locationInfo"]
        d["capacity"] = nd["totalDoors"]
        d["ref"] = nd["depositPointId"]

        if nd["lockerType"] != "LOCKER":
            err_msg = f"Unknown locker type: {nd['lockerType']}"
            raise ValueError(err_msg)

        if "lockerDetails" in nd:
            d["addr:full"] = nd["lockerDetails"]["address"]
            d["addr:postcode"] = nd["lockerDetails"]["postalCode"]
            d["addr:city"] = nd["lockerDetails"]["city"]
            if "schedule" in nd["lockerDetails"]:
                d["opening_hours"] = process_opening_hours(nd["lockerDetails"]["schedule"])

        for key in tags_to_reset:
            if d[key]:
                d[key] = ""

    result = [d for d in old_data if d in matched_data]
    result.sort(key=lambda d: d["ref"])

    write_diff("Locky", "ref", result)
