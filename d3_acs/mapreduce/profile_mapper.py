import sys

for line in sys.stdin:
    line = line.strip()
    if line == "":
        continue

    if line.startswith("GEO_ID"):
        print("header_rows\t1")
        continue

    print("total_rows\t1")
    parts = line.split("|")

    if len(parts) != 3:
        print("bad_rows\t1")
        continue

    geo_id = parts[0]
    estimate = parts[1]
    moe = parts[2]

    print("geo_level_" + geo_id[0:3] + "\t1")
    print("geo_id_" + geo_id + "\t1")

    if not geo_id.startswith("860Z200US"):
        continue

    print("zcta_rows\t1")

    if len(geo_id) != 14:
        print("zcta_bad_code\t1")

    for name, value in [("estimate", estimate), ("moe", moe)]:
        if value == "":
            print(name + "_missing\t1")
        elif not value.lstrip("-").isdigit():
            print(name + "_not_number\t1")
        elif int(value) < 0:
            print(name + "_census_code_" + value + "\t1")
        else:
            print(name + "_valid\t1")
            print(name + "_min\t" + value)
            print(name + "_max\t" + value)
            if int(value) == 0:
                print(name + "_zero\t1")
