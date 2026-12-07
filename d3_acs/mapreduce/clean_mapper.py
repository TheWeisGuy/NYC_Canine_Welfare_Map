import sys
import os

table = os.environ.get("TABLE")
mode = os.environ.get("MODE")


def count(name):
    sys.stderr.write("reporter:counter:" + table + "," + name + ",1\n")


for line in sys.stdin:
    line = line.strip()
    count("input_lines")

    if line.startswith("GEO_ID"):
        count("header")
        continue

    parts = line.split("|")
    if len(parts) != 3:
        count("rejected")
        if mode == "rejected":
            print("wrong_number_of_fields\t" + line)
        continue

    geo_id = parts[0]
    estimate = parts[1]
    moe = parts[2]

    if not geo_id.startswith("860Z200US"):
        count("not_zcta")
        continue

    zcta = geo_id[9:]

    reason = ""
    if len(zcta) != 5 or not zcta.isdigit():
        reason = "bad_zcta"
    elif not estimate.lstrip("-").isdigit():
        reason = "bad_estimate"
    elif not moe.lstrip("-").isdigit():
        reason = "bad_moe"

    if reason != "":
        count("rejected")
        if mode == "rejected":
            print(reason + "\t" + line)
        continue

    estimate = int(estimate)
    moe = int(moe)
    flags = []

    if estimate < 0:
        flags.append("est_code_" + str(estimate))
        estimate = None
    if moe < 0:
        flags.append("moe_code_" + str(moe))
        moe = None

    if table == "B19013" and estimate is not None and estimate >= 250001:
        flags.append("top_coded")
    if table == "B19013" and estimate is not None and estimate <= 2499:
        flags.append("bottom_coded")

    cv = "\\N"
    if estimate is not None and moe is not None:
        if estimate > 0:
            cv_value = (moe / 1.645) / estimate
            cv = str(round(cv_value, 4))
            if cv_value > 0.3:
                flags.append("high_cv")
        else:
            flags.append("zero_estimate")

    if estimate is None:
        estimate = "\\N"
    if moe is None:
        moe = "\\N"
    if len(flags) == 0:
        flags.append("ok")

    count("kept")
    if mode == "clean":
        print(zcta + "\t" + table + "\t" + str(estimate) + "\t" + str(moe) + "\t" + cv + "\t" + ",".join(flags))
