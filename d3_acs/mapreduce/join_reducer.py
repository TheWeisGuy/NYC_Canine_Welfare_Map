import sys


def output(zcta, pop, income):
    status = "both"
    if pop is None:
        pop = ["\\N", "\\N", "\\N", "missing"]
        status = "income_only"
    if income is None:
        income = ["\\N", "\\N", "\\N", "missing"]
        status = "pop_only"
    print(zcta + "\t" + "\t".join(pop) + "\t" + "\t".join(income) + "\t" + status)


current = None
pop = None
income = None

for line in sys.stdin:
    zcta, value = line.strip().split("\t")
    parts = value.split("|")

    if zcta != current:
        if current is not None:
            output(current, pop, income)
        current = zcta
        pop = None
        income = None

    if parts[0] == "B01003":
        pop = parts[1:]
    else:
        income = parts[1:]

if current is not None:
    output(current, pop, income)
