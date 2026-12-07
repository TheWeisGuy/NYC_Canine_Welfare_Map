import sys

for line in sys.stdin:
    parts = line.strip().split("\t")
    if len(parts) == 6:
        print(parts[0] + "\t" + "|".join(parts[1:]))
