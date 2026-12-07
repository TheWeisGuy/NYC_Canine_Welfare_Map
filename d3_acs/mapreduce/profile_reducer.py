import sys

current_key = None
count = 0
low = None
high = None
geo_count = 0
dup_count = 0


def finish(key, count, low, high):
    global geo_count, dup_count
    if key.startswith("geo_id_"):
        geo_count += 1
        if count > 1:
            dup_count += 1
    elif key.endswith("_min"):
        print(key + "\t" + str(low))
    elif key.endswith("_max"):
        print(key + "\t" + str(high))
    else:
        print(key + "\t" + str(count))


for line in sys.stdin:
    key, value = line.strip().split("\t")

    if key != current_key:
        if current_key is not None:
            finish(current_key, count, low, high)
        current_key = key
        count = 0
        low = None
        high = None

    number = int(value)
    count += 1
    if low is None or number < low:
        low = number
    if high is None or number > high:
        high = number

if current_key is not None:
    finish(current_key, count, low, high)

print("distinct_geo_ids\t" + str(geo_count))
print("duplicate_geo_ids\t" + str(dup_count))
