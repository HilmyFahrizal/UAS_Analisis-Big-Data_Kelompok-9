import sys

current, total = None, 0.0
for line in sys.stdin:
    parts = line.rstrip("\r\n").split("\t")
    if len(parts) != 2:
        continue
    key, val = parts[0], float(parts[1])
    if key != current:
        if current is not None:
            print("%s\t%.2f" % (current, total))
        current, total = key, 0.0
    total += val
if current is not None:
    print("%s\t%.2f" % (current, total))