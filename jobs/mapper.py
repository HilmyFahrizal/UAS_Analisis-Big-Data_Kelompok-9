import sys
import csv

for row in csv.reader(sys.stdin):
    try:
        if len(row) < 8 or row[0] == "Invoice":
            continue
        invoice, stock, country = row[0], row[1], row[7]
        qty, price = float(row[3]), float(row[5])
        if invoice.startswith("C") or qty <= 0 or price <= 0:
            continue
        if not (len(stock) >= 5 and stock[:5].isdigit()):
            continue
        print("%s\t%.2f" % (country, qty * price))
    except ValueError:
        continue