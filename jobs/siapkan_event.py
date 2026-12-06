"""
Menyiapkan event streaming (JSON Lines) dari dataset Online Retail II.

Aturan penyaringan sama dengan pembersihan Spark (analisis_batch.py):
bukan pembatalan, Quantity > 0, Price > 0, StockCode diawali 5 digit.
Event diurutkan menurut waktu transaksi agar dapat diputar ulang (replay)
seperti aliran nyata.

Contoh:
    python jobs/siapkan_event.py              # 200.000 event pertama
    python jobs/siapkan_event.py --maks 0     # semua event valid
"""
import argparse
import json
import os

import pandas as pd

ap = argparse.ArgumentParser()
ap.add_argument("--sumber", default="data/online_retail_II.csv")
ap.add_argument("--keluaran", default="data/event/transaksi.jsonl")
ap.add_argument("--maks", type=int, default=200000,
                help="jumlah event maksimum (0 = semua). Syarat UAS: minimal 100.000")
args = ap.parse_args()

df = pd.read_csv(args.sumber, dtype={"Invoice": str, "StockCode": str})
n_mentah = len(df)

df["InvoiceDate"] = pd.to_datetime(df["InvoiceDate"], errors="coerce")
df = df.dropna(subset=["Invoice", "StockCode", "InvoiceDate",
                       "Quantity", "Price", "Country"])
df = df.drop_duplicates()

valid = (
    ~df["Invoice"].str.startswith("C")
    & (df["Quantity"] > 0)
    & (df["Price"] > 0)
    & df["StockCode"].str.match(r"[0-9]{5}")
)
df = df[valid].copy()
df["Revenue"] = (df["Quantity"] * df["Price"]).round(2)
df = df.sort_values("InvoiceDate", kind="stable")
if args.maks > 0:
    df = df.head(args.maks)
df = df[["Invoice", "StockCode", "Quantity", "InvoiceDate", "Country", "Revenue"]]

os.makedirs(os.path.dirname(args.keluaran), exist_ok=True)
with open(args.keluaran, "w", encoding="utf-8", newline="\n") as f:
    for i, r in enumerate(df.itertuples(index=False), start=1):
        event = {
            "id_transaksi": f"{r.Invoice}-{i}",
            "waktu": r.InvoiceDate.strftime("%Y-%m-%dT%H:%M:%S"),
            "kategori": r.Country,
            "stockcode": r.StockCode,
            "kuantitas": int(r.Quantity),
            "nilai": float(r.Revenue),
        }
        f.write(json.dumps(event, ensure_ascii=False) + "\n")

print("Baris mentah            :", n_mentah)
print("Event ditulis           :", len(df))
print("Berkas                  :", args.keluaran)
print("Rentang waktu           :", df["InvoiceDate"].min(), "s.d.", df["InvoiceDate"].max())
print("Jumlah kategori (negara):", df["Country"].nunique())
print("Total nilai (GBP)       : %.2f" % df["Revenue"].sum())
if len(df) < 100000:
    print("PERINGATAN: kurang dari 100.000 event, belum memenuhi syarat UAS.")
print("Catat jumlah event dan total nilai untuk verifikasi di Cassandra.")
