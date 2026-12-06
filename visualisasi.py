import os
import pandas as pd
import matplotlib.pyplot as plt

os.makedirs("gambar", exist_ok=True)

# Q1: pendapatan per negara (top 10)
neg = pd.read_csv("hasil/pendapatan_per_negara.csv")
plt.figure(figsize=(9, 5))
plt.barh(neg["Country"][::-1], neg["total_pendapatan"][::-1] / 1e6, color="#2a6f97")
plt.xlabel("Total pendapatan (juta GBP)")
plt.title("10 negara dengan pendapatan terbesar")
plt.tight_layout()
plt.savefig("gambar/q1_negara.png", dpi=150)
plt.close()

# Q2: tren pendapatan bulanan
bln = pd.read_csv("hasil/pendapatan_bulanan.csv")
plt.figure(figsize=(11, 5))
plt.plot(bln["bulan"], bln["total_pendapatan"] / 1e6, marker="o", color="#2a6f97")
plt.xticks(rotation=60)
plt.ylabel("Total pendapatan (juta GBP)")
plt.title("Tren pendapatan bulanan")
plt.grid(alpha=0.3)
plt.tight_layout()
plt.savefig("gambar/q2_bulanan.png", dpi=150)
plt.close()

# Q3: produk paling sering dibatalkan
bt = pd.read_csv("hasil/produk_dibatalkan.csv")
bt["label"] = bt["Description"].fillna(bt["StockCode"].astype(str)).str.slice(0, 35)
plt.figure(figsize=(10, 5))
plt.barh(bt["label"][::-1], bt["qty_dibatalkan"][::-1], color="#c1440e")
plt.xlabel("Jumlah unit dibatalkan")
plt.title("10 produk dengan pembatalan terbanyak")
plt.tight_layout()
plt.savefig("gambar/q3_batal.png", dpi=150)
plt.close()
print("Selesai, lihat folder gambar/")

rfm = pd.read_csv("hasil/rfm_profil.csv")
fig, ax = plt.subplots(1, 2, figsize=(11, 4.5))
ax[0].bar(rfm["cluster"].astype(str), rfm["jumlah_pelanggan"], color="#2a6f97")
ax[0].set_title("Jumlah pelanggan per klaster"); ax[0].set_xlabel("Klaster")
ax[1].bar(rfm["cluster"].astype(str), rfm["total_monetary"] / 1e6, color="#c1440e")
ax[1].set_title("Total belanja per klaster (juta GBP)"); ax[1].set_xlabel("Klaster")
plt.tight_layout()
plt.savefig("gambar/q4_rfm.png", dpi=150)