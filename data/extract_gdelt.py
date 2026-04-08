import requests
import csv
import zipfile
import io
from datetime import datetime

print("Fetching latest GDELT file...")

try:
    resp = requests.get("http://data.gdeltproject.org/gdeltv2/lastupdate.txt", timeout=10)
    csv_url = resp.text.strip().split("\n")[0].split()[-1]
    print(f"File: {csv_url}")

    data = requests.get(csv_url, timeout=60).content
    resultats = []

    with zipfile.ZipFile(io.BytesIO(data)) as z:
        with z.open(z.namelist()[0]) as f:
            reader = csv.reader(io.TextIOWrapper(f, encoding="utf-8"), delimiter="\t")
            for i, row in enumerate(reader):
                if i >= 500:
                    break
                if len(row) < 61:
                    continue
                url_col = row[60] if row[60] else ""
                if not url_col or not url_col.startswith("http"):
                    continue
                parts = url_col.rstrip("/").split("/")
                title = parts[-1].replace("-", " ").replace("_", " ").strip()
                if len(title) < 15 or len(title.split()) < 3:
                    continue
                if any(c.isdigit() for c in title[:5]):
                    continue
                try:
                    date_str = row[1]
                    published = f"{date_str[:4]}-{date_str[4:6]}-{date_str[6:8]} {date_str[8:10]}:{date_str[10:12]}:00"
                except:
                    published = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

                country = row[7][:2].upper() if len(row) > 7 and len(row[7]) >= 2 else "UN"

                resultats.append({
                    "id":           len(resultats) + 1,
                    "title":        title,
                    "source":       "GDELT",
                    "source_type":  "gdelt",
                    "category":     "general",
                    "country":      country,
                    "published_at": published,
                    "views":        0
                })

    if resultats:
        import os
        os.makedirs("C:/projets/trendpulse/data", exist_ok=True)
        with open("C:/projets/trendpulse/data/gdelt.csv", "w", newline="", encoding="utf-8-sig") as f:
            writer = csv.DictWriter(f, fieldnames=resultats[0].keys())
            writer.writeheader()
            writer.writerows(resultats)
        print(f"Total : {len(resultats)} events saved in gdelt.csv")
    else:
        print("No valid articles found in GDELT")

except Exception as e:
    print(f"GDELT ERROR: {e}")