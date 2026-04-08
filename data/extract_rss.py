import feedparser
import csv
from datetime import datetime
from transformers import pipeline

print("Loading BART classifier...")
classifier = pipeline("zero-shot-classification", model="facebook/bart-large-mnli")
print("Model loaded!")

CATEGORIES = ["politics", "economy", "technology", "health", "climate", "sports", "entertainment", "general"]

def detect_category(title):
    try:
        result = classifier(title, CATEGORIES, hypothesis_template="This text is about {}.")
        return result["labels"][0]
    except:
        return "general"

FEEDS = {
    "BBC":          "https://feeds.bbci.co.uk/news/world/rss.xml",
    "France24":     "https://www.france24.com/fr/rss",
    "Le Monde":     "https://www.lemonde.fr/rss/une.xml",
    "Al Jazeera":   "https://www.aljazeera.com/xml/rss/all.xml",
    "TechCrunch":   "https://techcrunch.com/feed/",
    "TheVerge":     "https://www.theverge.com/rss/index.xml",
    "ScienceDaily": "https://www.sciencedaily.com/rss/top/science.xml",
    "Guardian":     "https://www.theguardian.com/world/rss",
}

resultats = []

for source, url in FEEDS.items():
    print(f"\nExtracting {source}...")
    try:
        feed = feedparser.parse(url)
        count = 0
        for entry in feed.entries[:15]:
            title = getattr(entry, "title", "")
            if len(title) < 15:
                continue
            if "http" in title or title.count(".") > 3:
                continue
            published = ""
            if hasattr(entry, "published_parsed") and entry.published_parsed:
                published = datetime(*entry.published_parsed[:6]).strftime("%Y-%m-%d %H:%M:%S")
            else:
                published = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            category = detect_category(title)
            print(f"  [{category}] {title[:65]}")
            resultats.append({
                "id":           len(resultats) + 1,
                "title":        title,
                "source":       source,
                "source_type":  "rss",
                "category":     category,
                "country":      "FR" if source in ["Le Monde", "France24"] else "US",
                "published_at": published,
                "views":        0
            })
            count += 1
        print(f"  {source} : {count} articles")
    except Exception as e:
        print(f"  {source} : ERROR - {e}")

if resultats:
    import os
    os.makedirs("C:/projets/trendpulse/data", exist_ok=True)
    with open("C:/projets/trendpulse/data/rss.csv", "w", newline="", encoding="utf-8-sig") as f:
        writer = csv.DictWriter(f, fieldnames=resultats[0].keys())
        writer.writeheader()
        writer.writerows(resultats)
    print(f"\nTotal : {len(resultats)} articles saved in rss.csv")