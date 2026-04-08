# TrendPulse — Real-time News Trend Analysis

> Pipeline de données massive pour l'analyse en temps réel des tendances de l'actualité mondiale  
> **Technologies :** Python · Apache Spark Streaming · Scala · BART · PostgreSQL · PowerBI

---

## Aperçu

TrendPulse extrait automatiquement les actualités depuis 8 sources RSS internationales, catégorise chaque article grâce au modèle d'IA BART, calcule des scores de tendance via Spark Streaming, stocke les résultats dans PostgreSQL et les visualise dans un dashboard PowerBI interactif.
Sources RSS (8 flux)
↓
Python + BART (extraction + catégorisation)
↓
Apache Spark Streaming (nettoyage + transformation + trend score)
↓
PostgreSQL (articles + trend_scores + country_coverage)
↓
BART Summary + PowerBI Dashboard

---

## Prérequis

| Outil | Version | Lien |
|---|---|---|
| Java (JDK) | 11 | https://adoptium.net |
| Scala | 2.12.18 | https://www.scala-lang.org |
| sbt | 1.9.7 | https://www.scala-sbt.org |
| Python | 3.11+ | https://www.python.org |
| PostgreSQL | 17 | https://www.postgresql.org |
| PowerBI Desktop | Latest | https://powerbi.microsoft.com |

---

## Installation

### 1. Cloner le projet

```bash
git clone https://github.com/votre-username/trendpulse.git
cd trendpulse
```

### 2. Installer les dépendances Python

```bash
pip install feedparser transformers torch requests schedule psycopg2-binary
```

### 3. Configurer Hadoop (Windows uniquement)

```powershell
mkdir C:\hadoop\bin
```

Ajouter dans le profil PowerShell :
```powershell
$env:HADOOP_HOME = "C:\hadoop"
$env:PATH = "C:\Users\DELL\AppData\Local\Programs\Eclipse Adoptium\jdk-11.0.30.7-hotspot\bin;" + $env:PATH
```

### 4. Configurer PostgreSQL

```sql
CREATE DATABASE trendpulse;

CREATE TABLE articles (
    id VARCHAR, title TEXT, source VARCHAR,
    source_type VARCHAR, category VARCHAR,
    country VARCHAR, published_at VARCHAR,
    views VARCHAR, hour INTEGER,
    day_of_week INTEGER, title_length INTEGER,
    is_breaking BOOLEAN,
    inserted_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE trend_scores (
    word VARCHAR, category VARCHAR,
    frequency BIGINT, source_count BIGINT,
    trend_score BIGINT
);

CREATE TABLE country_coverage (
    country VARCHAR, rss_count BIGINT,
    gdelt_count BIGINT, total_coverage BIGINT
);
```

### 5. Configurer le mot de passe

Dans `Main.scala` et `Streaming.scala` :
```scala
jdbcProps.setProperty("password", "VOTRE_MOT_DE_PASSE")
```

---

## Structure du projet
trendpulse/
├── build.sbt
├── project/build.properties
├── src/main/scala/com/trendpulse/
│   ├── Main.scala
│   └── Streaming.scala
└── data/
├── extract_rss.py
├── extract_gdelt.py
├── summarize.py
├── scheduler.py
├── input/
└── output/

---

## Lancement

### Mode Batch

```bash
python data/extract_rss.py
python data/extract_gdelt.py
sbt run
```

### Mode Streaming — 2 terminaux

Terminal 1 :
```bash
python data/scheduler.py
```

Terminal 2 :
```bash
sbt "runMain Streaming"
```

---

## Sources de données

| Source | Langue | Spécialité | Articles/cycle |
|---|---|---|---|
| BBC | Anglais | Actualité mondiale | 15 |
| Al Jazeera | Anglais | Moyen-Orient | 15 |
| France24 | Français | Actualité mondiale | 15 |
| Le Monde | Français | Actualité française | 15 |
| TechCrunch | Anglais | Technologie | 15 |
| TheVerge | Anglais | Technologie | 10 |
| ScienceDaily | Anglais | Science/Santé | 15 |
| Guardian | Anglais | Environnement | 15 |
| GDELT | Multi | Géopolitique (jointure) | 100 |

---

## Pipeline Spark

| Étape | Description |
|---|---|
| STEP 1 | Ingestion RSS + GDELT |
| STEP 2 | Nettoyage |
| STEP 3 | Nouveaux attributs (hour, day_of_week, is_breaking) |
| STEP 4 | Jointure RSS + GDELT par pays |
| STEP 5 | Trend Score = fréquence × source_count |
| STEP 6 | Stockage PostgreSQL |
| STEP 7 | Résumé IA BART |

---

## Trend Score
trend_score = fréquence × nombre_de_sources

---

## Catégories BART

`politics` · `economy` · `technology` · `health` · `climate` · `sports` · `entertainment` · `general`

---

## PowerBI

- Serveur : `localhost` · Port : `5432` · Base : `trendpulse`
- Tables : `articles`, `trend_scores`, `country_coverage`

---

## Problèmes connus

| Problème | Solution |
|---|---|
| `winutils.exe` manquant | Télécharger depuis cdarlint/winutils |
| Java 25 incompatible | Utiliser Java 11 |
| Encodage français | `utf-8-sig` dans Python |
| PostgreSQL auth failed | `pg_hba.conf` → `trust` |

---

## Auteur

Projet réalisé dans le cadre du module **Data Pipeline avec Scala et Spark** — 2025-2026
