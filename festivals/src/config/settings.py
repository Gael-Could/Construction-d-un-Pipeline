from pathlib import Path

# Racine du projet calculée à partir de src/config/settings.py
BASE_DIR = Path(__file__).resolve().parents[2]

DATA_DIR = BASE_DIR / "data"
RAW_DIR = DATA_DIR / "raw"
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"

LOGS_DIR = BASE_DIR / "logs"
RAPPORT_PATH = BASE_DIR / "rapport" / "rapport.tex"

RAW_FILES = {
    "billetterie": RAW_DIR / "billetterie.csv",
    "evenements": RAW_DIR / "evenements.json",
    "lieux": RAW_DIR / "lieux.csv",
}

APP_NAME = "TP8_Festivals_Medallion"
SOURCE_SYSTEMS = {
    "billetterie": "plateforme_billetterie",
    "evenements": "referentiel_evenements",
    "lieux": "referentiel_lieux",
}