from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import current_timestamp, lit
from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from src.config import settings


# Définition des colonnes attendues pour le fichier CSV des ventes de billets 
def schema_billetterie() -> StructType:
    """Schéma explicite de lecture brute pour billetterie.csv."""
    return StructType(
        [
            StructField("id_vente", StringType(), True),
            StructField("id_evenement", StringType(), True),
            StructField("date_vente", StringType(), True),
            StructField("categorie_billet", StringType(), True),
            StructField("prix_unitaire", StringType(), True),
            StructField("quantite", StringType(), True),
            StructField("canal_vente", StringType(), True),
            StructField("statut", StringType(), True),
        ]
    )


# Définition de la structure attendue du fichier JSON des événements, avec la capacité maximale en entier
def schema_evenements() -> StructType:
    """Schéma explicite de lecture brute pour evenements.json."""
    return StructType(
        [
            StructField("id_evenement", StringType(), True),
            StructField("nom_evenement", StringType(), True),
            StructField("categorie", StringType(), True),
            StructField("date_debut", StringType(), True),
            StructField("date_fin", StringType(), True),
            StructField("id_lieu", StringType(), True),
            StructField("capacite_max", IntegerType(), True),
        ]
    )


# Définition de la structure du fichier CSV des lieux, avec la capacité du site en entier
def schema_lieux() -> StructType:
    """Schéma explicite de lecture brute pour lieux.csv."""
    return StructType(
        [
            StructField("id_lieu", StringType(), True),
            StructField("nom_lieu", StringType(), True),
            StructField("ville", StringType(), True),
            StructField("region", StringType(), True),
            StructField("capacite_site", IntegerType(), True),
        ]
    )


# Ajoute de 3trois colonnes de suivi (date d'import, nom du fichier et origine) pour garder la trace de l'ingestion
def _ajouter_metadonnees(df: DataFrame, nom_fichier: str, systeme_source: str) -> DataFrame:
    """Ajoute les métadonnées techniques d'ingestion sans modifier les colonnes métier."""
    return (
        df.withColumn("date_ingestion", current_timestamp())
        .withColumn("fichier_source", lit(nom_fichier))
        .withColumn("systeme_source", lit(systeme_source))
    )


# Chargement CSV de billetterie et ajout des métadonnées de Bronze
def ingerer_billetterie(spark: SparkSession) -> DataFrame:
    """Lit billetterie.csv avec contrôle de schéma et écrit en Bronze (Parquet)."""
    chemin_source = settings.RAW_FILES["billetterie"]
    df_brut = (
        spark.read.option("header", "true")
        .option("encoding", "UTF-8")
        .schema(schema_billetterie())
        .csv(str(chemin_source))
    )
    df_bronze = _ajouter_metadonnees(
        df_brut,
        nom_fichier=chemin_source.name,
        systeme_source=settings.SOURCE_SYSTEMS["billetterie"],
    )
    cible = settings.BRONZE_DIR / "billetterie"
    df_bronze.write.mode("overwrite").parquet(str(cible))
    return df_bronze


# Chargement de JSON des  en ajoutant des métadonnées dans Bronze
def ingerer_evenements(spark: SparkSession) -> DataFrame:
    """Lit evenements.json avec contrôle de schéma et écrit en Bronze (Parquet)."""
    chemin_source = settings.RAW_FILES["evenements"]
    df_brut = (
        spark.read.option("multiLine", "true")
        .option("encoding", "UTF-8")
        .schema(schema_evenements())
        .json(str(chemin_source))
    )
    df_bronze = _ajouter_metadonnees(
        df_brut,
        nom_fichier=chemin_source.name,
        systeme_source=settings.SOURCE_SYSTEMS["evenements"],
    )
    cible = settings.BRONZE_DIR / "evenements"
    df_bronze.write.mode("overwrite").parquet(str(cible))
    return df_bronze


# Chargement de CSV des lieux et ajout des métadonnées dans Bronze
def ingerer_lieux(spark: SparkSession) -> DataFrame:
    """Lit lieux.csv avec contrôle de schéma et écrit en Bronze (Parquet)."""
    chemin_source = settings.RAW_FILES["lieux"]
    df_brut = (
        spark.read.option("header", "true")
        .option("encoding", "UTF-8")
        .schema(schema_lieux())
        .csv(str(chemin_source))
    )
    df_bronze = _ajouter_metadonnees(
        df_brut,
        nom_fichier=chemin_source.name,
        systeme_source=settings.SOURCE_SYSTEMS["lieux"],
    )
    cible = settings.BRONZE_DIR / "lieux"
    df_bronze.write.mode("overwrite").parquet(str(cible))
    return df_bronze


# Ingestion complète des trois sources vers le dossier Bronze et renvoie leurs DataFrames
def executer_bronze(spark: SparkSession) -> dict[str, DataFrame]:
    """Exécute l'ingestion des trois sources vers la couche Bronze."""
    settings.BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    return {
        "billetterie": ingerer_billetterie(spark),
        "evenements": ingerer_evenements(spark),
        "lieux": ingerer_lieux(spark),
    }