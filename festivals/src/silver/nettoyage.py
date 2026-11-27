from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    coalesce,
    col,
    concat_ws,
    lit,
    row_number,
    to_date,
    trim,
    when,
)
from pyspark.sql.window import Window

from src.config import settings


def nettoyer_lieux(df_bronze_lieux: DataFrame) -> DataFrame:
    """Nettoie et harmonise le référentiel des lieux."""
    return (
        df_bronze_lieux.withColumn("id_lieu", trim(col("id_lieu")))
        .withColumn("nom_lieu", trim(col("nom_lieu")))
        .withColumn("ville", trim(col("ville")))
        .withColumn("region", trim(col("region")))
        .withColumn("capacite_site", col("capacite_site").cast("int"))
        .filter(col("id_lieu").isNotNull() & (col("id_lieu") != ""))
        .dropDuplicates(["id_lieu"])
    )


def nettoyer_evenements(df_bronze_evenements: DataFrame, df_lieux_clean: DataFrame) -> DataFrame:
    """Nettoie les événements et contrôle la référence au lieu (sans perdre L999)."""
    lieux_valides = df_lieux_clean.select(col("id_lieu").alias("id_lieu_ref")).distinct()
    return (
        df_bronze_evenements.withColumn("id_evenement", trim(col("id_evenement")))
        .withColumn("nom_evenement", trim(col("nom_evenement")))
        .withColumn("categorie", trim(col("categorie")))
        .withColumn("date_debut", to_date(trim(col("date_debut")), "yyyy-MM-dd"))
        .withColumn("date_fin", to_date(trim(col("date_fin")), "yyyy-MM-dd"))
        .withColumn("id_lieu", trim(col("id_lieu")))
        .withColumn("capacite_max", col("capacite_max").cast("int"))
        .join(lieux_valides, col("id_lieu") == col("id_lieu_ref"), how="left")
        .withColumn(
            "statut_ref_lieu",
            when(col("id_lieu_ref").isNotNull(), lit("ok")).otherwise(lit("lieu_inconnu")),
        )
        .drop("id_lieu_ref")
        .filter(col("id_evenement").isNotNull() & (col("id_evenement") != ""))
        .dropDuplicates(["id_evenement"])
    )


def _parser_date_vente(col_date):
    """Harmonise les formats de date rencontrés dans billetterie.csv."""
    c = trim(col_date)
    return coalesce(
        to_date(c, "yyyy-MM-dd"),
        to_date(c, "dd/MM/yyyy"),
        to_date(c, "yyyy/MM/dd"),
    )


def preparer_billetterie_silver(
    df_bronze_bill: DataFrame, df_evenements_clean: DataFrame
) -> tuple[DataFrame, DataFrame]:
    """
    Harmonise les types, traite les doublons, signale les statuts et isole
    les lignes présentant des anomalies dans un DataFrame de rejets.
    """
    df_types = (
        df_bronze_bill.withColumn("id_vente", trim(col("id_vente")))
        .withColumn("id_evenement", trim(col("id_evenement")))
        .withColumn("date_vente_clean", _parser_date_vente(col("date_vente")))
        .withColumn("categorie_billet", trim(col("categorie_billet")))
        .withColumn("prix_unitaire_clean", trim(col("prix_unitaire")).cast("double"))
        .withColumn("quantite_clean", trim(col("quantite")).cast("double"))
        .withColumn("canal_vente", trim(col("canal_vente")))
        .withColumn("statut_nettoye", trim(col("statut")))
    )

    w_vente = Window.partitionBy("id_vente").orderBy(
        col("date_vente_clean").asc_nulls_last(),
        col("prix_unitaire_clean").desc_nulls_last(),
    )
    df_avec_rang = df_types.withColumn(
        "rang_doublon",
        when(
            col("id_vente").isNotNull() & (col("id_vente") != ""),
            row_number().over(w_vente),
        ).otherwise(lit(1)),
    )

    events_valides = df_evenements_clean.select(col("id_evenement").alias("id_ev_ref")).distinct()
    df_controle = (
        df_avec_rang.join(events_valides, col("id_evenement") == col("id_ev_ref"), how="left")
        .withColumn(
            "evenement_connu",
            when(col("id_ev_ref").isNotNull(), lit(True)).otherwise(lit(False)),
        )
        .drop("id_ev_ref")
    )

    df_motifs = (
        df_controle.withColumn(
            "m_doublon",
            when(col("rang_doublon") > 1, lit("doublon_id_vente")),
        )
        .withColumn(
            "m_id_vente",
            when(col("id_vente").isNull() | (col("id_vente") == ""), lit("id_vente_manquant")),
        )
        .withColumn(
            "m_date",
            when(col("date_vente_clean").isNull(), lit("date_vente_invalide_ou_manquante")),
        )
        .withColumn(
            "m_prix",
            when(col("prix_unitaire_clean").isNull(), lit("prix_manquant")).when(
                col("prix_unitaire_clean") <= 0, lit("prix_non_positif")
            ),
        )
        .withColumn(
            "m_quantite",
            when(col("quantite_clean").isNull(), lit("quantite_manquante")).when(
                col("quantite_clean") <= 0, lit("quantite_non_positive")
            ),
        )
        .withColumn(
            "m_evenement",
            when(~col("evenement_connu"), lit("evenement_inconnu")),
        )
        .withColumn(
            "m_statut",
            when(
                ~col("statut_nettoye").isin("validée", "annulée", "remboursée", "en_attente"),
                lit("statut_non_standard"),
            ),
        )
        .withColumn(
            "motif_rejet",
            concat_ws(
                " | ",
                col("m_doublon"),
                col("m_id_vente"),
                col("m_date"),
                col("m_prix"),
                col("m_quantite"),
                col("m_evenement"),
                col("m_statut"),
            ),
        )
    )

    df_rejets = df_motifs.filter(col("motif_rejet") != "").drop(
        "m_doublon",
        "m_id_vente",
        "m_date",
        "m_prix",
        "m_quantite",
        "m_evenement",
        "m_statut",
        "rang_doublon",
        "evenement_connu",
    )

    df_clean = (
        df_motifs.filter(col("motif_rejet") == "")
        .withColumn("quantite", col("quantite_clean").cast("int"))
        .withColumn("prix_unitaire", col("prix_unitaire_clean"))
        .withColumn("date_vente", col("date_vente_clean"))
        .withColumn(
            "est_transaction_validee",
            when(col("statut_nettoye") == "validée", lit(True)).otherwise(lit(False)),
        )
        .withColumn(
            "montant_brut",
            col("prix_unitaire") * col("quantite"),
        )
        .withColumn(
            "montant_ca_ligne",
            when(
                col("statut_nettoye") == "validée",
                col("prix_unitaire") * col("quantite"),
            ).otherwise(lit(0.0)),
        )
        .select(
            "id_vente",
            "id_evenement",
            "date_vente",
            "categorie_billet",
            "prix_unitaire",
            "quantite",
            "canal_vente",
            "statut_nettoye",
            "est_transaction_validee",
            "montant_brut",
            "montant_ca_ligne",
        )
    )

    return df_clean, df_rejets


def rapprocher_donnees_silver(
    df_ventes: DataFrame, df_evenements: DataFrame, df_lieux: DataFrame
) -> DataFrame:
    """Rapproche les ventes nettoyées, les événements et les lieux."""
    ev_sel = df_evenements.select(
        "id_evenement",
        "nom_evenement",
        col("categorie").alias("categorie_evenement"),
        "date_debut",
        "date_fin",
        "id_lieu",
        "capacite_max",
        "statut_ref_lieu",
    )
    lieux_sel = df_lieux.select(
        "id_lieu",
        "nom_lieu",
        "ville",
        "region",
        "capacite_site",
    )
    return (
        df_ventes.join(ev_sel, on="id_evenement", how="inner")
        .join(lieux_sel, on="id_lieu", how="left")
    )


def executer_silver(spark: SparkSession) -> dict[str, DataFrame]:
    """Lit Bronze, applique les règles Silver et écrit les tables Silver en Parquet."""
    settings.SILVER_DIR.mkdir(parents=True, exist_ok=True)

    df_b_bill = spark.read.parquet(str(settings.BRONZE_DIR / "billetterie"))
    df_b_ev = spark.read.parquet(str(settings.BRONZE_DIR / "evenements"))
    df_b_lieux = spark.read.parquet(str(settings.BRONZE_DIR / "lieux"))

    df_lieux_clean = nettoyer_lieux(df_b_lieux)
    df_ev_clean = nettoyer_evenements(df_b_ev, df_lieux_clean)
    df_bill_clean, df_rejets = preparer_billetterie_silver(df_b_bill, df_ev_clean)
    df_enrichies = rapprocher_donnees_silver(df_bill_clean, df_ev_clean, df_lieux_clean)

    df_lieux_clean.write.mode("overwrite").parquet(str(settings.SILVER_DIR / "lieux_clean"))
    df_ev_clean.write.mode("overwrite").parquet(str(settings.SILVER_DIR / "evenements_clean"))
    df_bill_clean.write.mode("overwrite").parquet(str(settings.SILVER_DIR / "billetterie_clean"))
    df_rejets.write.mode("overwrite").parquet(str(settings.SILVER_DIR / "rejets_billetterie"))
    df_enrichies.write.mode("overwrite").parquet(str(settings.SILVER_DIR / "ventes_enrichies"))

    return {
        "lieux_clean": df_lieux_clean,
        "evenements_clean": df_ev_clean,
        "billetterie_clean": df_bill_clean,
        "rejets_billetterie": df_rejets,
        "ventes_enrichies": df_enrichies,
    }