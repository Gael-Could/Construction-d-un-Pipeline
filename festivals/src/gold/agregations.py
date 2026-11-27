from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import (
    coalesce,
    col,
    count,
    countDistinct,
    round as spark_round,
    sum as spark_sum,
    when,
)

from src.config import settings


def construire_kpi_evenements(df_ventes_enrichies: DataFrame) -> DataFrame:
    """Calcule les KPI financiers, de volume et de remplissage par événement."""
    agg_df = (
        df_ventes_enrichies.groupBy(
            "id_evenement",
            "nom_evenement",
            "categorie_evenement",
            "date_debut",
            "date_fin",
            "id_lieu",
            "nom_lieu",
            "ville",
            "region",
            "statut_ref_lieu",
            "capacite_max",
            "capacite_site",
        )
        .agg(
            count("id_vente").alias("nb_transactions"),
            countDistinct("id_vente").alias("nb_ventes_uniques"),
            spark_sum("montant_brut").alias("ca_brut"),
            spark_sum("montant_ca_ligne").alias("ca_valide"),
            spark_sum("quantite").alias("billets_total"),
            spark_sum(
                when(col("est_transaction_validee"), col("quantite")).otherwise(0)
            ).alias("billets_valides"),
            spark_sum(
                when(col("statut_nettoye") == "annulée", col("quantite")).otherwise(0)
            ).alias("billets_annules"),
            spark_sum(
                when(col("statut_nettoye") == "remboursée", col("quantite")).otherwise(0)
            ).alias("billets_rembourses"),
        )
    )

    capacite_ref = coalesce(col("capacite_max").cast("double"), col("capacite_site").cast("double"))

    return (
        agg_df.withColumn("ca_brut", spark_round(col("ca_brut").cast("double"), 2))
        .withColumn("ca_valide", spark_round(col("ca_valide").cast("double"), 2))
        .withColumn(
            "panier_moyen_valide",
            when(
                col("billets_valides") > 0,
                spark_round(col("ca_valide") / col("billets_valides"), 2),
            ).otherwise(0.0),
        )
        .withColumn(
            "taux_annulation_remboursement",
            when(
                col("billets_total") > 0,
                spark_round(
                    ((col("billets_annules") + col("billets_rembourses")) / col("billets_total")) * 100,
                    2,
                ),
            ).otherwise(0.0),
        )
        .withColumn(
            "taux_remplissage_pct",
            when(
                capacite_ref.isNotNull() & (capacite_ref > 0),
                spark_round((col("billets_valides") / capacite_ref) * 100, 2),
            ),
        )
        .orderBy(col("ca_valide").desc())
    )


def construire_kpi_lieux_regions(df_ventes_enrichies: DataFrame) -> DataFrame:
    """Agrège les performances par région, ville et lieu."""
    lieu_libelle = coalesce(col("nom_lieu"), col("id_lieu"))
    ville_libelle = coalesce(col("ville"), col("statut_ref_lieu"))
    region_libelle = coalesce(col("region"), col("statut_ref_lieu"))

    agg_df = (
        df_ventes_enrichies.withColumn("lieu_libelle", lieu_libelle)
        .withColumn("ville_libelle", ville_libelle)
        .withColumn("region_libelle", region_libelle)
        .groupBy(
            "region_libelle",
            "ville_libelle",
            "id_lieu",
            "lieu_libelle",
            "statut_ref_lieu",
        )
        .agg(
            countDistinct("id_evenement").alias("nb_evenements"),
            count("id_vente").alias("nb_transactions"),
            spark_sum("montant_brut").alias("ca_brut"),
            spark_sum("montant_ca_ligne").alias("ca_valide"),
            spark_sum("quantite").alias("billets_total"),
            spark_sum(
                when(col("est_transaction_validee"), col("quantite")).otherwise(0)
            ).alias("billets_valides"),
        )
    )

    return (
        agg_df.withColumn("ca_brut", spark_round(col("ca_brut"), 2))
        .withColumn("ca_valide", spark_round(col("ca_valide"), 2))
        .orderBy(col("ca_valide").desc())
    )


def construire_kpi_canaux_categories(df_ventes_enrichies: DataFrame) -> DataFrame:
    """Analyse les ventes par canal de vente et catégorie de billet."""
    agg_df = df_ventes_enrichies.groupBy("canal_vente", "categorie_billet").agg(
        count("id_vente").alias("nb_transactions"),
        spark_sum("montant_brut").alias("ca_brut"),
        spark_sum("montant_ca_ligne").alias("ca_valide"),
        spark_sum("quantite").alias("billets_total"),
        spark_sum(
            when(col("est_transaction_validee"), col("quantite")).otherwise(0)
        ).alias("billets_valides"),
    )

    return (
        agg_df.withColumn("ca_brut", spark_round(col("ca_brut"), 2))
        .withColumn("ca_valide", spark_round(col("ca_valide"), 2))
        .withColumn(
            "prix_moyen_valide",
            when(
                col("billets_valides") > 0,
                spark_round(col("ca_valide") / col("billets_valides"), 2),
            ).otherwise(0.0),
        )
        .orderBy(col("ca_valide").desc())
    )


def construire_kpi_quotidien(df_ventes_enrichies: DataFrame) -> DataFrame:
    """Produit la série temporelle journalière du CA et des volumes."""
    agg_df = df_ventes_enrichies.groupBy("date_vente").agg(
        count("id_vente").alias("nb_transactions"),
        spark_sum("montant_brut").alias("ca_brut"),
        spark_sum("montant_ca_ligne").alias("ca_valide"),
        spark_sum("quantite").alias("billets_total"),
        spark_sum(
            when(col("est_transaction_validee"), col("quantite")).otherwise(0)
        ).alias("billets_valides"),
    )

    return (
        agg_df.withColumn("ca_brut", spark_round(col("ca_brut"), 2))
        .withColumn("ca_valide", spark_round(col("ca_valide"), 2))
        .orderBy("date_vente")
    )


def executer_gold(spark: SparkSession) -> dict[str, DataFrame]:
    """Lit Silver (`ventes_enrichies`), calcule les tables Gold et les écrit en Parquet."""
    settings.GOLD_DIR.mkdir(parents=True, exist_ok=True)

    df_ventes_enrichies = spark.read.parquet(str(settings.SILVER_DIR / "ventes_enrichies"))

    df_ev = construire_kpi_evenements(df_ventes_enrichies)
    df_lieux = construire_kpi_lieux_regions(df_ventes_enrichies)
    df_canaux = construire_kpi_canaux_categories(df_ventes_enrichies)
    df_quotidien = construire_kpi_quotidien(df_ventes_enrichies)

    df_ev.write.mode("overwrite").parquet(str(settings.GOLD_DIR / "kpi_evenements"))
    df_lieux.write.mode("overwrite").parquet(str(settings.GOLD_DIR / "kpi_lieux_regions"))
    df_canaux.write.mode("overwrite").parquet(str(settings.GOLD_DIR / "kpi_canaux_categories"))
    df_quotidien.write.mode("overwrite").parquet(str(settings.GOLD_DIR / "kpi_quotidien"))

    return {
        "kpi_evenements": df_ev,
        "kpi_lieux_regions": df_lieux,
        "kpi_canaux_categories": df_canaux,
        "kpi_quotidien": df_quotidien,
    }