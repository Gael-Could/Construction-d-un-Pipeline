from pyspark.sql.functions import col, sum as spark_sum

df_b_bill = spark.read.parquet(str(settings.BRONZE_DIR / "billetterie"))
df_s_clean = spark.read.parquet(str(settings.SILVER_DIR / "billetterie_clean"))
df_s_rej = spark.read.parquet(str(settings.SILVER_DIR / "rejets_billetterie"))
df_s_enrich = spark.read.parquet(str(settings.SILVER_DIR / "ventes_enrichies"))

df_g_ev = spark.read.parquet(str(settings.GOLD_DIR / "kpi_evenements"))
df_g_lieux = spark.read.parquet(str(settings.GOLD_DIR / "kpi_lieux_regions"))
df_g_canaux = spark.read.parquet(str(settings.GOLD_DIR / "kpi_canaux_categories"))
df_g_quot = spark.read.parquet(str(settings.GOLD_DIR / "kpi_quotidien"))

b_count = df_b_bill.count()
s_clean_count = df_s_clean.count()
s_rej_count = df_s_rej.count()
s_enrich_count = df_s_enrich.count()

ca_silver = round(df_s_enrich.agg(spark_sum("montant_ca_ligne")).collect()[0][0] or 0.0, 2)
ca_gold_ev = round(df_g_ev.agg(spark_sum("ca_valide")).collect()[0][0] or 0.0, 2)
ca_gold_lieux = round(df_g_lieux.agg(spark_sum("ca_valide")).collect()[0][0] or 0.0, 2)
ca_gold_canaux = round(df_g_canaux.agg(spark_sum("ca_valide")).collect()[0][0] or 0.0, 2)
ca_gold_quot = round(df_g_quot.agg(spark_sum("ca_valide")).collect()[0][0] or 0.0, 2)

print(f"Bronze billetterie : {b_count}")
print(f"Silver clean + rejets : {s_clean_count} + {s_rej_count} = {s_clean_count + s_rej_count} (enrichies: {s_enrich_count})")
print(f"CA validé Silver : {ca_silver}")
print(f"CA validé Gold (ev / lieux / canaux / quot) : {ca_gold_ev} / {ca_gold_lieux} / {ca_gold_canaux} / {ca_gold_quot}")