
import os
import argparse
from datetime import datetime, timezone

import redis

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    to_date,
    sum as spark_sum,
    min as spark_min,
    max as spark_max,
    lit,
    countDistinct,
    first,
    current_timestamp
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType
)


CHEMIN_VENTES = "/data/parquet/ventes"
CHEMIN_QUOTIDIEN = "/data/parquet/ventes_par_jour"
CHEMIN_PRODUIT_MAGASIN = "/data/parquet/vitesses_produit_magasin"


def main():
    parser = argparse.ArgumentParser(
        description="Calcul des vitesses de vente par lot"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Teste le calcul sans modifier Redis"
    )
    args = parser.parse_args()

    # Spark en mode local : aucune dépendance au worker
    spark = (
        SparkSession.builder
        .appName("CalculVitessesVente")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # Structure des messages Kafka
    schema = StructType([
        StructField("vente_id", StringType(), True),
        StructField("lot_id", StringType(), True),
        StructField("produit_ref", StringType(), True),
        StructField("magasin", StringType(), True),
        StructField("quantite", IntegerType(), True),
        StructField("horodatage", StringType(), True)
    ])

    try:
        print("Lecture de l'historique Kafka...")

        kafka_df = (
            spark.read
            .format("kafka")
            .option("kafka.bootstrap.servers", "kafka:9092")
            .option("subscribe", "ventes")
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .option("failOnDataLoss", "false")
            .load()
        )

        # Extraction et nettoyage des ventes
        ventes = (
            kafka_df
            .select(
                from_json(
                    col("value").cast("string"),
                    schema
                ).alias("v")
            )
            .select("v.*")
            .filter(
                col("vente_id").isNotNull()
                & col("lot_id").isNotNull()
                & col("quantite").isNotNull()
                & col("horodatage").isNotNull()
            )
            .withColumn(
                "date_vente",
                to_date(to_timestamp(col("horodatage")))
            )
            .filter(col("date_vente").isNotNull())
            # Élimination des doublons
            .dropDuplicates(["vente_id"])
        )

        print("Agrégation des ventes par lot...")

        vitesses = (
            ventes
            .groupBy("lot_id")
            .agg(
                spark_sum("quantite").alias("quantite_vendue"),
                countDistinct("date_vente").alias("jours_actifs"),
                first(
                    "produit_ref",
                    ignorenulls=True
                ).alias("produit_ref"),
                first(
                    "magasin",
                    ignorenulls=True
                ).alias("magasin")
            )
            .withColumn(
                "vitesse_moyenne_jour",
                col("quantite_vendue") / col("jours_actifs")
            )
            .withColumn(
                "date_calcul",
                current_timestamp()
            )
        )

        # Les ventes nettoyées servent à plusieurs calculs : on les garde en mémoire
        ventes.cache()

        # Archive des ventes brutes (sans doublon), découpée par jour et par magasin.
        # Écrasement dynamique : seuls les jours relus depuis Kafka sont remplacés, les
        # jours plus anciens déjà archivés (et peut-être expirés de Kafka) sont conservés.
        (
            ventes
            .write
            .mode("overwrite")
            .option("partitionOverwriteMode", "dynamic")
            .partitionBy("date_vente", "magasin")
            .parquet(CHEMIN_VENTES)
        )
        print(f"Archive des ventes enregistrée : {CHEMIN_VENTES}")

        # Période observée, en jours : les jours sans vente comptent dans la moyenne
        bornes = ventes.agg(
            spark_min("date_vente").alias("debut"),
            spark_max("date_vente").alias("fin")
        ).first()
        jours_fenetre = (
            max(1, (bornes["fin"] - bornes["debut"]).days + 1)
            if bornes["debut"] else 1
        )
        print(f"Période observée : {jours_fenetre} jour(s)")

        # Ventes par produit, magasin et jour, puis vitesse moyenne par jour
        quotidien = (
            ventes
            .groupBy("produit_ref", "magasin", "date_vente")
            .agg(spark_sum("quantite").alias("quantite_jour"))
        )

        vitesses_pm = (
            quotidien
            .groupBy("produit_ref", "magasin")
            .agg(
                spark_sum("quantite_jour").alias("quantite_vendue"),
                countDistinct("date_vente").alias("jours_actifs")
            )
            .withColumn(
                "vitesse_moyenne_jour",
                col("quantite_vendue") / lit(jours_fenetre)
            )
            .withColumn("date_calcul", current_timestamp())
        )

        (
            quotidien
            .write
            .mode("overwrite")
            .option("partitionOverwriteMode", "dynamic")
            .partitionBy("date_vente")
            .parquet(CHEMIN_QUOTIDIEN)
        )
        vitesses_pm.write.mode("overwrite").parquet(CHEMIN_PRODUIT_MAGASIN)
        print(
            "Archives enregistrées : "
            f"{CHEMIN_QUOTIDIEN}, {CHEMIN_PRODUIT_MAGASIN}"
        )

        resultats_pm = vitesses_pm.collect()

        nombre_lots = vitesses.count()

        print(f"{nombre_lots} lots avec des ventes analysés.")

        # Archive Parquet
        chemin_parquet = "/data/parquet/vitesses_vente"

        (
            vitesses
            .write
            .mode("overwrite")
            .parquet(chemin_parquet)
        )

        print(f"Archive Parquet enregistrée : {chemin_parquet}")

        # Récupération des résultats
        resultats = vitesses.collect()

        if args.dry_run:
            print("Mode dry-run : Redis ne sera pas modifié.")

        else:
            client = redis.Redis(
                host=os.getenv("REDIS_HOST", "redis"),
                port=int(os.getenv("REDIS_PORT", "6379")),
                password=os.getenv("REDIS_PASSWORD"),
                decode_responses=True
            )

            client.ping()

            # Import tardif : risque.py n'est nécessaire qu'ici
            from risque import ecrire_vitesses_produit_magasin

            for ligne in resultats:
                lot_id = ligne["lot_id"]
                cle = f"vitesse:{lot_id}"

                client.hset(
                    cle,
                    mapping={
                        "vitesse_moyenne_jour": str(
                            round(
                                float(ligne["vitesse_moyenne_jour"]),
                                2
                            )
                        ),
                        "quantite_vendue": str(
                            ligne["quantite_vendue"]
                        ),
                        "jours_actifs": str(
                            ligne["jours_actifs"]
                        ),
                        "produit_ref": ligne["produit_ref"] or "",
                        "magasin": ligne["magasin"] or "",
                        "date_calcul": datetime.now(
                            timezone.utc
                        ).isoformat()
                    }
                )

            print(
                f"{len(resultats)} vitesses enregistrées dans Redis."
            )

            ecrites = ecrire_vitesses_produit_magasin(client, resultats_pm)
            print(
                f"{ecrites} vitesses par produit et magasin "
                "enregistrées dans Redis."
            )

        print("\nAperçu des 10 premiers résultats :")

        for ligne in resultats[:10]:
            print(
                f"{ligne['lot_id']} | "
                f"Ventes : {ligne['quantite_vendue']} | "
                f"Jours actifs : {ligne['jours_actifs']} | "
                f"Vitesse/jour : "
                f"{ligne['vitesse_moyenne_jour']:.2f}"
            )

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
