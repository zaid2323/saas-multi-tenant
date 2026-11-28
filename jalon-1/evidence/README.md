# Preuves du jalon 1

| Fichiers | Origine |
|---|---|
| `01-spark-master.png`, `03-spark-history.png`, `04-rdd-dag.png`, `05-dataframe-dag.png` | Captures Spark du cluster à deux workers et des applications batch archivées. |
| `02-minio-lake.jpg`, `06-minio-partitions.jpg`, `08-minio-parquet.jpg` | Captures de la console web MinIO montrant le bucket `lake`, les cinq partitions de `silver/orders_history/` et les objets Parquet de Casablanca. L’inventaire en ligne de commande figure dans `minio_inventory.txt`. |
| `07-sql-plan.png` | Capture de l’onglet SQL/DataFrame de Spark History Server, cadrée sur la jointure `BroadcastHashJoin`. Le plan textuel complet figure dans `03-batch.log`. |
| `compose-status.json` | État des services Docker Compose du cluster de validation. |
| `java-version.txt`, `python-freeze.txt` | Version Java du conteneur Jupyter de validation et dépendances Python de l’image Spark 3.5.5 cible. |
| `kafka-orders.txt` | Description du topic `orders` avec ses trois partitions. |
