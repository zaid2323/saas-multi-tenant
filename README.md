# Activité d’un SaaS multi-tenant

 Les données de démonstration sont synthétiques. Deux tenants, Atlas et Ocean, partagent Kafka et Spark. Leurs identifiants sont conservés dans les agrégats, les clés de dédoublonnage et le graphe.

```mermaid
flowchart LR
    P["Générateur / SaaS"] --> K["Kafka · orders"]
    K --> B["Bronze · JSON"]
    K --> S["Silver · Parquet"]
    S --> G["Gold · Delta et Parquet"]
    F["GraphFrames + GraphX"] --> X["Graphes · Parquet"]
    G --> D["Tableau de bord Next.js"]
    X --> D
```

## 1. Cluster

Docker Compose avec conteneurs Linux. Prévoir environ 8 Go pour Docker, plusieurs Go d’espace disque et un accès à Docker Hub, PyPI, Maven Central et au proxy Go. Spark 3.5.5 / Scala 2.12 / Java 17, Kafka 3.9.1, Hadoop S3A 3.3.4, Delta 3.3.2 et GraphFrames 0.9.3. MinIO et mc sont compilés à partir des versions officielles d’avril 2025. Les identifiants intégrés concernent la démonstration locale.

```powershell
docker compose up -d --build
docker compose run --rm mc ls local
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders
docker compose exec -T jupyter bash bin/spark-job cluster.py
```

| Interface | Adresse |
|---|---|
| Spark Master | http://localhost:8080 |
| Spark History Server | http://localhost:18080 |
| MinIO | http://localhost:9001 |
| Jupyter | http://localhost:8888/lab?token=saas-local |

Le service `topic` se termine après la création des trois partitions. Le service `mc` initialise le bucket.

Dans JupyterLab, un notebook Python peut ouvrir une session sur le même cluster. Arrêter la session après le test pour libérer ses cœurs.

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder.master("spark://spark-master:7077")
         .appName("Exploration Jupyter")
         .config("spark.driver.host", "jupyter")
         .config("spark.executor.cores", 2)
         .getOrCreate())
spark.range(20).count()
spark.stop()
```

## 2 et 3. RDD, DataFrame et SQL

```powershell
docker compose exec -T jupyter python producer.py --mode file --n 50000
docker compose run --rm mc cp /project/data/orders_history.jsonl local/lake/bronze/history/
docker compose run --rm mc cp /project/data/restaurants.json local/lake/bronze/reference/
docker compose exec -T jupyter bash bin/spark-job rdd.py 2>&1 | Tee-Object artifacts/02-rdd.log
docker compose exec -T jupyter bash bin/spark-job batch.py 2>&1 | Tee-Object artifacts/03-batch.log
docker compose run --rm mc ls --recursive local/lake/silver/orders_history/
```

Consulter les onglets Jobs, Stages et SQL sur le serveur d’historique. La comparaison des temps est indicative sur un volume de 50 000 lignes. Les commandes batch sont regroupées par ville sur l’ensemble du fichier d’exercice. Le batch reproduit le comptage demandé sur l’historique brut, doublons compris.

## 4 et 5. Streaming, fenêtres et reprise

Préparer le référentiel avant de démarrer. Lancer chaque processus dans un terminal distinct. Les deux workers offrent quatre cœurs au total. Exécuter les jobs Spark longs successivement ou ajouter `-e SPARK_JOB_CORES=2` à chaque commande `docker compose exec` pour faire tourner deux drivers à la fois.

```powershell
docker compose exec -T jupyter python -u producer.py --mode kafka --rate 20
docker compose exec -T jupyter bash bin/spark-job stream.py observe 2>&1 | Tee-Object artifacts/04-console.log
docker compose exec -T -e PYTHONPATH=/project jupyter python bin/late-event.py
```

La sonde fournit les offsets du message ancien. Le JSON de progression de `console_watermark` donne `eventTime.watermark` et `stateOperators[].numRowsDroppedByWatermark`. Bronze conserve le payload Kafka et ses métadonnées de traçabilité. Les taux utilisent les états terminaux. Le CA comptabilise uniquement les livraisons. La durée de session inclus le délai de fermeture de cinq minutes et la durée active est également exportée.

Arrêter `observe`, conserver le producteur actif et lancer la première commande plusieurs minutes. Arrêter `ingest`, mesurer l’état avant, puis laisser Kafka recevoir des événements pendant 120 secondes. Relancer `ingest` avec le même checkpoint, et l’arrêter après rattrapage ou utiliser `--once` pour un instantané fini.

```powershell
docker compose exec -T jupyter bash bin/spark-job stream.py ingest
docker compose exec -T jupyter bash bin/spark-job recovery.py before
Start-Sleep -Seconds 120
docker compose exec -T jupyter bash bin/spark-job stream.py ingest --once
docker compose exec -T jupyter bash bin/spark-job recovery.py after
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --all-groups --describe
docker compose run --rm mc ls --recursive local/lake/checkpoints/silver/offsets/
docker compose run --rm mc ls --recursive local/lake/
docker compose exec -T jupyter bash bin/spark-job stream.py kpi --once
docker compose exec -T jupyter bash bin/spark-job stream.py history
```

Le job KPI peut tourner sans `--once` pour le suivi continu des fichiers Silver. Les fenêtres passent en Gold lorsque leur fin précède le watermark. Il faut alimenter Kafka pendant plus de 20 minutes pour obtenir des fenêtres naturellement finalisées. Spark conserve ses offsets dans les checkpoints et ne s’appuie pas sur les offsets validés du groupe Kafka. Le fichier `recovery-after.json` compare les comptes et la continuité des offsets présents en Bronze, tandis que Silver vérifie l’unicité de sa clé métier.

## 6. Graphes et tableau de bord

```powershell
docker compose exec -T jupyter bash bin/spark-job graph.py 2>&1 | Tee-Object artifacts/06-graphframes.log
docker compose exec -T jupyter bash bin/spark-job graphx 2>&1 | Tee-Object artifacts/06-graphx.log
docker compose exec -T jupyter bash bin/spark-job export.py
Push-Location dashboard
npm ci
npm run dev
Pop-Location
```

Le tableau de bord local est sur http://localhost:3000. Relancer l’export Spark pour rafraîchir les fichiers lus à chaque requête. Les deux tenants sont sélectionnables dans cette interface pédagogique. Le graphe contient un lien inter-tenant synthétique mis à l’écart dans `isolation_violations`. Les mesures et le calcul de PageRank utilisent les liens valides.

Pour tester un événement provenant du SaaS, lancer `docker compose exec -T jupyter python -u bin/outbox.py` puis créer une commande dans le tableau de bord. PostgreSQL 16 enregistre le statut initial et l’événement ensemble. Le relais le publie sur Kafka après commit. Il peut le renvoyer après une panne entre publication et suppression de l’outbox. Silver déduplique ces répétitions dans la limite du watermark. Le générateur produit le cycle de vie complet pour les KPI.

## Soutenance de dix minutes

| Temps | Démonstration |
|---|---|
| 0–2 min | Architecture, deux Workers, partitions Kafka et bucket MinIO |
| 2–4 min | Chiffre d’affaires batch, DAG et stratégie de jointure |
| 4–7 min | Micro-batches, watermark, reprise et historique Delta |
| 7–9 min | Motifs, isolement des tenants, degrés et PageRank |
| 9–10 min | Navigation dans le tableau de bord et limites |

## Organisation des livrables

| Jalon | Code | Preuves | Rapport PDF |
|---|---|---|---|
| 1 · Cluster, RDD et Spark SQL | [src](jalon-1/src/) | [evidence](jalon-1/evidence/) | [Rapport du jalon 1](jalon-1/report/Rapport-Jalon-1.pdf) |
| 2 · Streaming, reprise et graphes | [src](jalon-2/src/) | [evidence](jalon-2/evidence/) | [Rapport du jalon 2](jalon-2/report/Rapport-Jalon-2.pdf) |

La configuration Docker Compose et le générateur sont à la racine. `bin/spark-job` sélectionne le script dans le dossier du jalon concerné. Le tableau de bord Next.js se trouve dans `dashboard/`. Les exemples de commandes utilisent PowerShell.

Le [rapport complet](docs/Rapport.pdf) regroupe les six parties. Le batch initial, la reprise Kafka et la comparaison GraphFrames–GraphX ont été testés sur deux workers Spark 3.5.0 avec Scala 2.13 et un système de fichiers partagé. Delta 3.3.2 a été validé avec Spark 3.5.5 et Scala 2.12, les versions de l’image cible. Conserver cette version de Spark pour le pipeline Delta.

Pour recréer le rapport complet, générer l’historique avec la graine par défaut, installer ReportLab, puis lancer `python docs/build_report.py`. Pour générer le PDF du jalon 2, ajouter `--jalon-2 chemin/vers/logo.png`.
