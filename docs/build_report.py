"""Build the report with python docs/build_report.py (requires reportlab)."""
from collections import Counter, defaultdict
from decimal import Decimal
import json
from pathlib import Path
import argparse
from xml.sax.saxutils import escape

from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import cm
from reportlab.graphics.shapes import Circle, Drawing, Line, String
from reportlab.platypus import Image, PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

parser = argparse.ArgumentParser()
parser.add_argument("--jalon-2", metavar="LOGO", type=Path, help="Générer le rapport du jalon 2 avec ce logo")
options = parser.parse_args()
ROOT = Path(__file__).resolve().parents[1]
ARTIFACTS = ROOT / "artifacts"
def evidence_path(name):
    batch = ROOT / "jalon-1" / "evidence" / name
    return batch if batch.is_file() else ROOT / "jalon-2" / "evidence" / name
styles = getSampleStyleSheet()
styles.add(ParagraphStyle(name="CaptionCentered", parent=styles["Normal"], alignment=TA_CENTER, fontSize=9))
styles["BodyText"].fontSize = 10.5
styles["BodyText"].leading = 15
styles["Title"].textColor = colors.HexColor("#123d34")
story = []


def title(text):
    story.append(Paragraph(escape(text), styles["Title"]))


def section(text):
    story.append(Paragraph(escape(text), styles["Heading2"]))


def body(text):
    story.append(Paragraph(escape(text), styles["BodyText"]))


def table(rows):
    grid = Table(rows, repeatRows=1, hAlign="LEFT")
    grid.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#123d34")),
        ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
        ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#edf5f2")]),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 7),
    ]))
    story.extend([Spacer(1, .2 * cm), grid])


def evidence(name, caption):
    location = evidence_path(name)
    if location.exists():
        image = Image(str(location))
        image._restrictSize(16 * cm, 7 * cm)
        story.extend([Spacer(1, .2 * cm), image, Paragraph(escape(caption), styles["CaptionCentered"])])
    else:
        body(f"Capture à fournir – {caption}.")


def has_proof(name):
    return (evidence_path(name)).is_file()


def excerpt(name, starts, limit=5):
    file = ARTIFACTS / name
    if not file.exists():
        file = evidence_path(name)
    if file.exists():
        encoding = "utf-16" if file.read_bytes().startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig"
        lines = [line.strip() for line in file.read_text(encoding=encoding, errors="replace").splitlines()
                 if line.strip().startswith(starts)][:limit]
        for line in lines:
            body(line[:300])


title("Plateforme Big Data pour un SaaS multi-tenant")
body("EMSI · Écosystème Big Data 2 · Année universitaire 2026–2027")
section("1. Cluster et positionnement")
body("Next.js enregistre la commande et son événement dans la même transaction PostgreSQL. "
     "Un relais envoie les événements à Kafka. Le générateur permet aussi d’alimenter le topic orders à 20 événements/s. "
     "Spark lit Kafka, écrit Bronze en JSON et Silver en Parquet sur MinIO. Gold contient les agrégats Delta et les graphes Parquet.")
body("Le driver, lancé dans Jupyter, construit et planifie les jobs. Les executors des deux workers "
     "exécutent les tâches, échangent les partitions et stockent les données mises en cache. "
     "Le Master standalone est le cluster manager. Il attribue les ressources aux applications. "
     "SparkContext relie le driver au cluster et expose le parallélisme et l’API RDD.")
body("Hadoop MapReduce matérialise les résultats intermédiaires entre jobs, ce qui pénalise "
     "les calculs successifs sur le même historique. Spark réutilise des partitions cachées. "
     "Le modèle MapReduce sépare le traitement en jobs map/reduce et convient moins au suivi d’un flux. "
     "Structured Streaming maintient un état et produit des agrégats incrémentaux.")
evidence("spark-master.png", "Spark Master et deux Workers actifs")
excerpt("01-cluster.log", ("{'version'",))
body("Le batch initial, la reprise Kafka et les graphes ont été mesurés sur deux workers Spark 3.5.0 / Scala 2.13 avec un stockage partagé. La validation Delta utilise Spark 3.5.5 / Scala 2.12, comme l’image cible.")
story.append(PageBreak())

title("Historique et analyse structurée")
section("2. SparkCore et RDD")
body("textFile et json.loads lisent l’historique. filter écarte les événements autres que DELIVERED. "
     "map puis reduceByKey calculent le CA et le panier moyen. collect et takeOrdered déclenchent "
     "le calcul. Le shuffle de reduceByKey redistribue les clés entre partitions après l’agrégation locale. "
     "Le job de CA comporte normalement une étape de map et une étape de réduction. "
     "toDebugString décrit les dépendances. Spark peut reconstruire une partition perdue en rejouant son lineage.")
history = ROOT / "data" / "orders_history.jsonl"
if history.exists():
    revenue = defaultdict(lambda: Decimal(0))
    counts = Counter()
    restaurants = Counter()
    with history.open(encoding="utf-8") as stream:
        for line in stream:
            row = json.loads(line, parse_float=Decimal)
            if row["status"] == "DELIVERED":
                revenue[row["city"]] += row["amount_mad"]
                counts[row["city"]] += 1
                restaurants[row["restaurant_id"]] += 1
    body("Contrôle local du fichier JSONL généré avec la graine 42. Les résultats Spark sont comparables à ce calcul de référence.")
    table([["Ville", "CA (MAD)", "Panier moyen (MAD)"]] + [
        [city, str(revenue[city]), f"{revenue[city] / counts[city]:.2f}"] for city in sorted(counts)
    ])
    body("Top 5 par volume livré : " + ", ".join(
        f"{key} ({value})" for key, value in sorted(restaurants.items(), key=lambda item: (-item[1], item[0]))[:5]
    ))
evidence("rdd-dag.png", "DAG et stages du job RDD")
excerpt("02-rdd.log", ("CA par ville",))
body("L’historique Spark du calcul de CA montre deux stages. Les trois actions du script ont soumis six stages au total.")

section("3. DataFrames et SQL")
body("Les deux lectures JSON utilisent des StructType explicites. La requête SQL et l’agrégation "
     "DataFrame comparent leurs résultats. Le petit référentiel est diffusé aux executors pour "
     "un BroadcastHashJoin attendu. explain(True) expose les plans analysé, optimisé par Catalyst et physique. "
     "Tungsten exploite une représentation binaire et la génération de code. L’UDF Python traverse "
     "la frontière JVM/Python, tandis que when reste dans le plan optimisable.")
body("RDD manipule des objets et des transformations opaques pour Catalyst. DataFrame apporte un schéma "
     "et des expressions optimisables. Dataset ajoute le typage statique et les encoders dans l’API Scala/Java. "
     "Les timings des scripts incluent la lecture et les actions. Les caches et le démarrage des executors influencent la comparaison.")
excerpt("03-batch.log", ("DataFrame secondes", "SQL secondes", "UDF", "Catalyst", "BroadcastHashJoin"))
evidence("sql-dag.png", "DAG et stages DataFrame")
story.append(PageBreak())

if options.jalon_2:
    story.clear()
    logo = Image(str(options.jalon_2))
    logo._restrictSize(16 * cm, 3.5 * cm)
    story.extend([logo, Spacer(1, 3 * cm)])
    title("Rapport du jalon 2")
    story.append(Spacer(1, .7 * cm))
    title("Plateforme Big Data pour un SaaS multi-tenant")
    for line in (
        "Analyse des activités en temps réel avec Apache Spark, Kafka, GraphX et GraphFrames",
        "Écosystème Big Data 2 · 5e année EMSI",
        "Réalisé par Zaid Sahri et Hicham Lamkhalkhal",
        "Année universitaire 2026–2027",
    ):
        story.append(Spacer(1, .55 * cm))
        story.append(Paragraph(escape(line), styles["CaptionCentered"]))
    story.append(PageBreak())

title("Streaming et fiabilité")
section("4. Kafka vers Structured Streaming")
body("La source Kafka alimente une table logique non bornée. Les requêtes la transforment par micro-batches "
     "avant de remettre les résultats aux sinks. Le mode append ajoute les lignes définitives. Update transmet "
     "les lignes modifiées. Complete réécrit la totalité de l’agrégat. Le traitement continu vise une latence "
     "plus faible avec des opérateurs et garanties plus limités. Ces jobs utilisent des micro-batches, nécessaires "
     "aux agrégations et sinks choisis.")
body("Un watermark de dix minutes suit le maximum d’event_time observé. Si le maximum déjà observé est "
     "12 h 20 UTC, un événement daté de 12 h 05 UTC peut être écarté du calcul fenêtré par le watermark "
     "de 12 h 10 UTC. Le payload demeure en Bronze. La sonde late-event.py produit trois lots et permet "
     "de confronter l’offset publié aux métriques du watermark.")
if has_proof("late-event.json"):
    late = json.loads((evidence_path("late-event.json")).read_text(encoding="utf-8"))
    body(f"La sonde réelle à l’offset {late['offset']} de la partition {late['partition']} porte une heure "
         f"d’événement de {late['event_time'][11:19]} UTC, quinze minutes derrière le maximum "
         f"de {late['max_event_time'][11:19]} UTC. Le watermark à {late['previous_watermark'][11:19]} UTC "
         "a écarté la ligne Silver. Bronze a conservé le message.")
evidence("stream-console.png", "Micro-batches du sink console dans le terminal JupyterLab")

section("5. Pipeline de production")
body("Le nettoyage valide les champs indispensables et déduplique par tenant, commande et statut. "
     "Spark 3.5 fournit dropDuplicatesWithinWatermark pour évincer l’état même si event_time ne figure "
     "pas dans la clé métier. Le référentiel statique enrichit la commande. Silver est partitionné par ville et date. "
     "La fenêtre fixe de 10 minutes produit volume terminal et CA livré. La fenêtre glissante avance de "
     "5 minutes et calcule la part annulée. Une session livreur prend fin après 5 minutes d’inactivité.")
body("Kafka peut rejouer les offsets. Le checkpoint mémorise les offsets et l’état. Les sinks fichier "
     "et Delta s’appuient sur un journal de commits de lots pour limiter les répétitions après reprise. "
     "Delta est utilisé avec un seul writer. Une console peut afficher deux fois les mêmes lignes après "
     "un redémarrage. Les consumer groups Spark servent à la lecture et leurs offsets Kafka ne déterminent "
     "pas la reprise. La rétention Kafka doit couvrir la durée d’arrêt.")
body("Le protocole suspend la consommation pendant 120 secondes, compare les comptes avant et après "
     "et contrôle l’unicité des clés Silver ainsi que la continuité des offsets Bronze.")
bronze_initial = evidence_path("bronze-initial.json")
if bronze_initial.exists():
    initial = json.loads(bronze_initial.read_text(encoding="utf-8"))
    body(f"Le lot initial contient {initial['bronze']} messages Bronze et {initial['bronze_unique']} offsets "
         "uniques, contigus sur les trois partitions. Les percentiles du délai depuis Kafka "
         f"(p50, p95) valent {initial['kafka_to_bronze_batch_ms_p50_p95']} ms. "
         "Ils incluent l’attente des messages produits avant le démarrage de ce job.")
for name in ("before", "after"):
    file = ARTIFACTS / f"recovery-{name}.json"
    if not file.is_file():
        file = evidence_path(f"recovery-{name}.json")
    if file.exists():
        data = json.loads(file.read_text(encoding="utf-8-sig"))
        body(f"Mesure {name} : {data['bronze']} enregistrements Bronze, {data['silver']} enregistrements Silver.")
        if data.get("kafka_to_bronze_batch_ms_p50_p95"):
            body(f"Délais Kafka → début de lot Bronze (p50, p95) en ms : {data['kafka_to_bronze_batch_ms_p50_p95']}.")
if has_proof("recovery-after.json") and has_proof("kafka-end-offsets.txt"):
    body("Les trois offsets de fin relevés auprès du broker correspondent aux derniers offsets Bronze "
         "augmentés d’une unité. La reprise a traité 2 501 enregistrements supplémentaires. "
         "Les groupes Spark n’avaient aucun offset Kafka validé dans la sortie de l’outil Kafka.")
if has_proof("delta-history.png"):
    evidence("delta-history.png", "Résultat de DESCRIBE HISTORY dans le terminal JupyterLab")
elif has_proof("05-delta-history.log"):
    body("Le journal 05-delta-history.log contient les données Gold et le résultat de DESCRIBE HISTORY "
         "validés avec Spark 3.5.5 et Delta 3.3.2.")
else:
    evidence("delta-history.png", "Historique Delta Gold")
if has_proof("minio-lake.txt"):
    body("La liste récursive minio-lake.txt consigne les objets Bronze, Silver et Gold écrits dans MinIO "
         "avec l’image Spark 3.5.5. Les Parquet du graphe ont été calculés sur le cluster de validation, "
         "puis copiés dans graph_analysis. MinIO et mc ont été compilés depuis les révisions épinglées sur D:.")
story.append(PageBreak())

title("Analyse des graphes")
section("6. Motifs, connexité et isolation")
table([["Table", "Colonnes"], ["Sommets", "id, vertex_id (Long), tenant_id, type"],
       ["Arêtes", "src, dst, tenant_id, relation"]])
body("Les identifiants textuels sont qualifiés par tenant et le VertexId numérique est stable dans "
     "les données de référence. Chaque tenant contient six utilisateurs, quatre rôles et cinq ressources. "
     "GraphFrames recherche le motif utilisateur → rôle → ressource et calcule les degrés entrants et sortants. "
     "GraphX réutilise les Parquet, construit un graphe Scala par tenant, puis calcule degrés, composantes "
     "connexes et PageRank. Le job compare le degré total pour chaque sommet.")
table([["Tenant", "Sommets", "Arêtes valides", "Motifs attendus"],
       ["atlas", "15", "17", "18"], ["ocean", "15", "17", "18"]])
body("Un lien artificiel Atlas → Ocean vérifie le contrôle d’isolation et est exclu du graphe. "
     "Trois rôles ou plus par utilisateur et cinq utilisateurs distincts ou plus par ressource déclenchent "
     "une alerte. La ressource n°1 est accessible via les quatre rôles. Une forte centralité signale une "
     "position structurelle qui mérite un examen. Les permissions réelles et les journaux d’accès "
     "seraient nécessaires pour conclure à un abus.")
diagram = Drawing(420, 104)
positions = {"Utilisateur 1": (76, 48), "Rôle 1": (209, 72), "Rôle 2": (209, 26),
             "Ressource 1": (343, 48)}
for source, target in [("Utilisateur 1", "Rôle 1"), ("Utilisateur 1", "Rôle 2"),
                       ("Rôle 1", "Ressource 1"), ("Rôle 2", "Ressource 1")]:
    diagram.add(Line(*positions[source], *positions[target], strokeColor=colors.HexColor("#79a99b")))
for label, (x, y) in positions.items():
    diagram.add(Circle(x, y, 5, fillColor=colors.HexColor("#146f5b"), strokeColor=None))
    diagram.add(String(x, y + 11, label, fontSize=9, textAnchor="middle"))
story.append(diagram)
body("Extrait du graphe Atlas. L’utilisateur atteint la même ressource via deux rôles.")
body("Spark 3.5.5, Scala 2.12 et GraphFrames 0.9.3. spark-submit charge le paquet "
     "io.graphframes:graphframes-spark3_2.12:0.9.3 et graphframes-py fournit l’API Python. "
     "spark-shell charge le programme GraphX en Scala. Les deux durées instrumentées comprennent des "
     "opérations différentes et sont à interpréter avec les compteurs et plans correspondants.")
excerpt("06-graphframes.log", ("GraphFrames secondes",))
excerpt("06-graphx.log", ("GraphX secondes", "GraphX / GraphFrames"))
evidence("graph-dashboard.png", "Sous-graphe d’un tenant dans Next.js")
section("Mesures et preuves")
body("Les journaux Spark donnent inputRowsPerSecond, processedRowsPerSecond, durationMs et "
     "eventTime. Ils servent à documenter le débit et la durée de traitement par micro-batch. "
     "Le README répertorie les commandes pour la liste MinIO, DESCRIBE HISTORY et les groupes Kafka. "
     "Les chiffres du jeu de référence sont distingués des mesures d’exécution.")
pending = [label for name, label in [
    ("recovery-after.json", "contrôle après reprise"),
    ("minio-lake.txt", "écritures et inspection MinIO"),
    ("05-delta-history.log", "table et historique Delta"),
    ("06-graphx.log", "exécution GraphX et comparaison des degrés"),
] if not has_proof(name)]
if pending:
    body("Vérifications restantes : " + ", ".join(pending) + ".")
if options.jalon_2:
    section("Difficultés rencontrées")
    body("Docker a signalé des erreurs d’entrée-sortie après saturation du disque C:. Le redémarrage de WSL "
         "a permis de retrouver les checkpoints. MinIO et mc ont été compilés sur D:. Delta 3.3.2 a été "
         "validé avec Spark 3.5.5 après un échec sur Spark 3.5.0. Le script Scala a été chargé explicitement "
         "dans Spark Shell pour exécuter GraphX et vérifier les degrés.")
    destination = ROOT / "jalon-2" / "report" / "Rapport-Jalon-2.pdf"
    destination.parent.mkdir(parents=True, exist_ok=True)
else:
    destination = ROOT / "docs" / "Rapport.pdf"
document = SimpleDocTemplate(str(destination), title="Plateforme Big Data pour un SaaS multi-tenant",
                             author="Zaid Sahri et Hicham Lamkhalkhal")


def footer(canvas, doc):
    canvas.setFont("Helvetica", 9)
    canvas.drawRightString(19 * cm, 1.2 * cm, f"EMSI 2026–2027  /  {doc.page}")


document.build(story, onFirstPage=footer, onLaterPages=footer)
