# Plateforme anti-gaspillage (Odoo + Big Data)

Détection en temps réel des lots à risque de péremption :
Odoo -> Kafka -> Spark (streaming + batch) -> Redis / MongoDB -> Odoo.

## Prérequis
- Docker et Docker Compose
- 16 Go de RAM recommandés

## Démarrage
```bash
cp .env.example .env     # puis modifier les mots de passe
make up                  # lance tous les services
make ps                  # vérifier l'état
make topics              # doit afficher : lots, ventes
```

## Accès
| Service | URL / port |
|---|---|
| Odoo | http://localhost:8069 |
| Spark master | http://localhost:8080 |
| Kafka (hôte) | localhost:29092 |
| Redis | localhost:6379 |
| MongoDB | localhost:27017 |

## Arborescence
- `odoo/addons/` : module `lot_waste_risk`
- `generator/` : générateur de ventes
- `spark/jobs/` : jobs streaming et batch
- `scripts/` : export des lots, synchronisation vers Odoo
- `data/parquet/` : archive des ventes (ignorée par Git)

## Workflow Git
Une branche par tâche (`feature/...`), fusionnée dans `main`.

## Traitements Big Data
Commandes à lancer depuis la racine du projet (PowerShell). Le connecteur Kafka de Spark est téléchargé au premier lancement ; l'option `spark.jars.ivy` est nécessaire car l'utilisateur `spark` n'a pas de dossier personnel.

```powershell
# 1. Lots Odoo -> Kafka
py scripts/export_lots.py

# 2. Streaming : ventes -> stock et risque dans Redis (reste actif)
docker compose exec -d spark-master sh -c '/opt/spark/bin/spark-submit --master local[2] --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /opt/jobs/ventes_streaming.py > /tmp/streaming.log 2>&1'

# 3. Ventes simulées
py generator/generateur_ventes.py --count 500

# 4. Batch : vitesses de vente (par lot, et par produit et magasin) + archives Parquet
docker compose exec spark-master sh -c '/opt/spark/bin/spark-submit --master local[2] --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /opt/jobs/vitesses_vente.py'

# 5. Historique du risque dans MongoDB (pip install redis pymongo)
py scripts/historique_mongo.py
py scripts/historique_mongo.py --stats

# 6. Risque -> Odoo
py scripts/sync_risque_odoo.py
```

## Planification
Les étapes 4 à 6 ci-dessus (batch, historique MongoDB, synchro Odoo) et le recalcul du risque s'enchaînent avec un seul script :

```powershell
py scripts/pipeline_quotidien.py            # batch -> risque -> historique -> Odoo
py scripts/pipeline_quotidien.py --dry-run  # affiche les commandes sans les lancer
```

Un verrou empêche deux exécutions simultanées, l'enchaînement s'arrête à la première étape en échec, et chaque exécution est journalisée dans `logs/`. Le streaming reste lancé à part (étape 2). Pour l'exécuter chaque nuit à 2 h (Windows) :

```powershell
schtasks /Create /TN "AntiGaspi-Pipeline" /SC DAILY /ST 02:00 /TR "py C:\cheminers\scripts\pipeline_quotidien.py"
```

## Benchmarks et tests de panne
Mesures de débit, de latence et de montée en charge, puis arrêt de Redis, Kafka, MongoDB et Spark avec contrôle des ventes perdues ou doublées. Les ventes de test passent par un topic et des lots fictifs à part, supprimés à la fin. Arrêter d'abord le job de streaming réel (deux applications Spark saturent la mémoire du conteneur).

```powershell
py scripts/banc_essai.py perf      # ou : make bench
py scripts/banc_essai.py pannes    # ou : make chaos
py scripts/banc_essai.py pannes --scenarios job redis    # certains scénarios seulement
```
Les résultats sont enregistrés dans `logs/` (voir le rapport Big Data, sections 5 et 6).

## Droits par magasin (Odoo)
Le module `lot_waste_risk` définit quatre profils : responsable de magasin (ses lots seulement), direction, achats et comptable (lecture seule). Après une mise à jour du module, créer les comptes de démonstration (mot de passe : `ODOO_DEMO_PASSWORD` dans `.env`) :

```powershell
docker compose exec odoo odoo -d antigaspi -u lot_waste_risk --stop-after-init   # puis : docker compose restart odoo
py scripts/creer_utilisateurs_odoo.py        # resp.m1, resp.m2, resp.m3, direction, achats, comptable (@antigaspi.local)
```
Tests Odoo du module :
```powershell
docker compose exec odoo /entrypoint.sh odoo -d antigaspi -u lot_waste_risk --test-enable --test-tags /lot_waste_risk --stop-after-init --no-http --http-port=8071
```

Tests des fonctions de calcul (sans Docker) : `python -m unittest discover -s tests -v`.
