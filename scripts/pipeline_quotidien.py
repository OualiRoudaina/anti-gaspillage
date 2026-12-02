#!/usr/bin/env python3
"""Enchaîne les traitements périodiques de la plateforme Big Data, dans l'ordre :

    1. batch Spark      : vitesses de vente (par lot, par produit et magasin) + archives Parquet
    2. calcul du risque : réutilise les nouvelles vitesses (Redis)
    3. historique       : photo du risque archivée dans MongoDB
    4. synchro Odoo     : risque et remise copiés dans les lots

Le job de streaming (ventes -> stock) tourne en continu à part : il n'est pas relancé ici.

Garde-fous :
  - un verrou (data/pipeline.lock) empêche deux exécutions simultanées : deux batchs Spark
    dans le même conteneur saturent sa mémoire ;
  - on s'arrête à la première étape en échec (code de sortie 1), car les étapes suivantes
    reposent sur les résultats de la précédente ;
  - chaque étape est journalisée avec sa durée dans logs/pipeline_AAAAMMJJ.log.

Utilisation :
    python scripts/pipeline_quotidien.py               # lance les 4 étapes
    python scripts/pipeline_quotidien.py --dry-run     # affiche les commandes sans rien lancer
    python scripts/pipeline_quotidien.py --sauter historique odoo

Planification quotidienne à 2 h du matin (Windows, PowerShell) :
    schtasks /Create /TN "AntiGaspi-Pipeline" /SC DAILY /ST 02:00 /TR "py C:\\chemin\\scripts\\pipeline_quotidien.py"
"""
import argparse
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
LOCK = ROOT / "data" / "pipeline.lock"
LOGS = ROOT / "logs"
LOCK_PERIME_APRES = 2 * 3600  # un verrou plus vieux que 2 h vient d'une exécution interrompue

SPARK_SUBMIT = ("/opt/spark/bin/spark-submit --master local[2] --conf spark.jars.ivy=/tmp/.ivy2 "
                "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")


def construire_etapes(python=sys.executable):
    """Liste (nom, commande) dans l'ordre d'exécution (fonction pure, testable)."""
    docker = ["docker", "compose", "exec", "-T", "spark-master", "sh", "-c"]
    return [
        ("batch", docker + [f"{SPARK_SUBMIT} /opt/jobs/vitesses_vente.py"]),
        ("risque", docker + ["cd /opt/jobs && python3 risque.py"]),
        ("historique", [python, str(ROOT / "scripts" / "historique_mongo.py")]),
        ("odoo", [python, str(ROOT / "scripts" / "sync_risque_odoo.py")]),
    ]


def prendre_verrou(chemin=LOCK, maintenant=time.time):
    """Crée le verrou. Renvoie False si une autre exécution est en cours."""
    chemin.parent.mkdir(parents=True, exist_ok=True)
    if chemin.exists() and maintenant() - chemin.stat().st_mtime > LOCK_PERIME_APRES:
        chemin.unlink()  # verrou abandonné par une exécution interrompue
    try:
        fd = os.open(chemin, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    except FileExistsError:
        return False
    with os.fdopen(fd, "w") as f:
        f.write(str(os.getpid()))
    return True


def liberer_verrou(chemin=LOCK):
    try:
        chemin.unlink()
    except FileNotFoundError:
        pass


def executer(etapes, lancer, journal):
    """Lance les étapes une à une. `lancer(cmd)` renvoie (code, sortie). Renvoie le code final."""
    for nom, cmd in etapes:
        debut = time.time()
        journal(f"--- étape « {nom} » ---")
        code, sortie = lancer(cmd)
        duree = time.time() - debut
        if sortie.strip():
            journal(sortie.rstrip())
        if code != 0:
            journal(f"ÉCHEC de l'étape « {nom} » (code {code}) après {duree:.0f} s : arrêt.")
            return 1
        journal(f"étape « {nom} » terminée en {duree:.0f} s")
    return 0


def lancer_commande(cmd):
    r = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, encoding="utf-8",
                       errors="replace", env={**os.environ, "PYTHONIOENCODING": "utf-8"})
    return r.returncode, (r.stdout or "") + (r.stderr or "")


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true", help="affiche les commandes sans les lancer")
    ap.add_argument("--sauter", nargs="*", default=[], choices=["batch", "risque", "historique", "odoo"],
                    help="étapes à ne pas exécuter")
    args = ap.parse_args(argv)

    etapes = [(n, c) for n, c in construire_etapes() if n not in args.sauter]
    if args.dry_run:
        for nom, cmd in etapes:
            print(f"[{nom}] {' '.join(cmd)}")
        return 0

    if not prendre_verrou():
        print(f"Une exécution est déjà en cours ({LOCK}). Rien n'a été lancé.", file=sys.stderr)
        return 2

    LOGS.mkdir(exist_ok=True)
    fichier = LOGS / f"pipeline_{datetime.now():%Y%m%d}.log"

    def journal(ligne):
        texte = f"[{datetime.now():%H:%M:%S}] {ligne}"
        print(texte, flush=True)
        with open(fichier, "a", encoding="utf-8") as f:
            f.write(texte + "\n")

    try:
        journal("=== pipeline quotidien : début ===")
        code = executer(etapes, lancer_commande, journal)
        journal("=== pipeline quotidien : " + ("terminé ===" if code == 0 else "en échec ==="))
        return code
    finally:
        liberer_verrou()


if __name__ == "__main__":
    sys.exit(main())
