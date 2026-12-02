#!/usr/bin/env python3
"""Benchmarks et tests de panne de la plateforme Big Data.

Les mesures n'abîment pas les données réelles :
  - les ventes de test passent par un topic à part (`ventes_bench`) lu par une instance du job
    de streaming qui a son propre checkpoint ;
  - elles portent sur des lots fictifs `BENCH-xxxx` créés dans Redis, supprimés à la fin ;
  - les compteurs `stats:ventes` sont restaurés à leur valeur d'origine.
Le job de streaming « réel » (topic `ventes`) ne doit pas tourner pendant les mesures : deux
applications Spark dans le même conteneur saturent sa mémoire.

Utilisation :
    python scripts/banc_essai.py perf      # débit Kafka, Redis, MongoDB, latence et charge du streaming
    python scripts/banc_essai.py pannes    # arrêt de Redis, Kafka, MongoDB, Spark (worker et job)
    python scripts/banc_essai.py pannes --scenarios job redis    # certains scénarios seulement

Les résultats sont affichés et enregistrés dans logs/banc_essai_<date>.json.
"""
import argparse
import json
import os
import random
import shutil
import statistics
import subprocess
import sys
import time
from urllib.parse import quote_plus
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "spark" / "jobs"))

TOPIC_BENCH = "ventes_bench"
CHECKPOINT_BENCH = "/data/checkpoints/bench"
NB_LOTS = 30
SPARK_SUBMIT = ("/opt/spark/bin/spark-submit --master local[2] --conf spark.jars.ivy=/tmp/.ivy2 "
                "--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")


# ---------------------------------------------------------------- configuration et outils

def lire_env():
    env = {}
    try:
        for ligne in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
            if "=" in ligne and not ligne.strip().startswith("#"):
                k, v = ligne.split("=", 1)
                env[k.strip()] = v.strip().strip("\"'")
    except OSError:
        pass
    return env


for _flux in (sys.stdout, sys.stderr):
    try:
        _flux.reconfigure(encoding="utf-8", errors="replace")  # console Windows en cp1252
    except AttributeError:
        pass

ENV = lire_env()
KAFKA_HOTE = f"localhost:{ENV.get('KAFKA_EXTERNAL_PORT', '29092')}"


def dc(*args, **kw):
    """docker compose <args> depuis la racine du projet."""
    return subprocess.run(["docker", "compose", *args], cwd=ROOT, capture_output=True, text=True,
                          encoding="utf-8", errors="replace", **kw)


def dans_spark(commande, fond=False):
    """Exécute une commande shell dans le conteneur spark-master."""
    args = ["exec", "-T"] if not fond else ["exec", "-d"]
    return dc(*args, "spark-master", "sh", "-c", commande)


def connexion_redis():
    import redis
    return redis.Redis(host="localhost", port=int(ENV.get("REDIS_PORT", 6379)),
                       password=ENV.get("REDIS_PASSWORD") or None, decode_responses=True)


def connexion_mongo():
    from pymongo import MongoClient
    uri = (f"mongodb://{quote_plus(ENV.get('MONGO_INITDB_ROOT_USERNAME', 'admin'))}:"
           f"{quote_plus(ENV.get('MONGO_INITDB_ROOT_PASSWORD', ''))}@localhost:{ENV.get('MONGO_PORT', 27017)}"
           "/?authSource=admin")
    return MongoClient(uri, serverSelectionTimeoutMS=5000)


def attendre(condition, timeout, pas=0.1):
    """Renvoie la durée écoulée quand la condition devient vraie, None si le délai est dépassé."""
    debut = time.time()
    while time.time() - debut < timeout:
        try:
            if condition():
                return time.time() - debut
        except Exception:
            pass
        time.sleep(pas)
    return None


def centiles(valeurs):
    v = sorted(valeurs)
    pick = lambda p: v[min(len(v) - 1, int(p * len(v)))]  # noqa: E731
    return {"n": len(v), "moyenne": round(statistics.mean(v), 4), "p50": round(pick(0.50), 4),
            "p95": round(pick(0.95), 4), "p99": round(pick(0.99), 4), "max": round(v[-1], 4)}


def attendre_service(service, timeout=120):
    """Attend qu'un conteneur soit « healthy » (ou « running » s'il n'a pas de healthcheck)."""
    def pret():
        r = subprocess.run(["docker", "compose", "ps", "--format", "{{.Service}} {{.Status}}", service],
                           cwd=ROOT, capture_output=True, text=True)
        statut = r.stdout.lower()
        return "healthy" in statut and "unhealthy" not in statut or ("up" in statut and "health" not in statut)
    return attendre(pret, timeout, pas=1)


# ---------------------------------------------------------------- Kafka

def topic(nom, action):
    cmd = ["exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:9092"]
    if action == "creer":
        cmd += ["--create", "--if-not-exists", "--topic", nom, "--partitions", "3", "--replication-factor", "1"]
    else:
        cmd += ["--delete", "--if-exists", "--topic", nom]
    return dc(*cmd)


def producteur(**extra):
    from confluent_kafka import Producer
    conf = {"bootstrap.servers": KAFKA_HOTE, "acks": "all", "enable.idempotence": True}
    conf.update(extra)
    return Producer(conf)


def envoyer(ventes, sujet=TOPIC_BENCH, **extra):
    """Publie les ventes. Renvoie (nombre confirmé, nombre en échec, durée d'envoi)."""
    p = producteur(**extra)
    resultat = {"ok": 0, "echec": 0}

    def rapport(err, _msg):
        resultat["echec" if err else "ok"] += 1

    debut = time.time()
    for v in ventes:
        while True:
            try:
                p.produce(sujet, key=v["magasin"], value=json.dumps(v), on_delivery=rapport)
                break
            except BufferError:
                p.poll(0.05)
        p.poll(0)
    p.flush(60)
    return resultat["ok"], resultat["echec"], time.time() - debut


# ---------------------------------------------------------------- lots et ventes de test

class Essai:
    """Données de test : lots fictifs, ventes attendues, état Redis et nettoyage."""

    def __init__(self):
        self.r = connexion_redis()
        self.lots = [f"BENCH-{i:04d}" for i in range(1, NB_LOTS + 1)]
        self.attendu = 0          # somme des quantités des ventes distinctes envoyées
        self.ids = set()
        self.compteur = 0
        self.stats_origine = self.r.hgetall("stats:ventes")
        self.rnd = random.Random(2026)

    def preparer(self):
        limite = (datetime.now(timezone.utc) + timedelta(days=10)).strftime("%Y-%m-%dT%H:%M:%SZ")
        for lot in self.lots:
            self.r.hset(f"lot:{lot}", mapping={
                "produit_ref": "BENCH", "produit": "Produit de test", "magasin": "MB",
                "date_limite": limite, "stock_initial": 10 ** 9, "stock_restant": 10 ** 9,
                "vendu_total": 0})
        topic(TOPIC_BENCH, "supprimer")
        time.sleep(3)
        topic(TOPIC_BENCH, "creer")
        shutil.rmtree(ROOT / "data" / "checkpoints" / "bench", ignore_errors=True)

    def ventes(self, n, dup=0.0):
        """n ventes distinctes (plus des doublons exacts avec la probabilité `dup`)."""
        sortie = []
        for _ in range(n):
            self.compteur += 1
            v = {"vente_id": f"B-{self.compteur:07d}", "lot_id": self.rnd.choice(self.lots),
                 "produit_ref": "BENCH", "magasin": "MB", "quantite": self.rnd.choice([1, 1, 2, 3]),
                 "horodatage": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
            self.attendu += v["quantite"]
            self.ids.add(v["vente_id"])
            sortie.append(v)
            if self.rnd.random() < dup:
                sortie.append(dict(v))
        return sortie

    def vendu(self):
        pipe = self.r.pipeline()
        for lot in self.lots:
            pipe.hget(f"lot:{lot}", "vendu_total")
        return sum(int(x or 0) for x in pipe.execute())

    def appliquees(self):
        """Nombre de ventes distinctes présentes dans Redis (une clé vente:B-* par vente)."""
        return sum(1 for _ in self.r.scan_iter(match="vente:B-*", count=1000))

    def bilan(self):
        """Compare ce qui devrait être appliqué à ce qui l'est. perdues / doublees en unités."""
        v = self.vendu()
        return {"attendu": self.attendu, "applique": v,
                "perdues": max(0, self.attendu - v), "doublees": max(0, v - self.attendu)}

    def nettoyer(self):
        for motif in ("lot:BENCH-*", "risque:BENCH-*", "vente:B-*"):
            cles = list(self.r.scan_iter(match=motif, count=1000))
            for i in range(0, len(cles), 500):
                self.r.delete(*cles[i:i + 500])
        for lot in self.lots:
            self.r.srem("alertes:risque", lot)
            self.r.zrem("alertes:MB", lot)
        self.r.delete("alertes:MB")
        self.r.delete("stats:ventes")
        if self.stats_origine:
            self.r.hset("stats:ventes", mapping=self.stats_origine)
        topic(TOPIC_BENCH, "supprimer")
        topic("bench_kafka", "supprimer")
        shutil.rmtree(ROOT / "data" / "checkpoints" / "bench", ignore_errors=True)


# ---------------------------------------------------------------- job de streaming de test

def streaming_vivant():
    return dans_spark("pgrep -f '[v]entes_streaming.py'").returncode == 0


def demarrer_streaming():
    """Lance le job sur le topic de test. Renvoie la durée jusqu'à la première lecture prête."""
    debut = time.time()
    dans_spark(f"rm -f /tmp/bench_streaming.log; TOPIC_VENTES={TOPIC_BENCH} CHECKPOINT={CHECKPOINT_BENCH} "
               f"{SPARK_SUBMIT} /opt/jobs/ventes_streaming.py > /tmp/bench_streaming.log 2>&1", fond=True)
    ok = attendre(lambda: dans_spark("grep -q 'Risque calculé' /tmp/bench_streaming.log").returncode == 0,
                  timeout=240, pas=1)
    if ok is None:
        raise RuntimeError("le job de streaming ne démarre pas (voir /tmp/bench_streaming.log dans spark-master)")
    time.sleep(3)  # laisse démarrer la requête de lecture
    return time.time() - debut


def arreter_streaming(brutal=False):
    dans_spark(f"pkill {'-9' if brutal else '-15'} -f '[v]entes_streaming.py'; pkill {'-9' if brutal else '-15'} -f '[S]parkSubmit'")
    attendre(lambda: not streaming_vivant(), 30, pas=0.5)


# ---------------------------------------------------------------- benchmarks

def perf_kafka(_e):
    n, octets = 20000, 0
    topic("bench_kafka", "creer")
    msgs = [json.dumps({"vente_id": f"K-{i:07d}", "lot_id": "BENCH-0001", "produit_ref": "BENCH",
                        "magasin": "MB", "quantite": 1, "horodatage": "2026-12-02T10:00:00Z"})
            for i in range(n)]
    octets = sum(len(m) for m in msgs)
    sortie = {}
    for nom, conf in (("acks=all + idempotence (comme le générateur)", {}),
                      ("acks=1, sans idempotence", {"acks": "1", "enable.idempotence": False})):
        p = producteur(**conf)
        debut = time.time()
        for m in msgs:
            while True:
                try:
                    p.produce("bench_kafka", value=m)
                    break
                except BufferError:
                    p.poll(0.05)
            p.poll(0)
        p.flush(60)
        d = time.time() - debut
        sortie[f"production, {nom}"] = {"messages": n, "secondes": round(d, 2),
                                         "msg_par_s": round(n / d), "Mo_par_s": round(octets / d / 1e6, 2)}
    from confluent_kafka import Consumer
    c = Consumer({"bootstrap.servers": KAFKA_HOTE, "group.id": "bench-" + str(time.time()),
                  "auto.offset.reset": "earliest", "enable.auto.commit": False})
    c.subscribe(["bench_kafka"])
    lus, debut = 0, None
    limite = time.time() + 90
    while lus < 2 * n and time.time() < limite:
        m = c.poll(1.0)
        if m is None or m.error():
            continue
        debut = debut or time.time()
        lus += 1
    d = time.time() - debut if debut else float("nan")
    c.close()
    sortie["consommation"] = {"messages": lus, "secondes": round(d, 2), "msg_par_s": round(lus / d)}
    return sortie


def perf_redis(e):
    from ventes_streaming import LUA_VENTE
    script = e.r.register_script(LUA_VENTE)
    lat = []
    for i in range(2000):
        t = time.perf_counter()
        script(keys=[f"vente:B-RDS-{i}", f"lot:{e.lots[i % NB_LOTS]}"], args=[1, 3600, "x"])
        lat.append(time.perf_counter() - t)
    sortie = {"vente atomique (script Lua), un appel à la fois, en secondes": centiles(lat)}
    n = 50000
    pipe = e.r.pipeline(transaction=False)
    debut = time.time()
    for i in range(n):
        script(keys=[f"vente:B-RDP-{i}", f"lot:{e.lots[i % NB_LOTS]}"], args=[1, 3600, "x"], client=pipe)
    pipe.execute()
    d = time.time() - debut
    sortie["ventes atomiques en pipeline (comme Spark)"] = {"ventes": n, "secondes": round(d, 2),
                                                             "ventes_par_s": round(n / d)}
    lat = []
    for i in range(2000):
        t = time.perf_counter()
        e.r.hgetall(f"lot:{e.lots[i % NB_LOTS]}")
        lat.append(time.perf_counter() - t)
    sortie["lecture d'un lot (HGETALL), en secondes"] = centiles(lat)
    # Les ventes de ce test ont modifié le stock fictif : on remet les compteurs à zéro
    for lot in e.lots:
        e.r.hset(f"lot:{lot}", mapping={"stock_restant": 10 ** 9, "vendu_total": 0})
    for cle in list(e.r.scan_iter(match="vente:B-RD*", count=1000)):
        e.r.delete(cle)
    return sortie


def perf_mongo(_e):
    m = connexion_mongo()
    col = m["bench_tmp"]["historique"]
    docs = [{"lot_id": f"BENCH-{i % 150:04d}", "date_calcul": f"2026-12-02T{i % 24:02d}:00:00Z",
             "niveau_risque": "eleve", "taux_invendus": random.random() * 100, "stock": i} for i in range(20000)]
    debut = time.time()
    col.insert_many(docs)
    d_ins = time.time() - debut
    col.create_index("lot_id")
    lat = []
    for i in range(1000):
        t = time.perf_counter()
        col.find_one({"lot_id": f"BENCH-{i % 150:04d}"})
        lat.append(time.perf_counter() - t)
    debut = time.time()
    list(col.aggregate([{"$group": {"_id": "$lot_id", "moy": {"$avg": "$taux_invendus"}}}]))
    d_agg = time.time() - debut
    m.drop_database("bench_tmp")
    return {"insertion": {"documents": 20000, "secondes": round(d_ins, 2), "docs_par_s": round(20000 / d_ins)},
            "recherche d'un lot (index), en secondes": centiles(lat),
            "agrégation (moyenne par lot) sur 20 000 documents, en secondes": round(d_agg, 3)}


def perf_streaming(e):
    e.preparer()
    sortie = {"demarrage_du_job_s": round(demarrer_streaming(), 1)}
    # Latence : une vente isolée, du moment où on l'envoie à celui où le stock est modifié
    lat = []
    for _ in range(20):
        v = e.ventes(1)
        t = time.time()
        envoyer(v)
        d = attendre(lambda: e.r.exists(f"vente:{v[0]['vente_id']}"), 30, pas=0.02)
        lat.append(time.time() - t if d is not None else 30.0)
        time.sleep(random.random() * 2)  # décale par rapport au déclenchement toutes les 2 s
    sortie["latence_vente_isolee_s"] = centiles(lat)
    # Montée en charge : rafales de plus en plus grosses
    charges = []
    for n in (1000, 5000, 20000):
        avant = e.attendu
        v = e.ventes(n)
        cible = avant + sum(x["quantite"] for x in v)
        t = time.time()
        _, echec, d_envoi = envoyer(v)
        d = attendre(lambda: e.vendu() >= cible, 300, pas=0.25)
        total = time.time() - t
        charges.append({"ventes": n, "envoi_s": round(d_envoi, 2), "total_s": round(total, 2) if d else None,
                        "ventes_par_s": round(n / total) if d else None, "echec_envoi": echec})
    sortie["montee_en_charge"] = charges
    sortie["integrite"] = e.bilan()
    arreter_streaming()
    return sortie


# ---------------------------------------------------------------- tests de panne

def verifier(e, delai=180):
    """Attend que tout soit appliqué, puis compare. Renvoie (durée d'attente, bilan)."""
    d = attendre(lambda: e.vendu() >= e.attendu, delai, pas=0.25)
    return d, e.bilan()


def scenario_job(e):
    """Le job Spark est tué (kill -9) en pleine charge, puis relancé."""
    v = e.ventes(5000, dup=0.05)
    envoyer(v)
    time.sleep(3)
    appliquees_avant = e.vendu()
    arreter_streaming(brutal=True)
    partiel = e.vendu()
    t0 = time.time()
    demarrer_streaming()
    d, bilan = verifier(e)
    return {"panne": "job streaming tué (kill -9) pendant le traitement de 5 000 ventes (5 % de doublons)",
            "ventes_appliquees_au_moment_de_la_panne": f"{partiel} unités sur {e.attendu}",
            "reprise_s": round(time.time() - t0, 1), "termine": d is not None, "bilan": bilan}


def scenario_redis(e, brutal=False):
    v_avant = e.ventes(1000)
    envoyer(v_avant)
    verifier(e, 120)
    if brutal:
        # Rafale en cours de traitement quand Redis s'arrête sans prévenir
        envoyer(e.ventes(5000))
        time.sleep(2)
        dc("kill", "redis")
    else:
        dc("stop", "redis")
    envoyer(e.ventes(2000))
    time.sleep(8)
    job_vivant = streaming_vivant()
    t0 = time.time()
    dc("start", "redis")
    attendre_service("redis", 120)
    e.r = connexion_redis()
    redis_ok = time.time() - t0
    if not streaming_vivant():
        demarrer_streaming()
    d, bilan = verifier(e)
    return {"panne": "Redis " + ("tué (docker kill, sans arrêt propre)" if brutal else "arrêté proprement")
                     + " pendant l'envoi de ventes",
            "job_encore_vivant_pendant_la_panne": job_vivant,
            "redis_de_nouveau_disponible_s": round(redis_ok, 1),
            "reprise_totale_s": round(time.time() - t0, 1), "termine": d is not None, "bilan": bilan}


def scenario_kafka(e):
    envoyer(e.ventes(1000))
    verifier(e, 120)
    dc("stop", "kafka")
    # Pendant la panne : le producteur doit signaler l'échec, pas le taire
    apres = e.ventes(500)
    ok, echec, _ = envoyer(apres, **{"message.timeout.ms": 6000})
    job_vivant = streaming_vivant()
    t0 = time.time()
    dc("start", "kafka")
    attendre_service("kafka", 180)
    kafka_ok = time.time() - t0
    # Le producteur ayant signalé l'échec, la vente est renvoyée (comportement d'un client correct)
    ok2, echec2, _ = envoyer(apres)
    d, bilan = verifier(e, 180)
    return {"panne": "broker Kafka arrêté 15 s ; 500 ventes envoyées pendant la panne",
            "envoi_pendant_la_panne": {"confirmees": ok, "echecs_signales": echec},
            "renvoi_apres_reprise": {"confirmees": ok2, "echecs": echec2},
            "job_encore_vivant_pendant_la_panne": job_vivant,
            "kafka_de_nouveau_disponible_s": round(kafka_ok, 1),
            "reprise_totale_s": round(time.time() - t0, 1), "termine": d is not None, "bilan": bilan,
            "note": "les ventes en échec sont détectées par le producteur, puis renvoyées après la reprise"}


def scenario_mongo(e):
    dc("stop", "mongo")
    envoyer(e.ventes(1000))
    d, bilan = verifier(e, 120)
    # L'archivage ne doit lire que les vrais lots : on retire les risques de test
    for cle in list(e.r.scan_iter(match="risque:BENCH-*")):
        e.r.delete(cle)
    r1 = subprocess.run([sys.executable, str(ROOT / "scripts" / "historique_mongo.py")], cwd=ROOT,
                        capture_output=True, text=True, encoding="utf-8", errors="replace")
    t0 = time.time()
    dc("start", "mongo")
    attendre_service("mongo", 120)
    r2 = subprocess.run([sys.executable, str(ROOT / "scripts" / "historique_mongo.py")], cwd=ROOT,
                        capture_output=True, text=True, encoding="utf-8", errors="replace")
    return {"panne": "MongoDB arrêté ; envoi de 1 000 ventes ; archivage lancé pendant la panne",
            "streaming_sans_effet": {"termine": d is not None, "bilan": bilan},
            "archivage_pendant_la_panne": {"code_sortie": r1.returncode,
                                           "message": (r1.stdout + r1.stderr).strip().splitlines()[-1:] or ""},
            "archivage_apres_reprise": {"code_sortie": r2.returncode, "delai_s": round(time.time() - t0, 1),
                                        "message": (r2.stdout + r2.stderr).strip().splitlines()[-2:]}}


def scenario_worker(e):
    dc("stop", "spark-worker")
    envoyer(e.ventes(2000))
    d, bilan = verifier(e, 120)
    dc("start", "spark-worker")
    return {"panne": "worker Spark arrêté pendant le traitement de 2 000 ventes",
            "termine": d is not None, "bilan": bilan,
            "note": "les jobs tournent en mode local[2] dans spark-master : le worker n'est pas utilisé"}


SCENARIOS = {
    "job": ("Job de streaming tué", scenario_job),
    "redis": ("Redis arrêté proprement", scenario_redis),
    "redis-kill": ("Redis tué (crash)", lambda e: scenario_redis(e, brutal=True)),
    "kafka": ("Kafka arrêté", scenario_kafka),
    "mongo": ("MongoDB arrêté", scenario_mongo),
    "worker": ("Worker Spark arrêté", scenario_worker),
}


def lancer_pannes(noms):
    resultats = {}
    for cle in noms:
        titre, fonction = SCENARIOS[cle]
        print(f"\n=== {titre} ===", flush=True)
        e = Essai()
        try:
            e.preparer()
            arreter_streaming(brutal=True)
            demarrer_streaming()
            resultats[cle] = fonction(e)
        except Exception as exc:  # une panne mal gérée ne doit pas arrêter les autres scénarios
            resultats[cle] = {"erreur": f"{type(exc).__name__}: {exc}"}
        finally:
            arreter_streaming(brutal=True)
            dc("start", "redis", "kafka", "mongo", "spark-worker")
            for s in ("redis", "kafka", "mongo"):
                attendre_service(s, 120)
            try:
                e.r = connexion_redis()
                e.nettoyer()
            except Exception as exc:
                print("nettoyage incomplet :", exc, file=sys.stderr)
        print(json.dumps(resultats[cle], indent=2, ensure_ascii=False), flush=True)
    return resultats


def lancer_perf():
    e = Essai()
    resultats = {}
    try:
        e.preparer()
        arreter_streaming(brutal=True)
        for cle, f in (("kafka", perf_kafka), ("redis", perf_redis), ("mongodb", perf_mongo),
                       ("streaming", perf_streaming)):
            print(f"\n=== benchmark {cle} ===", flush=True)
            resultats[cle] = f(e)
            print(json.dumps(resultats[cle], indent=2, ensure_ascii=False), flush=True)
    finally:
        arreter_streaming(brutal=True)
        e.nettoyer()
    return resultats


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("mode", choices=["perf", "pannes"])
    ap.add_argument("--scenarios", nargs="*", choices=list(SCENARIOS), default=list(SCENARIOS))
    args = ap.parse_args()
    resultats = lancer_perf() if args.mode == "perf" else lancer_pannes(args.scenarios)
    (ROOT / "logs").mkdir(exist_ok=True)
    fichier = ROOT / "logs" / f"banc_essai_{args.mode}_{datetime.now():%Y%m%d_%H%M}.json"
    fichier.write_text(json.dumps(resultats, indent=2, ensure_ascii=False), encoding="utf-8")
    print(f"\nRésultats enregistrés dans {fichier}")


if __name__ == "__main__":
    main()
