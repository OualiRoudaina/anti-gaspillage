#!/usr/bin/env python3
"""Générateur de ventes simulées : publie dans le topic Kafka `ventes`.

Il lit d'abord les lots dans le topic `lots` (publiés par export_lots.py), puis simule des
ventes en vendant en priorité le lot qui périme le plus tôt (règle FEFO). Il suit lui-même le
stock restant de chaque lot, donc il ne vend jamais plus que ce qui existe.

Message (JSON, clé Kafka = magasin, donc une partition par magasin en pratique) :
    {"vente_id": "V-1a2b3c4d5e6f7a8b", "lot_id": "LOT-2026-0042", "produit_ref": "LAI001",
     "magasin": "M2", "quantite": 2, "horodatage": "2026-10-19T16:50:03Z"}

`vente_id` est unique : c'est ce qui permet à Spark d'ignorer une vente reçue deux fois.
Avec --dup-rate, une partie des ventes est volontairement envoyée deux fois (même vente_id)
pour tester cette déduplication.

Utilisation :
    pip install confluent-kafka
    python generator/generateur_ventes.py --count 300 --rate 10
    python generator/generateur_ventes.py --dry-run --count 5      # affiche, n'envoie rien
    python generator/generateur_ventes.py --count 1500 --history-days 6   # historique sur 6 jours, sans attendre
"""
import argparse
import json
import os
import random
import sys
import time
import uuid
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone

TOPIC_LOTS = "lots"
TOPIC_VENTES = "ventes"


def port_kafka_externe():
    """Port Kafka exposé sur le PC : KAFKA_EXTERNAL_PORT du fichier .env, sinon 29092."""
    env = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), ".env")
    try:
        with open(env, encoding="utf-8") as f:
            for ligne in f:
                if ligne.strip().startswith("KAFKA_EXTERNAL_PORT="):
                    valeur = ligne.split("=", 1)[1].strip().strip("\"'")
                    if valeur.isdigit():
                        return valeur
    except OSError:
        pass
    return "29092"


def charger_lots(bootstrap, delai_max=30):
    """Lit tout le topic `lots` et garde le dernier état de chaque lot."""
    from confluent_kafka import Consumer, KafkaError

    c = Consumer({
        "bootstrap.servers": bootstrap,
        "group.id": "generateur-" + uuid.uuid4().hex[:8],  # groupe jetable : on relit tout
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.partition.eof": True,
    })
    nb_partitions = len(c.list_topics(TOPIC_LOTS, timeout=10).topics[TOPIC_LOTS].partitions)
    c.subscribe([TOPIC_LOTS])
    lots, termines, debut = {}, set(), time.time()
    while len(termines) < nb_partitions and time.time() - debut < delai_max:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                termines.add(msg.partition())
                continue
            sys.exit(f"Erreur Kafka : {msg.error()}")
        m = json.loads(msg.value())
        lots[m["lot_id"]] = m  # un lot republié remplace l'ancien état
    c.close()
    return list(lots.values())


def multiplicateur(maintenant):
    """Les ventes sont plus fortes le week-end et aux heures de pointe."""
    m = 1.0
    if maintenant.weekday() >= 5:
        m *= 1.4
    if 11 <= maintenant.hour <= 13 or 17 <= maintenant.hour <= 19:
        m *= 1.5
    return m


class Simulateur:
    def __init__(self, lots, seed=None):
        self.rnd = random.Random(seed)  # la graine ne sert qu'aux choix, pas aux vente_id
        self.reste = {l["lot_id"]: l["stock_restant"] for l in lots}
        # (magasin, produit) -> lots triés du plus proche de la péremption au plus lointain
        self.lots_par_cle = defaultdict(list)
        for l in sorted(lots, key=lambda l: l.get("date_limite") or "9999"):
            self.lots_par_cle[(l["magasin"], l["produit_ref"])].append(l)
        # Demande de chaque (magasin, produit) : proportionnelle au rythme qu'il faudrait pour
        # écouler ses lots avant leur date limite (stock / jours restants), multipliée par un
        # aléa. Un facteur < 1 donne un produit qui se vend moins bien que prévu (lots à risque),
        # un facteur > 1 un produit qui part bien. Sans cela, les stocks (20 à 250 unités) sont
        # sans rapport avec les ventes et presque tous les lots sortent en risque élevé.
        maintenant = datetime.now(timezone.utc)
        self.cles = list(self.lots_par_cle)
        self.poids = []
        for cle in self.cles:
            besoin = 0.0
            for l in self.lots_par_cle[cle]:
                limite = l.get("date_limite")
                jours = 7.0
                if limite:
                    fin = datetime.fromisoformat(limite.replace("Z", "+00:00"))
                    jours = max((fin - maintenant).total_seconds() / 86400, 1.0)
                besoin += l["stock_restant"] / jours
            self.poids.append(besoin * self.rnd.uniform(0.25, 1.5))

    def prochaine_vente(self, maintenant):
        maintenant_iso = maintenant.strftime("%Y-%m-%dT%H:%M:%SZ")
        for _ in range(30):  # on réessaie si le produit choisi n'a plus de lot vendable
            magasin, ref = self.rnd.choices(self.cles, weights=self.poids)[0]
            lot = next((l for l in self.lots_par_cle[(magasin, ref)]
                        if self.reste[l["lot_id"]] > 0
                        and (not l.get("date_limite") or l["date_limite"] > maintenant_iso)), None)
            if lot is None:
                continue
            quantite = min(self.rnd.choice([1, 1, 1, 2, 2, 3]), self.reste[lot["lot_id"]])
            self.reste[lot["lot_id"]] -= quantite
            return {
                "vente_id": "V-" + uuid.uuid4().hex[:16],
                "lot_id": lot["lot_id"],
                "produit_ref": ref,
                "magasin": magasin,
                "quantite": quantite,
                "horodatage": maintenant_iso,
            }
        return None


def executer(sim, emettre, count, rate, duree=None, dup_rate=0.0, dormir=time.sleep):
    stats = Counter()
    debut = time.time()
    while stats["ventes"] < count and (not duree or time.time() - debut < duree):
        maintenant = datetime.now(timezone.utc)
        vente = sim.prochaine_vente(maintenant)
        if vente is None:
            print("Plus aucun lot vendable : arrêt.")
            break
        emettre(vente)
        stats["ventes"] += 1
        stats["magasin " + vente["magasin"]] += 1
        if sim.rnd.random() < dup_rate:  # même vente_id, envoyée une 2e fois
            emettre(vente)
            stats["doublons"] += 1
        dormir(sim.rnd.expovariate(rate * multiplicateur(maintenant)))
    return stats


def executer_historique(sim, emettre, count, jours, dup_rate=0.0):
    """Génère `count` ventes réparties sur les `jours` derniers jours, sans attendre.

    L'horloge est simulée : les ventes portent des horodatages passés (plus fortes le
    week-end et aux heures de pointe), ce qui permet au batch de calculer de vraies
    vitesses de vente par jour. Le streaming les traite comme n'importe quelle vente.
    """
    stats = Counter()
    maintenant = datetime.now(timezone.utc)
    t = maintenant - timedelta(days=jours)
    pas = jours * 86400 / count  # écart moyen entre deux ventes, en secondes
    while stats["ventes"] < count and t < maintenant:
        vente = sim.prochaine_vente(t)
        if vente is None:
            print("Plus aucun lot vendable : arrêt.")
            break
        emettre(vente)
        stats["ventes"] += 1
        stats["magasin " + vente["magasin"]] += 1
        if sim.rnd.random() < dup_rate:
            emettre(vente)
            stats["doublons"] += 1
        t += timedelta(seconds=sim.rnd.expovariate(multiplicateur(t) / pas))
    return stats


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--count", type=int, default=300, help="nombre de ventes à générer (défaut 300)")
    ap.add_argument("--rate", type=float, default=5.0, help="ventes par seconde en moyenne (défaut 5)")
    ap.add_argument("--duration", type=float, help="durée maximale en secondes")
    ap.add_argument("--dup-rate", type=float, default=0.0, help="part de ventes envoyées en double, ex. 0.05")
    ap.add_argument("--history-days", type=int, help="génère les ventes sur les N derniers jours, sans attendre")
    ap.add_argument("--seed", type=int, help="graine pour des choix reproductibles")
    ap.add_argument("--dry-run", action="store_true", help="affiche les ventes sans les envoyer")
    args = ap.parse_args()

    try:
        from confluent_kafka import Producer
    except ImportError:
        sys.exit("Module manquant : pip install confluent-kafka")

    bootstrap = os.environ.get("KAFKA_BOOTSTRAP") or f"localhost:{port_kafka_externe()}"
    lots = charger_lots(bootstrap)
    if not lots:
        sys.exit("Aucun lot dans le topic 'lots' : lance d'abord scripts/export_lots.py")
    print(f"{len(lots)} lots chargés depuis Kafka")
    sim = Simulateur(lots, args.seed)

    if args.dry_run:
        stats = executer(sim, lambda v: print(json.dumps(v, ensure_ascii=False)), args.count,
                         args.rate, args.duration, args.dup_rate, dormir=lambda s: None)
    else:
        producer = Producer({"bootstrap.servers": bootstrap, "acks": "all", "enable.idempotence": True})

        def emettre(v):
            producer.produce(TOPIC_VENTES, key=v["magasin"], value=json.dumps(v, ensure_ascii=False))
            producer.poll(0)

        if args.history_days:
            stats = executer_historique(sim, emettre, args.count, args.history_days, args.dup_rate)
        else:
            stats = executer(sim, emettre, args.count, args.rate, args.duration, args.dup_rate)
        if producer.flush(30):
            sys.exit("Certains messages n'ont pas pu être envoyés")
    envoyes = stats["ventes"] + stats["doublons"]
    print(f"{stats['ventes']} ventes ({stats['doublons']} doublons volontaires) = {envoyes} messages "
          f"{'générés' if args.dry_run else 'publiés'} dans '{TOPIC_VENTES}'")
    for cle in sorted(k for k in stats if k.startswith("magasin")):
        print(f"  {cle} : {stats[cle]}")


if __name__ == "__main__":
    main()