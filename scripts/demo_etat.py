#!/usr/bin/env python3
"""Affiche l'état de la plateforme dans Redis, pour la démonstration.

    python scripts/demo_etat.py                 # compteurs du streaming, lots par niveau, 5 lots les plus à risque
    python scripts/demo_etat.py --lot LOT-2026-0042   # le détail d'un lot (stock, ventes, risque, remise)
    python scripts/demo_etat.py --suivre        # rafraîchit toutes les 2 s (Ctrl+C pour arrêter)
"""
import argparse
import sys
import time
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

for _flux in (sys.stdout, sys.stderr):
    try:
        _flux.reconfigure(encoding="utf-8", errors="replace")
    except AttributeError:
        pass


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


def connexion():
    try:
        import redis
    except ImportError:
        sys.exit("Module manquant : pip install redis")
    env = lire_env()
    return redis.Redis(host="localhost", port=int(env.get("REDIS_PORT", 6379)),
                       password=env.get("REDIS_PASSWORD") or None, decode_responses=True)


def afficher_lot(r, lot_id):
    lot = r.hgetall(f"lot:{lot_id}")
    if not lot:
        sys.exit(f"Lot inconnu dans Redis : {lot_id}")
    print(f"Lot {lot_id} - {lot.get('produit', '?')} - magasin {lot.get('magasin', '?')}")
    print(f"  stock initial : {lot.get('stock_initial')}   stock restant : {lot.get('stock_restant')}   "
          f"vendu : {lot.get('vendu_total')}")
    print(f"  date limite : {lot.get('date_limite')}   jours restants : {lot.get('jours_restants')}")
    print(f"  vitesse : {lot.get('vitesse')} / jour (source : {lot.get('vitesse_source')})")
    print(f"  risque : {lot.get('niveau')}   taux d'invendus : {lot.get('taux_invendus')} %   "
          f"remise recommandée : {lot.get('remise')} %")


def afficher_synthese(r):
    stats = r.hgetall("stats:ventes")
    print("Streaming :", {k: int(v) for k, v in stats.items()} or "aucune vente reçue")
    niveaux, lignes = Counter(), []
    for cle in r.scan_iter(match="lot:LOT-*", count=500):
        lot = r.hgetall(cle)
        niveaux[lot.get("niveau", "?")] += 1
        try:
            lignes.append((float(lot.get("taux_invendus", 0)), cle.split(":", 1)[1], lot))
        except ValueError:
            pass
    total = sum(niveaux.values())
    print(f"Lots suivis : {total}  ->  " + ", ".join(
        f"{n} : {niveaux.get(n, 0)}" for n in ("faible", "a_surveiller", "eleve")))
    print("Les 5 lots les plus à risque :")
    for taux, lot_id, lot in sorted(lignes, reverse=True)[:5]:
        print(f"  {lot_id}  {lot.get('produit', '')[:28]:28}  magasin {lot.get('magasin')}  "
              f"stock {lot.get('stock_restant'):>6}  invendus {taux:5.1f} %  remise {lot.get('remise')} %")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--lot", help="détail d'un lot")
    ap.add_argument("--suivre", action="store_true", help="rafraîchit toutes les 2 secondes")
    args = ap.parse_args()
    r = connexion()
    if args.lot:
        afficher_lot(r, args.lot)
        return
    try:
        while True:
            afficher_synthese(r)
            if not args.suivre:
                return
            print("-" * 60)
            time.sleep(2)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
