#!/usr/bin/env python3
"""Recalcule les dates de péremption des lots d'Odoo à partir d'aujourd'hui.

Les dates du seed sont calculées au moment de son exécution : quelques semaines plus
tard, tous les lots sont périmés et plus rien ne peut se vendre. Ce script réutilise le
même jeu de données reproductible (même graine : mêmes lots, mêmes stocks, mêmes
durées de vie) mais avec des dates calculées depuis aujourd'hui, puis met à jour les
lots existants dans Odoo. Aucun lot n'est créé ni supprimé.

Après l'exécution, republier les lots dans Kafka (export_lots.py) et réinitialiser Redis
(voir le README) pour que la plateforme voie les nouvelles dates.

Utilisation :
    python scripts/rafraichir_dates_lots.py --dry-run   # affiche ce qui serait modifié
    python scripts/rafraichir_dates_lots.py             # met à jour Odoo
"""
import argparse
import sys
from collections import Counter

from seed_odoo import Odoo, build_dataset, load_config


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true", help="affiche sans modifier Odoo")
    args = ap.parse_args()

    _, lots = build_dataset()
    print(f"{len(lots)} lots calculés, péremption entre "
          f"{min(l['peremption'] for l in lots)} et {max(l['peremption'] for l in lots)}")
    if args.dry_run:
        print("(dry-run : rien n'a été modifié dans Odoo)")
        return

    cfg = load_config()
    for cle in ("ODOO_LOGIN", "ODOO_PASSWORD"):
        if not cfg.get(cle):
            sys.exit(f"{cle} manquant : ajoute-le dans .env")
    o = Odoo(cfg["ODOO_URL"], cfg["ODOO_DB"], cfg["ODOO_LOGIN"], cfg["ODOO_PASSWORD"])

    bilan = Counter()
    for l in lots:
        ids = o.call("stock.lot", "search",
                     [("name", "=", l["lot"]), ("product_id.default_code", "=", l["ref"])], limit=1)
        if not ids:
            bilan["absents"] += 1
            continue
        o.call("stock.lot", "write", ids, {"expiration_date": l["peremption"] + " 12:00:00"})
        bilan["modifies"] += 1
    print(f"{bilan['modifies']} lots mis à jour dans Odoo, {bilan['absents']} absents "
          "(le seed a-t-il été exécuté ?)")


if __name__ == "__main__":
    main()
