#!/usr/bin/env python3
"""Crée dans Odoo les comptes de démonstration des profils du module `lot_waste_risk`.

    resp.m1 / resp.m2 / resp.m3 : Responsable de magasin (un magasin chacun)
    direction                   : Direction, tous les magasins
    achats                      : Achats, lecture seule
    comptable                   : Comptable, lecture seule

Les comptes sont créés avec le mot de passe `ODOO_DEMO_PASSWORD` lu dans .env (aucun mot de passe
n'est écrit dans le code). Le script est rejouable : un compte existant voit seulement ses
groupes et ses magasins remis à jour, son mot de passe n'est jamais modifié.

Utilisation :
    python scripts/creer_utilisateurs_odoo.py             # crée ou met à jour les comptes
    python scripts/creer_utilisateurs_odoo.py --dry-run   # affiche sans rien modifier
"""
import argparse
import sys

from seed_odoo import Odoo, load_config

MODULE = "lot_waste_risk"
DOMAINE = "antigaspi.local"

# (identifiant, nom affiché, groupe du module, codes des entrepôts gérés)
COMPTES = [
    ("resp.m1", "Responsable Magasin 1 - Centre", "group_waste_store_manager", ["M1"]),
    ("resp.m2", "Responsable Magasin 2 - Nord", "group_waste_store_manager", ["M2"]),
    ("resp.m3", "Responsable Magasin 3 - Sud", "group_waste_store_manager", ["M3"]),
    ("direction", "Direction", "group_waste_director", []),
    ("achats", "Achats", "group_waste_purchase", []),
    ("comptable", "Comptable", "group_waste_accountant", []),
]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--dry-run", action="store_true", help="affiche sans rien modifier")
    args = ap.parse_args()

    cfg = load_config()
    for cle in ("ODOO_LOGIN", "ODOO_PASSWORD"):
        if not cfg.get(cle):
            sys.exit(f"{cle} manquant : ajoute-le dans .env")
    mot_de_passe = cfg.get("ODOO_DEMO_PASSWORD")
    if not mot_de_passe and not args.dry_run:
        sys.exit("ODOO_DEMO_PASSWORD manquant : ajoute-le dans .env (mot de passe des comptes de démonstration)")

    o = Odoo(cfg["ODOO_URL"], cfg["ODOO_DB"], cfg["ODOO_LOGIN"], cfg["ODOO_PASSWORD"])

    groupes = {}
    for g in o.call("ir.model.data", "search_read",
                    [("module", "=", MODULE), ("model", "=", "res.groups")], fields=["name", "res_id"]):
        groupes[g["name"]] = g["res_id"]
    manquants = {c[2] for c in COMPTES} - set(groupes)
    if manquants:
        sys.exit(f"Groupes introuvables {sorted(manquants)} : le module {MODULE} est-il à jour ? "
                 f"(docker compose exec odoo odoo -d {cfg['ODOO_DB']} -u {MODULE} --stop-after-init)")

    entrepots = {w["code"]: w["id"] for w in o.call("stock.warehouse", "search_read", [], fields=["code"])}

    for identifiant, nom, groupe, codes in COMPTES:
        login = f"{identifiant}@{DOMAINE}"
        absents = [c for c in codes if c not in entrepots]
        if absents:
            sys.exit(f"Entrepôt(s) {absents} introuvable(s) : le seed Odoo a-t-il été exécuté ?")
        valeurs = {
            "groups_id": [(4, groupes[groupe])],
            "waste_warehouse_ids": [(6, 0, [entrepots[c] for c in codes])],
        }
        existants = o.call("res.users", "search", [("login", "=", login)], limit=1)
        action = "mis à jour" if existants else "créé"
        magasins = ", ".join(codes) or "tous les magasins"
        if args.dry_run:
            print(f"(dry-run) {login} : serait {action} ({magasins})")
            continue
        if existants:
            o.call("res.users", "write", existants, valeurs)
        else:
            o.call("res.users", "create", {"name": nom, "login": login, "email": login,
                                           "password": mot_de_passe, **valeurs})
        print(f"{login} : {action} ({magasins})")


if __name__ == "__main__":
    main()
