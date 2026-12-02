"""Tests de la synchronisation Redis -> Odoo (sans Odoo ni Redis).

Lancer : python -m unittest discover -s tests -v
"""
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import sync_risque_odoo as sync  # noqa: E402


class FauxOdoo:
    """Simule l'appel XML-RPC : lots = {nom: [ids]}."""

    def __init__(self, lots):
        self.lots = lots
        self.ecritures = []

    def call(self, model, method, *args, **kwargs):
        if method == "search_read":
            noms = args[0][0][2]
            return [{"id": i, "name": n} for n in noms for i in self.lots.get(n, [])]
        if method == "write":
            self.ecritures.append((args[0], args[1]))
            return True
        raise AssertionError(method)


class TestSynchronisation(unittest.TestCase):
    RISQUES = {"L1": {"waste_risk_level": "eleve"}, "L2": {"waste_risk_level": "faible"},
               "L3": {"waste_risk_level": "faible"}, "L4": {"waste_risk_level": "eleve"}}

    def test_ecriture_ignore_absents_et_ambigus(self):
        odoo = FauxOdoo({"L1": [11], "L2": [21, 22], "L3": [31]})  # L2 ambigu, L4 absent
        mis_a_jour, introuvables, ambigus = sync.synchroniser(odoo, self.RISQUES)
        self.assertEqual(mis_a_jour, 2)
        self.assertEqual(introuvables, ["L4"])
        self.assertEqual(ambigus, ["L2"])
        self.assertEqual([e[0] for e in odoo.ecritures], [[11], [31]])

    def test_lots_traites_par_paquets(self):
        sync.TAILLE_LOT, ancien = 2, sync.TAILLE_LOT
        try:
            odoo = FauxOdoo({n: [i] for i, n in enumerate(self.RISQUES, 1)})
            self.assertEqual(sync.synchroniser(odoo, self.RISQUES)[0], 4)
        finally:
            sync.TAILLE_LOT = ancien

    def test_valeurs_et_dates(self):
        v = sync.construire_valeurs({"niveau_risque": "eleve", "magasin": "M2", "taux_invendus": "60",
                                     "remise_recommandee": "30", "date_calcul": "2026-11-07T10:30:00+00:00"})
        self.assertEqual((v["waste_store"], v["waste_discount"], v["waste_risk_updated"]),
                         ("M2", 30, "2026-11-07 10:30:00"))
        self.assertIsNone(sync.construire_valeurs({"niveau_risque": "inconnu"}))


if __name__ == "__main__":
    unittest.main()
