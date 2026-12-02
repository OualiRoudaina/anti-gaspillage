"""Tests de l'enchaînement quotidien (sans Docker).

Lancer : python -m unittest discover -s tests -v
"""
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import pipeline_quotidien as pq  # noqa: E402


class TestEtapes(unittest.TestCase):
    def test_ordre(self):
        self.assertEqual([n for n, _ in pq.construire_etapes("py")],
                         ["batch", "risque", "historique", "odoo"])


class TestExecuter(unittest.TestCase):
    def test_tout_passe(self):
        vus = []
        code = pq.executer([("a", ["a"]), ("b", ["b"])], lambda c: (vus.append(c) or (0, "ok")), lambda _: None)
        self.assertEqual(code, 0)
        self.assertEqual(vus, [["a"], ["b"]])

    def test_arret_a_la_premiere_erreur(self):
        vus, journal = [], []

        def lancer(cmd):
            vus.append(cmd)
            return (1, "boum") if cmd == ["b"] else (0, "")

        code = pq.executer([("a", ["a"]), ("b", ["b"]), ("c", ["c"])], lancer, journal.append)
        self.assertEqual(code, 1)
        self.assertEqual(vus, [["a"], ["b"]])  # « c » n'est pas lancée
        self.assertTrue(any("ÉCHEC" in l for l in journal))


class TestVerrou(unittest.TestCase):
    def test_deux_executions_simultanees_refusees(self):
        with tempfile.TemporaryDirectory() as d:
            verrou = Path(d) / "p.lock"
            self.assertTrue(pq.prendre_verrou(verrou))
            self.assertFalse(pq.prendre_verrou(verrou))
            pq.liberer_verrou(verrou)
            self.assertTrue(pq.prendre_verrou(verrou))

    def test_verrou_perime_est_repris(self):
        with tempfile.TemporaryDirectory() as d:
            verrou = Path(d) / "p.lock"
            self.assertTrue(pq.prendre_verrou(verrou))
            plus_tard = verrou.stat().st_mtime + pq.LOCK_PERIME_APRES + 1
            self.assertTrue(pq.prendre_verrou(verrou, maintenant=lambda: plus_tard))


if __name__ == "__main__":
    unittest.main()
