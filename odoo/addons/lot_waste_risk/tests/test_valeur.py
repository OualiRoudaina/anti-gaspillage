from odoo.tests import TransactionCase, tagged


@tagged("post_install", "-at_install", "lot_waste_risk")
class TestValeurARisque(TransactionCase):
    """La valeur à risque (euros) = invendus projetés x prix de vente du produit."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        cls.produit = cls.env["product.product"].create(
            {"name": "Produit test valeur", "is_storable": True, "tracking": "lot", "list_price": 4.0}
        )
        cls.lot = cls.env["stock.lot"].create({
            "name": "V-LOT-1", "product_id": cls.produit.id, "waste_store": "TV",
            "waste_risk_level": "eleve", "waste_projected_unsold": 25,
        })

    def test_valeur_calculee(self):
        self.assertAlmostEqual(self.lot.waste_value_at_risk, 100.0)

    def test_valeur_suit_les_invendus_projetes(self):
        self.lot.waste_projected_unsold = 10
        self.assertAlmostEqual(self.lot.waste_value_at_risk, 40.0)

    def test_valeur_suit_le_prix_du_produit(self):
        self.produit.list_price = 5.0
        self.assertAlmostEqual(self.lot.waste_value_at_risk, 125.0)

    def test_lot_sans_invendu_vaut_zero(self):
        self.lot.waste_projected_unsold = 0
        self.assertEqual(self.lot.waste_value_at_risk, 0.0)

    def test_total_par_magasin(self):
        """Ce que le pivot, le graphique et les en-têtes du tableau de bord additionnent."""
        autre = self.env["stock.lot"].create({
            "name": "V-LOT-2", "product_id": self.produit.id, "waste_store": "TV",
            "waste_risk_level": "a_surveiller", "waste_projected_unsold": 5,
        })
        groupes = self.env["stock.lot"].read_group(
            [("waste_store", "=", "TV")], ["waste_value_at_risk:sum"], ["waste_store"])
        self.assertEqual(len(groupes), 1)
        self.assertAlmostEqual(groupes[0]["waste_value_at_risk"], 100.0 + autre.waste_value_at_risk)

    def test_rapport_contient_la_valeur(self):
        rapport = self.env["report.lot_waste_risk.report_lots_risk"]
        valeurs = rapport._get_report_values([self.lot.id])
        magasin = valeurs["magasins"][0]
        self.assertAlmostEqual(magasin["lignes"][0]["valeur"], 100.0)
        self.assertAlmostEqual(magasin["valeur_totale"], 100.0)
        self.assertAlmostEqual(valeurs["valeur_totale"], 100.0)
        self.assertTrue(valeurs["devise"])

    def test_tableau_de_bord_barre_de_progression(self):
        """Le kanban groupé par magasin compte les lots par niveau de risque."""
        compteurs = self.env["stock.lot"].read_progress_bar(
            [("waste_store", "=", "TV")], "waste_store",
            {"field": "waste_risk_level", "colors": {"eleve": "danger"}})
        self.assertEqual(compteurs["TV"]["eleve"], 1)
