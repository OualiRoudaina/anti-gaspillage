from odoo.exceptions import AccessError
from odoo.tests import TransactionCase, tagged


@tagged("post_install", "-at_install", "lot_waste_risk")
class TestDroitsParMagasin(TransactionCase):
    """Chaque profil ne voit et ne modifie que ce que son rôle autorise."""

    @classmethod
    def setUpClass(cls):
        super().setUpClass()
        Warehouse = cls.env["stock.warehouse"]
        cls.wh_a = Warehouse.create({"name": "Test magasin A", "code": "TA"})
        cls.wh_b = Warehouse.create({"name": "Test magasin B", "code": "TB"})
        produit = cls.env["product.product"].create(
            {"name": "Produit test droits", "is_storable": True, "tracking": "lot", "list_price": 10.0}
        )
        Lot = cls.env["stock.lot"]
        cls.lot_a = Lot.create({"name": "T-LOT-A", "product_id": produit.id, "waste_store": "TA",
                                "waste_risk_level": "eleve", "waste_discount": 30,
                                "waste_projected_unsold": 5})
        cls.lot_b = Lot.create({"name": "T-LOT-B", "product_id": produit.id, "waste_store": "TB",
                                "waste_risk_level": "faible"})

        def utilisateur(login, groupes, entrepots=()):
            return cls.env["res.users"].with_context(no_reset_password=True).create({
                "name": login, "login": login, "email": f"{login}@test.local",
                "groups_id": [(6, 0, [cls.env.ref(g).id for g in groupes])],
                "waste_warehouse_ids": [(6, 0, [w.id for w in entrepots])],
            })

        cls.resp_a = utilisateur("test_resp_a", ["lot_waste_risk.group_waste_store_manager"], [cls.wh_a])
        cls.resp_ab = utilisateur("test_resp_ab", ["lot_waste_risk.group_waste_store_manager"],
                                  [cls.wh_a, cls.wh_b])
        cls.direction = utilisateur("test_direction", ["lot_waste_risk.group_waste_director"])
        cls.achats = utilisateur("test_achats", ["lot_waste_risk.group_waste_purchase"])
        cls.compta = utilisateur("test_compta", ["lot_waste_risk.group_waste_accountant"])

    def _noms(self, user):
        lots = self.env["stock.lot"].with_user(user).search([("name", "in", ["T-LOT-A", "T-LOT-B"])])
        return set(lots.mapped("name"))

    def test_responsable_ne_voit_que_son_magasin(self):
        self.assertEqual(self._noms(self.resp_a), {"T-LOT-A"})

    def test_responsable_de_deux_magasins(self):
        self.assertEqual(self._noms(self.resp_ab), {"T-LOT-A", "T-LOT-B"})

    def test_responsable_sans_magasin_ne_voit_rien(self):
        sans = self.resp_a.copy({"login": "test_resp_vide", "waste_warehouse_ids": [(5, 0, 0)]})
        self.assertEqual(self._noms(sans), set())

    def test_responsable_ne_lit_pas_un_autre_magasin(self):
        with self.assertRaises(AccessError):
            self.lot_b.with_user(self.resp_a).read(["name", "waste_risk_level"])

    def test_responsable_ne_modifie_pas_un_autre_magasin(self):
        with self.assertRaises(AccessError):
            self.lot_b.with_user(self.resp_a).write({"ref": "intrus"})

    def test_responsable_modifie_son_magasin(self):
        self.lot_a.with_user(self.resp_a).write({"ref": "ok"})
        self.assertEqual(self.lot_a.ref, "ok")

    def test_direction_voit_tout(self):
        self.assertEqual(self._noms(self.direction), {"T-LOT-A", "T-LOT-B"})

    def test_achats_lecture_seule_sur_tous_les_magasins(self):
        self.assertEqual(self._noms(self.achats), {"T-LOT-A", "T-LOT-B"})
        with self.assertRaises(AccessError):
            self.lot_a.with_user(self.achats).write({"ref": "interdit"})

    def test_comptable_lecture_seule_sur_tous_les_magasins(self):
        self.assertEqual(self._noms(self.compta), {"T-LOT-A", "T-LOT-B"})
        with self.assertRaises(AccessError):
            self.lot_a.with_user(self.compta).write({"ref": "interdit"})

    def test_champs_du_formulaire_lisibles_par_achats(self):
        champs = ["waste_store", "waste_risk_level", "waste_risk_rate", "waste_projected_unsold",
                  "waste_discount", "waste_sales_speed", "waste_days_left", "waste_risk_updated",
                  "name", "product_id"]
        valeurs = self.lot_a.with_user(self.achats).read(champs)
        self.assertEqual(valeurs[0]["waste_discount"], 30)

    def test_rapport_limite_au_magasin(self):
        """Sans sélection, le PDF ne couvre que les lots à risque que l'utilisateur peut lire ;
        réclamer explicitement le lot d'un autre magasin est refusé."""
        self.lot_b.waste_risk_level = "a_surveiller"
        rapport = self.env["report.lot_waste_risk.report_lots_risk"].with_user(self.resp_a)
        valeurs = rapport._get_report_values([])
        noms = {m["nom"] for m in valeurs["magasins"]}
        self.assertIn("TA", noms)
        self.assertNotIn("TB", noms)
        with self.assertRaises(AccessError):
            rapport._get_report_values([self.lot_b.id])

    def test_activite_de_remise_pour_le_responsable_du_magasin(self):
        self.lot_a._create_discount_activities()
        activites = self.lot_a.activity_ids
        self.assertEqual(len(activites), 1)
        self.assertEqual(activites.user_id, self.resp_a)
