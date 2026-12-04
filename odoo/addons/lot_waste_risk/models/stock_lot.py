from odoo import api, fields, models


PREFIXE_REMISE = "Appliquer la remise de"


class StockLot(models.Model):
    _inherit = "stock.lot"

    waste_store = fields.Char(
        string="Magasin", readonly=True, index=True, copy=False
    )
    waste_risk_level = fields.Selection(
        [("faible", "Faible"), ("a_surveiller", "À surveiller"), ("eleve", "Élevé")],
        string="Niveau de risque",
        readonly=True,
        index=True,
        copy=False,
    )
    waste_risk_rate = fields.Float(
        string="Taux d'invendus projeté (%)", readonly=True, copy=False, digits=(16, 2)
    )
    waste_projected_unsold = fields.Float(
        string="Invendus projetés", readonly=True, copy=False, digits=(16, 2)
    )
    waste_sales_speed = fields.Float(
        string="Vitesse de vente (unités/jour)", readonly=True, copy=False, digits=(16, 2)
    )
    waste_days_left = fields.Float(
        string="Jours restants", readonly=True, copy=False, digits=(16, 2)
    )
    waste_discount = fields.Integer(
        string="Remise recommandée (%)", readonly=True, copy=False
    )
    waste_currency_id = fields.Many2one(
        "res.currency", related="company_id.currency_id", string="Devise"
    )
    waste_value_at_risk = fields.Monetary(
        string="Valeur à risque",
        currency_field="waste_currency_id",
        compute="_compute_waste_value_at_risk",
        store=True,
        help="Invendus projetés multipliés par le prix de vente du produit : "
             "le chiffre d'affaires qu'on perdrait si rien n'est fait.",
    )
    waste_risk_updated = fields.Datetime(
        string="Risque mis à jour le", readonly=True, copy=False
    )

    @api.depends("waste_projected_unsold", "product_id.list_price")
    def _compute_waste_value_at_risk(self):
        for lot in self:
            lot.waste_value_at_risk = lot.waste_projected_unsold * lot.product_id.list_price

    def _waste_store_manager(self):
        """Responsable du magasin du lot (premier utilisateur actif qui le gère), sinon vide."""
        self.ensure_one()
        if not self.waste_store:
            return self.env["res.users"]
        groupe = self.env.ref("lot_waste_risk.group_waste_store_manager")
        return self.env["res.users"].sudo().search([
            ("waste_warehouse_ids.code", "=", self.waste_store),
            ("groups_id", "in", groupe.id),
            ("active", "=", True),
        ], order="id", limit=1)

    def _create_discount_activities(self):
        """Crée une activité « Appliquer la remise » pour chaque lot à risque élevé.

        Une activité identique déjà ouverte n'est pas recréée : la méthode peut donc
        être relancée sans produire de doublons. Retourne le nombre d'activités créées.
        """
        admin = self.env.ref("base.user_admin", raise_if_not_found=False) or self.env.user
        creees = 0
        for lot in self.filtered(
            lambda l: l.waste_risk_level == "eleve" and l.waste_discount > 0
        ):
            resume = f"{PREFIXE_REMISE} {lot.waste_discount} %"
            ouvertes = lot.activity_ids.filtered(
                lambda a: (a.summary or "").startswith(PREFIXE_REMISE)
            )
            identiques = ouvertes.filtered(lambda a: a.summary == resume)
            # Une remise qui a changé remplace l'ancienne activité encore ouverte
            (ouvertes - identiques).unlink()
            if identiques:
                continue
            responsable = lot._waste_store_manager() or lot.product_id.responsible_id or admin
            lot.activity_schedule(
                "mail.mail_activity_data_todo",
                summary=resume,
                note=(
                    f"Lot {lot.name} ({lot.product_id.display_name}"
                    f"{', magasin ' + lot.waste_store if lot.waste_store else ''}) : "
                    f"{lot.waste_risk_rate:.0f} % d'invendus projetés, "
                    f"{lot.waste_days_left:.1f} jour(s) restant(s)."
                ),
                user_id=responsable.id,
            )
            creees += 1
        return creees

    @api.model
    def _cron_apply_discount_activities(self):
        """Tâche planifiée : traite tous les lots à risque élevé avec une remise."""
        lots = self.search(
            [("waste_risk_level", "=", "eleve"), ("waste_discount", ">", 0)]
        )
        creees = lots._create_discount_activities()
        # Les lots qui ne sont plus à risque élevé n'ont plus besoin de l'activité
        obsoletes = self.search([
            ("activity_ids.summary", "=like", PREFIXE_REMISE + "%"),
            "|", ("waste_risk_level", "!=", "eleve"), ("waste_discount", "<=", 0),
        ])
        obsoletes.activity_ids.filtered(
            lambda a: (a.summary or "").startswith(PREFIXE_REMISE)
        ).unlink()
        return creees
