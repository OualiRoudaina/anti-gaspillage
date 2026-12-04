from odoo import fields, models


class ResUsers(models.Model):
    _inherit = "res.users"

    waste_warehouse_ids = fields.Many2many(
        "stock.warehouse",
        "waste_user_warehouse_rel",
        "user_id",
        "warehouse_id",
        string="Magasins gérés (anti-gaspillage)",
        help="Magasins dont le responsable voit les lots. Le code de l'entrepôt (M1, M2, M3) "
             "doit correspondre au magasin des lots.",
    )
