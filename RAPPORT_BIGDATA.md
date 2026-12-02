## 1. Objectif

Détecter en temps réel les lots de produits périssables qui ne seront pas vendus avant leur date limite, et recommander une remise. Le flux est le suivant : **Odoo → Kafka → Spark → Redis → Odoo**, avec un historique conservé dans MongoDB.

**Rôle de chaque brique.** Kafka reçoit les événements (lots et ventes) et les conserve, ce qui permet de les rejouer. Spark les traite en continu et en lots. Redis garde l'état courant de chaque lot et répond très vite. MongoDB conserve l'historique. Odoo affiche le résultat aux utilisateurs.

![Schéma d'avancement](docs/architecture-bigdata.svg)

*En vert : réalisé. Restent à faire : planification, mesures de performance et tests de panne.*

## 2. Ce qui est réalisé

### a) Environnement reproductible

Un seul `docker compose up` démarre Kafka, Spark (master et worker), Redis, MongoDB, Odoo et PostgreSQL. Chaque conteneur a une limite de mémoire. Les mots de passe sont dans un fichier `.env` exclu de Git, ce qui permet de reproduire l'installation sur un autre poste sans exposer de secrets.

Fichiers : `docker-compose.yml`, `.env.example`, `spark/Dockerfile`.

### b) Ingestion des données dans Kafka

- Les lots et leurs dates de péremption sont lus dans Odoo et publiés dans le topic `lots` (150 lots).
- Un générateur simule les ventes de 3 magasins vers le topic `ventes`. Il est partitionné par magasin et vend en priorité le lot qui périme le plus tôt, comme dans un vrai magasin. Il peut injecter des doublons pour tester la robustesse.
- **Nouveau :** une option `--history-days` génère les ventes sur les N derniers jours sans attendre. Le calcul de vitesse dispose ainsi de plusieurs jours de données, au lieu d'une seule rafale.

Fichiers : `scripts/export_lots.py`, `generator/generateur_ventes.py`.

### c) Traitement en continu avec Spark Structured Streaming

Au démarrage, le job lit le topic `lots`, crée les lots dans Redis sans écraser un stock existant, puis calcule le risque de chaque lot. Il lit ensuite `ventes` toutes les 2 secondes, avec un point de contrôle qui permet de reprendre après un arrêt.

Le stock de chaque lot est décrémenté dans Redis par un script Lua, ce qui rend l'opération atomique : deux ventes simultanées ne peuvent pas s'écraser. Une vente rejouée est reconnue par son identifiant (`vente_id`) et n'est jamais comptée deux fois. Le job tient aussi des statistiques (ventes appliquées, doublons, lots inconnus, messages illisibles).

Fichier : `spark/jobs/ventes_streaming.py`.

### d) Batch de vitesse de vente (amélioré)

Un job Spark relit tout l'historique des ventes dans Kafka, retire les doublons et les ventes invalides, puis calcule **la vitesse de vente moyenne par jour** : quantité vendue divisée par le nombre de jours de vente. Désormais il le fait à deux niveaux :

- **par lot** ;
- **par produit et par magasin**, à partir des ventes totales de la période observée : la quantité vendue est divisée par le nombre de jours de la période, **jours sans vente compris**, pour ne pas surestimer le rythme.

Il archive aussi les **ventes brutes** en Parquet, découpées par jour et par magasin, ainsi que les ventes par jour et les vitesses par produit et magasin. L'écrasement est dynamique : seuls les jours relus depuis Kafka sont remplacés, les jours plus anciens déjà archivés sont conservés. Les résultats sont écrits dans Redis (`vitesse:{lot}` et `vitesse_pm:{magasin}:{produit}`).

**Pourquoi deux niveaux ?** Un lot qui vient d'arriver n'a pas encore d'historique de vente. Le niveau « produit et magasin » permet alors d'estimer son rythme à partir des ventes du même produit dans le même magasin.

Fichier : `spark/jobs/vitesses_vente.py`.

### e) Calcul du risque (amélioré)

Pour chaque lot : invendus projetés = stock − vitesse × jours restants, et taux d'invendus = invendus projetés ÷ stock. Le niveau est *faible* (moins de 20 %), *à surveiller* (de 20 à 50 %) ou *élevé* (50 % et plus). Pour un niveau élevé, la remise est de 20, 30 ou 50 % selon le nombre de jours restants : plus la date approche, plus la remise est forte.

**Nouveau :** la vitesse utilisée est choisie dans cet ordre : vitesse du lot, puis vitesse du produit dans le magasin, puis valeur par défaut. Chaque lot garde la trace de la source retenue (`batch`, `batch_produit` ou `defaut`).

Le résultat est écrit dans Redis (`risque:{lot}`, `lot:{lot}` et les listes d'alertes) à chaque vente et au démarrage.

Fichier : `spark/jobs/risque.py`.

### f) Historique dans MongoDB (nouveau)

Redis ne garde que l'état courant. Un script en prend une photo et l'archive dans MongoDB : un document par lot et par calcul (`historique_risque`), plus les vitesses de chaque lot et de chaque produit par magasin. Une relance n'enregistre pas deux fois le même calcul. Une option `--stats` résume l'historique archivé.

Fichier : `scripts/historique_mongo.py`.

### g) Retour vers Odoo

Le script `scripts/sync_risque_odoo.py` copie le risque de Redis vers les lots d'Odoo, où le module `lot_waste_risk` l'affiche (voir le rapport ERP).

## 3. Exigences du cahier des charges

| Réf. | Exigence | Statut |
|---|---|---|
| EF1 | Ventes de chaque magasin dans Kafka en temps réel | Fait |
| EF2 | Décrément atomique du stock par lot | Fait |
| EF3 | Une vente rejouée n'est jamais comptée deux fois | Fait |
| EF4 | Risque recalculé en continu | Fait |
| EF5 | Remise recommandée pour les lots à risque élevé | Fait |
| EF6 | Batch de vitesse de vente (par produit, magasin et jour, archive Parquet) | Fait, sans planification |
| MongoDB | Historique des alertes, des lots et des vitesses | Fait (script lancé à la main) |
| Benchmarks | Débit, latence, montée en charge | À faire |
| Tests de panne | Arrêt d'un composant, mesure du temps de reprise | À faire |

## 4. Ce qui a été vérifié

| Vérification | Résultat |
|---|---|
| Streaming : 1 500 ventes sur 6 jours appliquées, aucun doublon ni lot inconnu | Exécuté |
| Batch : vitesses par lot et par produit-magasin écrites dans Redis, archives Parquet créées | Exécuté (jeu de test de 74 ventes) |
| Risque : repli sur la vitesse du produit pour 7 lots sur 150 | Exécuté |
| Historique MongoDB : 150 calculs archivés, relance sans doublon | Exécuté |
| Fonctions de calcul (vitesses, documents MongoDB) | 7 tests automatiques, sans Docker |
| Synchronisation vers Odoo : 150 lots mis à jour | Exécuté |

Les dates de péremption des lots ont été recalculées à partir d'aujourd'hui (script `rafraichir_dates_lots.py`), car celles du jeu de départ étaient déjà dépassées : tous les lots sortaient alors en risque élevé.

## 5. Ce qui reste à faire

| Bloc | Contenu |
|---|---|
| Planification | Le batch et l'historique se lancent à la main. Il faut les planifier (quotidien pour le batch). |
| Batch | La vitesse par lot est calculée sur tout l'historique. Un calcul par produit, magasin **et jour de la semaine** reste possible. |
| Benchmarks | Débit Kafka, latence de bout en bout, performances de Redis et de MongoDB, montée en charge, comparaison streaming et batch. |
| Tests de panne | Arrêt d'un broker, d'un worker, de Redis et de MongoDB. Mesure du temps de reprise et des ventes perdues ou doublées. |
| Réplication | Absente aujourd'hui : un seul broker Kafka, une seule instance Redis et MongoDB. |

## 6. Limites connues

- **Vitesse par produit.** Elle additionne les ventes de tous les lots d'un même produit dans un magasin. Pour un lot qui n'est pas le premier vendu, elle surestime son rythme réel. C'est donc un repli utile quand un lot n'a pas d'historique, pas une valeur exacte.
- **Données simulées.** Tous les résultats viennent de ventes générées. Aucune donnée réelle n'a été utilisée.
- **Dernier enchaînement.** Après le recalcul des dates, le batch avec le nouveau code, le calcul du risque et l'archivage MongoDB ont été relancés, mais cette exécution a été interrompue et n'a pas été vérifiée. Les chiffres du tableau de la section 4 proviennent des exécutions précédentes.
- **Aucune mesure de performance** n'a été faite : les benchmarks et les tests de panne sont les prochaines étapes importantes.
