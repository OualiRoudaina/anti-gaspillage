## 1. Objectif

Détecter en temps réel les lots de produits périssables qui ne seront pas vendus avant leur date limite, et recommander une remise. Le flux est le suivant : **Odoo → Kafka → Spark → Redis → Odoo**, avec un historique conservé dans MongoDB.

**Rôle de chaque brique.** Kafka reçoit les événements (lots et ventes) et les conserve, ce qui permet de les rejouer. Spark les traite en continu et en lots. Redis garde l'état courant de chaque lot et répond très vite. MongoDB conserve l'historique. Odoo affiche le résultat aux utilisateurs.

![Schéma d'avancement](docs/architecture-bigdata.svg)

*En vert : réalisé. Le schéma date d'avant l'enchaînement quotidien, les mesures de performance et les tests de panne, désormais faits (sections 5 et 6).*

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
| EF6 | Batch de vitesse de vente (par produit, magasin et jour, archive Parquet) | Fait, enchaîné par `pipeline_quotidien.py` (à planifier) |
| MongoDB | Historique des alertes, des lots et des vitesses | Fait, inclus dans l'enchaînement quotidien |
| Benchmarks | Débit, latence, montée en charge | Fait (section 5) |
| Tests de panne | Arrêt d'un composant, mesure du temps de reprise | Fait (section 6) |

## 4. Ce qui a été vérifié

| Vérification | Résultat |
|---|---|
| Streaming : 1 500 ventes sur 6 jours appliquées, aucun doublon ni lot inconnu | Exécuté |
| Batch : vitesses par lot et par produit-magasin écrites dans Redis, archives Parquet créées | Exécuté (jeu de test de 74 ventes) |
| Risque : repli sur la vitesse du produit pour 7 lots sur 150 | Exécuté |
| Historique MongoDB : 150 calculs archivés, relance sans doublon | Exécuté |
| Fonctions de calcul (vitesses, documents MongoDB) | 15 tests automatiques, sans Docker |
| Synchronisation vers Odoo : 150 lots mis à jour | Exécuté |
| Enchaînement complet (batch, risque, historique, Odoo) par `pipeline_quotidien.py` : 4 étapes réussies en 8 min | Exécuté |
| Données simulées rééquilibrées : 56 % de lots à risque faible, 17 % à surveiller, 27 % élevé (contre 97 % élevé avant) | Exécuté |

Les dates de péremption des lots ont été recalculées à partir d'aujourd'hui (script `rafraichir_dates_lots.py`), car celles du jeu de départ étaient déjà dépassées : tous les lots sortaient alors en risque élevé.

## 5. Mesures de performance

Mesurées le 2 décembre 2026 sur un poste de développement, avec un seul broker Kafka, une instance Redis et une instance MongoDB dans Docker. Les ventes de test passent par un topic à part et des lots fictifs, supprimés ensuite : les données réelles ne sont pas touchées. Commande : `python scripts/banc_essai.py perf`.

| Brique | Mesure | Résultat |
|---|---|---|
| Kafka | Production, `acks=all` avec idempotence (réglage du générateur) | 35 000 messages/s |
| Kafka | Production, `acks=1` sans idempotence | 371 000 messages/s |
| Redis | Vente atomique (script Lua), un appel à la fois | 0,3 ms (p50), 0,7 ms (p99) |
| Redis | Ventes atomiques en pipeline (comme Spark) | 41 600 ventes/s |
| Redis | Lecture d'un lot | 0,6 ms (p50) |
| MongoDB | Insertion | 54 000 documents/s |
| MongoDB | Recherche d'un lot avec index | 1,0 ms (p50), 2,7 ms (p99) |
| MongoDB | Moyenne par lot sur 20 000 documents | 28 ms |
| Streaming | Latence d'une vente isolée, de l'envoi à la mise à jour du stock | 2,1 s (p50), 3,5 s (p95) |

**Montée en charge du streaming** (de l'envoi à l'application complète des ventes dans Redis) :

| Rafale | Durée | Débit |
|---|---|---|
| 1 000 ventes | 2,9 s | 345 ventes/s (dominé par l'intervalle de 2 s) |
| 5 000 ventes | 1,9 s | 2 675 ventes/s |
| 20 000 ventes | 8,4 s | 2 376 ventes/s |

Au total, 45 595 unités vendues ont été appliquées : **0 perdue, 0 comptée deux fois**.

**Lecture des résultats.**
- Le goulot n'est ni Kafka ni Redis, qui supportent plusieurs dizaines de milliers d'opérations par seconde, mais le streaming Spark : environ 2 400 à 2 700 ventes/s, car chaque déclenchement toutes les 2 s traite au plus 5 000 messages (`maxOffsetsPerTrigger`).
- La latence de 2 à 3,5 s est surtout due à cet intervalle de 2 s. Le réduire, ou accepter un débit plus bas, est un réglage possible.
- **Streaming contre batch.** Le streaming applique 5 000 ventes en moins de 2 s et les rend visibles immédiatement. Le batch relit tout l'historique pour recalculer les vitesses : 460 s pour environ 5 000 ventes, démarrage de Spark compris. Ils ne servent pas au même usage : le streaming tient le stock à jour à chaque vente, le batch calcule le rythme de vente, une fois par jour.

## 6. Tests de panne

Chaque scénario arrête un composant pendant l'envoi de ventes, le redémarre, puis compare les unités vendues attendues à celles présentes dans Redis. Commande : `python scripts/banc_essai.py pannes`.

| Panne | Comportement observé | Reprise | Ventes perdues / doublées |
|---|---|---|---|
| Job de streaming tué (`kill -9`) en pleine charge, avec 5 % de doublons dans les ventes | Arrêt avec 8 370 unités sur 8 842 appliquées. Au redémarrage, le job reprend au point de contrôle. | 28 s (relance manuelle comprise) | 0 / 0 |
| Redis arrêté proprement | Le job est resté actif pendant la panne | Redis de retour en 11 s, tout rattrapé en 30 s | 0 / 0 |
| Redis tué (`docker kill`) | Le job s'arrête, il faut le relancer | 35 s | 0 / 0 |
| Kafka arrêté | Le producteur signale les 500 envois en échec, sans perte silencieuse. Le job survit. | Kafka de retour en 17 s, tout rattrapé en 20 s après renvoi | 0 / 0 |
| MongoDB arrêté | Le streaming n'est pas touché. L'archivage échoue proprement (code 1). | Archivage réussi 13 s après le redémarrage | 0 / 0 |
| Worker Spark arrêté | Aucun effet | aucune | 0 / 0 |

**Ce que cela montre.**
- La déduplication par `vente_id` et le point de contrôle de Spark tiennent en cas de crash : aucune vente perdue ni comptée deux fois, même avec un job tué en pleine charge.
- Redis écrit un journal (`appendonly yes`) sur un volume : après un `kill`, ses données sont revenues complètes. Une seule coupure a été testée, et ce mode peut perdre jusqu'à une seconde d'écritures dans le pire cas.
- **Le job de streaming ne redémarre pas seul.** Quand Redis est tué, il s'arrête, et dans les tests c'est le script qui l'a relancé. En exploitation, il faudrait une politique de redémarrage automatique.
- **Le test du worker ne prouve rien sur la tolérance de Spark.** Les jobs tournent en mode `local[2]` dans le conteneur `spark-master` : le worker n'est pas utilisé.

## 7. Ce qui reste à faire

| Bloc | Contenu |
|---|---|
| Planification | `pipeline_quotidien.py` enchaîne batch, risque, historique et Odoo. Il reste à créer la tâche planifiée (commande dans le README). |
| Redémarrage automatique | Faire redémarrer seul le job de streaming après une panne. |
| Réplication | Absente : un seul broker Kafka, une seule instance Redis et MongoDB. Les pannes testées sont donc des arrêts de service, pas des bascules. |
| Streaming | Réduire la latence (intervalle de 2 s) ou augmenter le débit (5 000 messages par déclenchement) si le besoin l'exige. |
| Batch | Un calcul par produit, magasin **et jour de la semaine** reste possible. |
| Mesures | Refaire les mesures sur plusieurs machines ou avec des volumes réels pour confirmer les ordres de grandeur. |

## 8. Limites connues

- **Vitesse par produit.** Elle additionne les ventes de tous les lots d'un même produit dans un magasin. Pour un lot qui n'est pas le premier vendu, elle surestime son rythme réel. C'est donc un repli utile quand un lot n'a pas d'historique, pas une valeur exacte.
- **Données simulées.** Tous les résultats viennent de ventes générées. Aucune donnée réelle n'a été utilisée.
- **Mesures sur un seul poste.** Les performances et les temps de reprise viennent d'un poste de développement avec un seul exemplaire de chaque composant : ce sont des ordres de grandeur, pas des garanties.
