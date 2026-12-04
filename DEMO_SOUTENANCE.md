# Script de démonstration – soutenance (≈ 12 minutes)

Tout se lance depuis la racine du projet, dans PowerShell. Chaque étape suit le même format : **Dire** (le message), **Faire** (la commande ou le clic), **On voit** (le résultat attendu).

Les commandes de cette page ont été répétées de bout en bout le 4 décembre 2026. Les écrans Odoo (graphique, PDF, activités) n'ont été vérifiés que par l'API et les tests : les ouvrir une fois avant la soutenance.

---

## A. Préparation (30 minutes avant)

```powershell
docker compose up -d                          # attendre 1 minute que tout soit « healthy »
py scripts/rafraichir_dates_lots.py           # dates de péremption recalculées à partir d'aujourd'hui
py scripts/export_lots.py                     # 150 lots Odoo -> Kafka
docker compose exec -d spark-master sh -c '/opt/spark/bin/spark-submit --master local[2] --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /opt/jobs/ventes_streaming.py --reinit > /tmp/streaming.log 2>&1'
# attendre 1 minute, puis :
py scripts/demo_etat.py                       # doit afficher « Lots suivis : 150 » et des niveaux variés
py scripts/pipeline_quotidien.py --sauter batch   # risque, historique MongoDB et synchro Odoo (10 s)
py scripts/creer_utilisateurs_odoo.py         # comptes de démonstration (déjà créés : sans effet)
```

**La veille** : lancer une fois le batch complet (8 minutes, trop long en direct) : `py scripts/pipeline_quotidien.py`.

**À ouvrir avant de commencer**
- Un terminal PowerShell dans le dossier du projet, police agrandie.
- Odoo sur http://localhost:8069, connecté en administrateur.
- Une fenêtre de navigation privée sur la même adresse pour les comptes de démonstration.
- Le schéma [docs/architecture-bigdata.svg](docs/architecture-bigdata.svg) dans un onglet.
- L'interface Spark sur http://localhost:8090.

**Mots de passe** : l'administrateur est dans `.env` (`ODOO_LOGIN`, `ODOO_PASSWORD`). Les comptes de démonstration utilisent `ODOO_DEMO_PASSWORD` (même fichier). Ne pas ouvrir `.env` à l'écran.

---

## B. Déroulé

### 1. Le problème et l'architecture (1 min)
**Dire** : « Un supermarché jette les produits périssables qu'il n'a pas vendus à temps. Notre plateforme détecte à l'avance les lots à risque et recommande une remise. »
**Faire** : afficher le schéma d'architecture.
**Dire** : « Le flux : Odoo donne les lots, Kafka reçoit les lots et les ventes, Spark calcule, Redis garde l'état courant, MongoDB l'historique, et le résultat revient dans Odoo. »

### 2. Point de départ : Odoo, les données de base (1 min)
**Faire** : dans Odoo, ouvrir Inventaire > Produits > Lots/Numéros de série.
**On voit** : 150 lots, 3 magasins, des dates de péremption, un stock. **Dire** : « Odoo est la référence : produits, lots, dates. »

### 3. État de la plateforme avant les ventes (1 min)
**Faire** :
```powershell
py scripts/demo_etat.py
```
**On voit** : le nombre de ventes déjà reçues, la répartition des 150 lots par niveau (faible, à surveiller, élevé) et les 5 lots les plus à risque. **Dire** : « Voici l'état courant, tenu dans Redis. Le niveau est calculé pour chaque lot à partir du stock, de la vitesse de vente et des jours restants. »

Choisir un lot de la liste (par exemple le premier) et le noter : `LOT-2026-0138` ci-dessous.

### 4. Les ventes arrivent en direct (2 min)
**Faire** (deux fenêtres côte à côte) :
```powershell
# Fenêtre 2 : suivre l'état de ce lot et les compteurs
py scripts/demo_etat.py --suivre
# Fenêtre 1 : envoyer 150 ventes, dont 10 % de doublons volontaires
py generator/generateur_ventes.py --count 150 --rate 15 --dup-rate 0.1
```
**On voit** : les compteurs `appliquees` montent, et `doublons` aussi. **Dire** : « Chaque vente passe par Kafka puis par Spark Streaming, qui met à jour le stock dans Redis de façon atomique. Une vente envoyée deux fois est reconnue par son identifiant et n'est comptée qu'une fois. »

Pour le détail d'un lot avant et après : `py scripts/demo_etat.py --lot LOT-2026-0138` (le stock restant baisse, le vendu monte).

**Mesures à citer** (rapport Big Data, section 5) : latence d'une vente isolée environ 2 s, débit 2 400 à 2 700 ventes par seconde, 0 vente perdue ou doublée sur 45 595 unités.

### 5. Le recalcul du risque et le retour dans Odoo (1 min)
**Faire** :
```powershell
py scripts/pipeline_quotidien.py --sauter batch
```
**On voit** : les étapes risque, historique et Odoo réussies en une dizaine de secondes. **Dire** : « Ce script enchaîne le recalcul du risque, l'archivage dans MongoDB et l'envoi vers Odoo. Le batch Spark, plus long (environ 8 minutes), calcule les vitesses de vente une fois par jour : on l'a lancé hier. »

### 6. Ce que voit l'utilisateur dans Odoo (3 min)
**Faire** : dans Odoo, menu **Anti-gaspillage > Risque d'invendu**.
- **Liste** : colonnes de risque, pastilles vertes, orange et rouges, remise recommandée. Utiliser le filtre « Risque élevé ».
- **Graphique** : passer à la vue graphique (invendus projetés par niveau).
- **Fiche d'un lot** : onglet « Risque d'invendu » (résultat et détail du calcul).
- **Rapport PDF** : sélectionner des lots, Imprimer > « Lots à risque d'invendu » (groupés par magasin).
- **Remise** : sélectionner des lots à risque élevé, Action > « Appliquer la remise recommandée ». Une activité « Appliquer la remise de X % » est créée pour le responsable du magasin.

**Dire** : « Les champs de risque sont en lecture seule : seul le calcul de la plateforme les alimente, pour qu'une saisie manuelle ne le contredise pas. »

### 7. Les droits par magasin (1,5 min)
**Faire** : dans la fenêtre privée, se connecter avec `resp.m1@antigaspi.local`, ouvrir Anti-gaspillage > Risque d'invendu.
**On voit** : 50 lots, tous du magasin M1. **Faire** : se déconnecter, puis `direction@antigaspi.local`.
**On voit** : 150 lots. **Dire** : « Quatre profils : responsable de magasin (ses lots), direction (tous), achats et comptable (lecture seule sur tous). La règle compare le magasin de chaque lot à la liste de magasins de l'utilisateur. 12 tests automatiques le vérifient. »

### 8. La résistance aux pannes, en direct (1,5 min)
**Faire** : tuer le job, envoyer des ventes pendant la panne, le relancer.
```powershell
py scripts/demo_etat.py | Select-Object -First 1                  # note le compteur « appliquees »
docker compose exec spark-master sh -c "pkill -9 -f '[v]entes_streaming.py'; pkill -9 -f '[S]parkSubmit'"
py generator/generateur_ventes.py --count 100 --rate 50            # ventes envoyées alors que Spark est arrêté
py scripts/demo_etat.py | Select-Object -First 1                  # le compteur n'a pas bougé
docker compose exec -d spark-master sh -c '/opt/spark/bin/spark-submit --master local[2] --conf spark.jars.ivy=/tmp/.ivy2 --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 /opt/jobs/ventes_streaming.py > /tmp/streaming.log 2>&1'
# attendre 50 secondes, puis :
py scripts/demo_etat.py | Select-Object -First 1                  # +100 exactement, aucun doublon
```
**Dire** : « Kafka a gardé les 100 ventes. Au redémarrage, Spark reprend là où il s'était arrêté grâce à son point de contrôle, et la déduplication évite tout doublon. »
**Attention** : ne pas utiliser l'option `--reinit` ici (elle remet tout à zéro).

**Résultats des tests de panne** (rapport Big Data, section 6) : job tué en pleine charge, reprise en 28 s ; Redis arrêté ou tué, 30 à 35 s ; Kafka arrêté, 20 s ; MongoDB arrêté, le streaming n'est pas touché. Dans tous les cas : 0 vente perdue, 0 comptée deux fois.

### 9. L'historique (30 s)
**Faire** :
```powershell
py scripts/historique_mongo.py --stats
```
**On voit** : le nombre de calculs archivés par niveau. **Dire** : « Redis ne garde que l'état courant. MongoDB garde l'historique pour suivre l'évolution du risque. »

### 10. Bilan (1 min)
**Dire** : « Tout le flux fonctionne de bout en bout sur des données simulées, avec des mesures de performance et de panne. Il reste : créer la tâche planifiée (le script existe), le redémarrage automatique du job de streaming, la sauvegarde et la sécurité d'Odoo (clé d'API, HTTPS), et la réplication. Nos tests sont faits sur un seul poste avec un exemplaire de chaque composant : ce sont des ordres de grandeur. »

---

## C. Si quelque chose se passe mal

| Problème | Que faire |
|---|---|
| Le compteur de ventes ne monte pas | Le job de streaming est arrêté : le relancer (commande de la partie A, sans `--reinit` s'il a déjà tourné). |
| `demo_etat.py` affiche 0 lot | Redis a été vidé : relancer la partie A en entier. |
| Spark manque de mémoire | Un seul job Spark à la fois. Arrêter le batch avant le streaming, ou l'inverse. |
| Odoo n'affiche pas le risque | Lancer `py scripts/sync_risque_odoo.py`, puis rafraîchir la page. |
| Un compte de démonstration est refusé | `py scripts/creer_utilisateurs_odoo.py` (ne modifie pas les mots de passe existants). |
| Tout est cassé | Montrer le rapport Big Data (sections 5 et 6) et les captures de la veille. |

## D. Questions probables du jury

- **Pourquoi Kafka et pas une base ?** Il conserve les événements et permet de les rejouer, c'est ce qui a permis de reprendre après la panne sans perte.
- **Comment éviter qu'une vente soit comptée deux fois ?** Chaque vente a un identifiant unique, stocké dans Redis avec le décrément du stock dans un même script atomique.
- **Pourquoi un batch en plus du streaming ?** Le streaming met le stock à jour à chaque vente. Le batch relit tout l'historique pour calculer le rythme de vente : un travail plus lourd, fait une fois par jour.
- **Les données sont-elles réelles ?** Non, tout est simulé. Le générateur calibre les ventes sur le stock et les jours restants pour obtenir des risques variés.
- **Et si le broker Kafka tombe ?** Les producteurs signalent l'échec et renvoient après la reprise. Mais il n'y a qu'un broker : la réplication n'est pas en place.
- **Pourquoi Redis ET MongoDB ?** Redis répond en moins d'une milliseconde pour l'état courant. MongoDB stocke l'historique et se prête aux analyses.
- **Le streaming redémarre-t-il seul ?** Non, c'est une limite connue : une politique de redémarrage automatique reste à ajouter.
- **Les droits couvrent-ils tout Odoo ?** Non, seulement les lots. Les mouvements de stock ne sont pas filtrés, pour ne pas bloquer les flux standard.

## E. Chiffres à retenir

| Sujet | Chiffre |
|---|---|
| Données | 3 magasins, 30 produits, 150 lots |
| Latence d'une vente | 2,1 s (médiane), 3,5 s (95 %) |
| Débit du streaming | 2 400 à 2 700 ventes/s |
| Redis | 0,3 ms par vente atomique, 41 600 ventes/s en pipeline |
| Intégrité | 45 595 unités, 0 perdue, 0 doublée |
| Reprise après panne | 20 à 35 s |
| Batch complet | environ 8 minutes |
| Répartition des risques | environ 56 % faible, 17 % à surveiller, 27 % élevé |
| Tests | 15 tests Python, 12 tests Odoo |
