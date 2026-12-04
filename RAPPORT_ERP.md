# Rapport d'avancement – Partie ERP (Odoo 18)

## 1. Objectif
Odoo reste le système de référence : il porte les produits, les magasins, les lots et leurs dates de péremption. La plateforme Big Data calcule le risque d'invendu de chaque lot, puis le renvoie dans Odoo pour que les responsables de magasin le voient directement dans leur outil habituel.

**Pourquoi cette organisation ?** Odoo sait gérer des stocks, mais pas analyser des milliers de ventes en continu. On lui laisse donc ce qu'il fait bien (les données de référence) et on confie le calcul à Spark. Le résultat revient ensuite dans Odoo, où il est utile.

![Schéma d'avancement ERP](docs/architecture-erp.svg)

En vert ce qui est fait, en orange ce qui est partiel, en pointillés gris ce qui reste à faire.

## 2. Ce qui est réalisé

### a) Déploiement avec Docker (ERP12)
Odoo 18 et PostgreSQL 16 tournent dans le même `docker-compose.yml` que le reste de la plateforme, avec une limite de mémoire. Le dossier `odoo/addons/` est monté en volume : Odoo y trouve le module sur mesure sans reconstruire l'image. Le mot de passe administrateur d'Odoo est stocké sous forme de hash dans `odoo.conf`.

Fichiers : [docker-compose.yml](docker-compose.yml), [odoo/config/odoo.conf](odoo/config/odoo.conf).

### b) Paramétrage et données de base (ERP1, ERP2)
Le script `seed_odoo.py` se connecte à Odoo par XML-RPC (l'API standard d'Odoo) et prépare tout :
- installation des modules Inventaire, Ventes, Dates d'expiration, Contacts et Facturation, puis activation du suivi par lots ;
- création de 3 magasins (entrepôts M1, M2, M3) ;
- création de 30 produits périssables répartis en 5 catégories (produits laitiers, boulangerie, viandes et poissons, fruits et légumes, plats frais), suivis par lot avec une durée de vie ;
- création de 150 lots avec leur date de péremption et leur stock initial.

Le script peut être relancé sans créer de doublon et reprend après une erreur. Les données sont reproductibles (même graine, mêmes données).

Fichiers : [scripts/seed_odoo.py](scripts/seed_odoo.py), [scripts/seed/produits.csv](scripts/seed/produits.csv), [scripts/seed/lots.csv](scripts/seed/lots.csv).

### c) Odoo vers la plateforme : lecture des lots (ERP10, première moitié)
Le script `export_lots.py` lit le stock et les dates de péremption des lots dans Odoo et les publie dans Kafka (topic `lots`). Spark s'en sert ensuite pour connaître chaque lot à surveiller. Cette étape a été exécutée : 150 lots publiés.

Fichier : [scripts/export_lots.py](scripts/export_lots.py).

### d) Module Odoo `lot_waste_risk` (ERP4, ERP5)
C'est la partie visible par les utilisateurs. Le module étend le modèle `stock.lot` d'Odoo avec huit champs en lecture seule : niveau de risque (faible, à surveiller, élevé), taux d'invendus projeté, invendus projetés, **valeur à risque en euros**, vitesse de vente, jours restants, remise recommandée et date de mise à jour.

Il ajoute :
- dans la **liste des lots**, des colonnes de risque et des lignes colorées (rouge pour un risque élevé, orange pour à surveiller) ;
- dans la **fiche d'un lot**, un onglet « Risque d'invendu » ;
- des **filtres** « Risque élevé », « À surveiller » et « Lots à risque » ;
- un menu **Inventaire > Rapports > Risque d'invendu**, avec une vue liste, une vue pivot et un graphique ;
- un **tableau de bord** (voir ci-dessous).

Les champs sont en lecture seule volontairement : seul le calcul de la plateforme les alimente, pour éviter qu'une saisie manuelle ne contredise le calcul. Le module s'installe sans erreur sur Odoo 18.

Fichiers : [odoo/addons/lot_waste_risk/](odoo/addons/lot_waste_risk/).

### d bis) Valeur à risque et tableau de bord
**La valeur à risque.** Pour chaque lot, Odoo calcule `invendus projetés × prix de vente du produit`. C'est le chiffre d'affaires qu'on perdrait si rien n'est fait. Un directeur raisonne en euros plus facilement qu'en unités. Le champ est calculé et stocké : il se met à jour quand le calcul de risque change les invendus projetés, ou quand le prix du produit change. On le retrouve dans la liste (avec un total en pied de colonne), la fiche du lot, le pivot, le graphique et le rapport PDF.

**Le tableau de bord** (menu **Anti-gaspillage > Tableau de bord**) propose quatre vues sur les mêmes données :
- **Kanban** : une colonne par magasin. En tête de chaque colonne, une barre de progression montre la part de lots faibles (vert), à surveiller (orange) et élevés (rouge), avec la valeur à risque cumulée du magasin. Chaque carte affiche le lot, le produit, le niveau, la valeur à risque, le taux d'invendus, les jours restants et la remise recommandée. Les cartes sont triées par valeur décroissante : les pertes les plus coûteuses sont en haut.
- **Graphique** : valeur à risque par magasin, empilée par niveau de risque.
- **Pivot** : magasins en lignes, niveaux de risque en colonnes, avec la valeur et les invendus projetés.
- **Liste** : le détail des lots.

**Chiffres sur les données de démonstration** (150 lots) :

| Magasin | Lots élevés | Valeur à risque, lots élevés | Valeur à risque totale |
|---|---|---|---|
| M1 | 13 | 8 219 € | 10 548 € |
| M2 | 11 | 5 629 € | 7 117 € |
| M3 | 15 | 5 016 € | 5 905 € |
| **Total** | **39** | **18 864 €** | **23 571 €** |

Les lots à risque élevé représentent donc environ 80 % de la valeur à risque, alors qu'ils ne sont que 26 % des lots : c'est là qu'une remise rapporte le plus.

**Vérifié.** 7 tests Odoo (calcul, mise à jour quand les invendus ou le prix changent, lot sans invendu, total par magasin, rapport PDF, barre de progression du kanban) et un contrôle sur la base réelle : les quatre vues se chargent, et les totaux par magasin correspondent. **Non vérifié :** l'affichage dans le navigateur (je n'ai pas pu ouvrir Odoo à l'écran). À contrôler une fois avant la soutenance.

**Limite.** La valeur utilise le prix de vente. Une valeur au coût d'achat serait plus juste comptablement, mais le jeu de données ne renseigne pas de coût.

### e) Plateforme vers Odoo : écriture du risque (ERP10, seconde moitié)
Le script `sync_risque_odoo.py` lit dans Redis le résultat du calcul de chaque lot, puis l'écrit dans les champs du module par XML-RPC. Les lots sont écrits un par un ; un lot dont le nom est ambigu dans Odoo (même numéro pour deux produits) est ignoré et signalé. Le script peut être relancé sans risque, et un mode `--dry-run` montre ce qui serait écrit sans rien modifier.

Il a été exécuté : 150 lots mis à jour dans Odoo. La boucle complète Odoo → Kafka → Spark → Redis → Odoo fonctionne donc.

Fichier : [scripts/sync_risque_odoo.py](scripts/sync_risque_odoo.py).

### f) Droits par magasin (ERP3, ERP8)
Le module définit quatre profils, regroupés dans la catégorie « Anti-gaspillage » du formulaire utilisateur :

| Profil | Ce qu'il voit | Ce qu'il peut faire |
|---|---|---|
| Responsable de magasin | Uniquement les lots de ses magasins | Lire et modifier ces lots |
| Direction | Tous les magasins | Lire et modifier |
| Achats | Tous les magasins | Lecture seule |
| Comptable | Tous les magasins | Lecture seule |

**Comment le magasin est choisi.** Chaque utilisateur a, dans l'onglet « Anti-gaspillage » de sa fiche, une liste de magasins gérés (les entrepôts M1, M2, M3). Une règle d'accès compare le magasin de chaque lot à cette liste. Un responsable sans magasin ne voit aucun lot. Un utilisateur qui cumule deux profils garde l'accès le plus large. Les administrateurs et les responsables de stock ne sont pas limités.

**Un menu à part.** Le menu « Inventaire > Reporting » est réservé aux responsables de stock par Odoo. Le module ajoute donc un menu **Anti-gaspillage > Risque d'invendu**, visible des quatre profils.

**Lien avec la remise.** L'activité « Appliquer la remise » d'un lot est maintenant assignée au responsable de son magasin (à défaut, au responsable du produit, puis à l'administrateur).

**Comptes de démonstration.** Le script `creer_utilisateurs_odoo.py` crée `resp.m1`, `resp.m2`, `resp.m3`, `direction`, `achats` et `comptable` (suffixe `@antigaspi.local`). Le mot de passe vient de `ODOO_DEMO_PASSWORD` dans `.env`. Le script est rejouable et ne modifie jamais un mot de passe existant.

**Vérifié.**
- 12 tests automatiques Odoo sur les droits : un responsable ne lit ni ne modifie le lot d'un autre magasin, les achats et le comptable ne peuvent rien écrire, le rapport PDF se limite aux lots visibles, l'activité de remise va au bon responsable.
- Essai réel sur la base avec les 6 comptes. `resp.m1`, `resp.m2` et `resp.m3` voient 50 lots chacun, leur magasin uniquement, et la lecture d'un lot d'un autre magasin par son identifiant est refusée. `direction`, `achats` et `comptable` voient les 150 lots, et `achats` et `comptable` n'ont pas le droit d'écrire.

**Limites.** La règle porte sur les lots seulement. Les mouvements de stock et les niveaux de stock par emplacement ne sont pas filtrés par magasin : les restreindre risquerait de bloquer les flux standard d'Odoo (livraisons, réceptions). Un lot reçu n'a pas de magasin avant la prochaine synchronisation du risque : un responsable ne le voit donc qu'après celle-ci.

Fichiers : [odoo/addons/lot_waste_risk/security/](odoo/addons/lot_waste_risk/security/), [odoo/addons/lot_waste_risk/tests/](odoo/addons/lot_waste_risk/tests/), [scripts/creer_utilisateurs_odoo.py](scripts/creer_utilisateurs_odoo.py).

## 3. Exigences du cahier des charges

| Réf. | Exigence | Statut |
|---|---|---|
| ERP1 | Modules installés | Fait par script |
| ERP2 | 1 société, 3 magasins, 30 produits, 150 lots, taxes | Fait, sauf les taxes |
| ERP3 | Droits : groupes responsable de magasin, achats, comptable | Fait (section 2f) |
| ERP4 | Vues pivot et graphiques | Fait (liste, pivot, graphique) |
| ERP5 | Modèle `stock.lot` étendu et vues sur mesure | Fait |
| ERP6 | Rapport QWeb (PDF des lots à risque) | Fait |
| ERP7 | Tâche planifiée « Appliquer la remise » | Fait : une activité par lot à risque élevé, assignée au responsable du magasin |
| ERP8 | Groupe dédié, ACL et règles par magasin | Fait (section 2f) |
| ERP9 | Tests fonctionnels du module | Partiel : 19 tests Odoo (droits et valeur à risque), aucun sur le calcul de la remise |
| ERP10 | API : lecture des lots et écriture du risque | Fait (lecture et écriture) |
| ERP11 | Import CSV des produits et des lots | Partiel : CSV générés, import non documenté |
| ERP12 | Déploiement Docker | Fait |
| ERP13 | Sauvegarde et test de restauration | À faire |
| ERP14 | Surveillance (journaux, disponibilité) | À faire |
| ERP15 | Sécurité : clé d'API dédiée, HTTPS derrière un reverse proxy | À faire |
| ERP16 | Rapport de rapprochement Odoo / plateforme | À faire |

## 4. Ce qui reste à faire

| Bloc | Contenu |
|---|---|
| Tests | Compléter les tests du module : calcul de la remise, affichage des vues (ERP9). |
| Exploitation | Sauvegarde et restauration, journaux, clé d'API dédiée, HTTPS (ERP13 à ERP15). |
| Rapprochement | Vérifier que les lots à risque et les stocks sont identiques dans Odoo et la plateforme, écart attendu : 0 (ERP16). |
| Taxes et import | Ajouter les taxes manquantes et documenter l'import CSV (ERP2, ERP11). |

## 5. Remarques
- **Dates de péremption.** Les lots du seed ont des dates calculées au moment de son exécution. Lors du test, plusieurs lots étaient déjà périmés (0 jour restant), donc classés en risque élevé avec une remise de 50 %. Pour une démonstration plus variée, il faut recréer les lots avec des dates postérieures à aujourd'hui.
- **Vitesse de vente.** Le risque dépend de la vitesse de vente. Sans ventes ni calcul batch, la plateforme utilise une vitesse par défaut : les niveaux sont alors peu variés.
- **Identifiants.** Les scripts se connectent avec un identifiant et un mot de passe lus dans `.env`. Le cahier des charges demande une clé d'API dédiée, ce qui reste à faire.
- **Synchronisation manuelle.** Le script de synchronisation se lance à la main. Le brancher sur une tâche planifiée est une amélioration possible.
- Selon le cahier des charges, si le temps manque, le module peut se limiter aux champs et aux vues, ce qui est le cas aujourd'hui.
