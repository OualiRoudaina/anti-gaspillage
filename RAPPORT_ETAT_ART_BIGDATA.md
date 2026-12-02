## 1. Introduction

La détection des produits périssables à risque d'invendu relève du traitement de flux de données : l'information utile, à savoir le rythme auquel un lot est vendu, se forme au fil des transactions et perd rapidement de sa valeur. Ce chapitre examine les approches et les technologies existantes qui permettent de traiter de tels flux, puis situe les choix retenus pour la plateforme développée dans ce projet.

L'analyse s'organise selon la chaîne de traitement : étude de l'existant (section 3), architectures de référence (section 4), transport des événements (section 5), traitement de flux (section 6), stockage de l'état et des résultats (section 7), puis intégration avec le progiciel de gestion (section 8). Trois critères guident la comparaison : la **fraîcheur** des résultats, la **fiabilité** du comptage des ventes (aucune vente perdue ni comptée deux fois) et la **simplicité d'exploitation**, c'est-à-dire la capacité à déployer et à reproduire l'ensemble sur un poste de travail.

## 2. Contexte : la gestion des produits à durée de vie courte

Les produits frais présentent une date limite de consommation proche. Un lot qui n'est pas écoulé avant cette date devient un déchet, ce qui représente une perte économique pour le distributeur et un gaspillage de ressources. Dans la pratique, deux méthodes dominent. La première applique des règles fixes, par exemple une remise automatique à J-2 puis à J-1. La seconde repose sur le jugement du responsable de rayon, qui parcourt les linéaires et décide au cas par cas.

Ces deux méthodes ignorent le **rythme réel des ventes**. Un lot qui se vend rapidement n'a pas besoin de remise, alors qu'un lot qui stagne en nécessite une plus tôt. Une approche fondée sur les données compare le stock restant à la quantité que le rythme de vente permet d'écouler avant la date limite :

> invendus projetés = stock restant − vitesse de vente × jours restants

Cette projection exige de connaître les ventes de façon continue, ce qui justifie le recours aux technologies de traitement de flux présentées ci-après.

## 3. Étude de l'existant

Avant de concevoir la plateforme, il convient d'examiner comment le problème est aujourd'hui traité, d'une part par le cadre réglementaire et les pratiques de la distribution, d'autre part par les solutions disponibles. Les descriptions qui suivent proviennent de sources publiques (documentations et sites des éditeurs) ; ces solutions n'ont pas fait l'objet d'essais dans le cadre de ce projet.

### 3.1 Cadre réglementaire et pratiques

En France, la loi du 11 février 2016 relative à la lutte contre le gaspillage alimentaire [11] interdit aux distributeurs de rendre impropres à la consommation les invendus alimentaires encore consommables et impose aux grandes surfaces de proposer une convention de don à une association d'aide alimentaire. La loi du 10 février 2020 relative à la lutte contre le gaspillage et à l'économie circulaire [12] prolonge ce dispositif. Ces textes rendent la **détection précoce des lots à risque** d'autant plus utile : plus un lot est identifié tôt, plus il reste de temps pour le remiser, le donner ou le vendre à prix réduit plutôt que de le détruire.

Dans les magasins, la gestion des dates repose le plus souvent sur un contrôle visuel des rayons, la rotation des stocks selon le principe « premier périmé, premier sorti » (FEFO, *First Expired, First Out*) et des démarques appliquées à date fixe.

### 3.2 Solutions existantes

| Famille de solutions | Exemples | Ce qu'elles apportent | Limites par rapport au besoin |
|---|---|---|---|
| Gestion native d'un ERP | Odoo, module de dates d'expiration [13] | Suivi des lots, dates de péremption, alertes, sortie des lots selon la date. | Aucune projection des ventes : l'alerte dépend de la date seule, pas du rythme d'écoulement. |
| Plateformes de revente et de don | Too Good To Go, Phenix | Écoulement des invendus (paniers, dons) après qu'ils ont été identifiés. | Interviennent en bout de chaîne ; ne détectent pas les lots à risque en amont. |
| Étiquettes électroniques et prix dynamiques | Solutions de type Wasteless | Ajustement automatique du prix selon la proximité de la date limite. | Solutions propriétaires, souvent liées à du matériel en rayon ; règle fondée sur la date plus que sur le rythme de vente. |
| Prévision de la demande et réapprovisionnement | Solutions de type Afresh | Réduisent le surstock en amont, au moment de la commande. | Agissent sur les commandes, pas sur les lots déjà en rayon. |

*Tableau 1 – Solutions existantes et limites.*

### 3.3 Analyse critique et positionnement

Cette étude fait apparaître trois constats. Les ERP savent **suivre** les dates mais pas **anticiper** l'écoulement. Les plateformes de revente interviennent **après** la décision, une fois le lot déclaré à risque. Les solutions de prix dynamique et de prévision sont généralement **propriétaires** et s'intègrent difficilement à un ERP libre déjà en place.

La plateforme développée dans ce projet se positionne dans cet espace : elle calcule, **à chaque vente**, la quantité invendue projetée de chaque lot, en comparant le stock au rythme de vente observé, puis **renvoie le résultat dans l'ERP** où les responsables de magasin travaillent déjà. Elle repose uniquement sur des composants libres et se déploie par un seul fichier de composition. Il s'agit toutefois d'un prototype, évalué sur des données simulées (3 magasins, 150 lots) : il ne prétend pas égaler la maturité, l'ampleur ni les modèles de prévision des solutions commerciales, et aucune comparaison de performances avec elles n'a été réalisée.

## 4. Architectures de référence

Le traitement de grands volumes de données s'organise classiquement selon quatre modèles (tableau 2).

| Architecture | Principe | Avantages | Limites |
|---|---|---|---|
| Batch | Les données sont accumulées puis traitées à intervalles réguliers. | Simplicité, robustesse, adaptation aux gros volumes. | Résultats différés : un lot peut devenir à risque sans que cela soit visible avant le traitement suivant. |
| Streaming | Chaque événement est traité à son arrivée. | Résultats immédiats. | Les calculs portant sur tout l'historique sont difficiles à réaliser en flux. |
| Lambda [5] | Une couche rapide (flux) et une couche batch (historique complet) calculent en parallèle ; une couche de service les combine. | Combine rapidité et exactitude. | Deux chaînes de traitement à maintenir, avec un risque de divergence entre elles. |
| Kappa [6] | Tout transite par le flux ; l'historique est retraité en rejouant le journal des événements. | Une seule chaîne de code. | Le rejeu de l'historique complet peut être long et coûteux. |

*Tableau 2 – Architectures de traitement de données.*

**Choix retenu.** La plateforme s'inspire de l'architecture Lambda dans une version simplifiée : un traitement en flux met à jour le stock et le risque à chaque vente, tandis qu'un traitement batch relit l'historique pour calculer la vitesse de vente moyenne de chaque lot. Les deux traitements reposent sur le même moteur (Apache Spark) et partagent le même calcul de risque, ce qui atténue l'inconvénient principal de Lambda, la duplication du code.

![Figure 1 – Architecture retenue](docs/etat-art-architecture.svg)

*Figure 1 – Architecture retenue, inspirée du modèle Lambda.*

## 5. Transport des événements

Le transport des événements entre les sources (ventes, lots) et les traitements est assuré par un système de messagerie. Deux familles existent : les courtiers de messages classiques, dans lesquels un message est supprimé une fois consommé, et les journaux d'événements distribués, qui conservent les messages et permettent de les relire.

| Solution | Caractéristiques | Adéquation au projet |
|---|---|---|
| Apache Kafka [1] | Journal distribué ; messages conservés sur disque, répartis en partitions, réplicables et relisibles. | Retenu. |
| RabbitMQ | Courtier de messages ; un message est retiré après consommation. | Inadapté : le rejeu des ventes est nécessaire au calcul batch et à la reprise après panne. |
| Redis Streams | Flux d'événements intégré à Redis. | Envisageable, mais écosystème d'intégration plus réduit avec Spark. |
| Services cloud (Pub/Sub, Kinesis, Event Hubs) | Équivalents gérés par un fournisseur. | Écartés : dépendance à un service payant, difficilement reproductible en local. |

*Tableau 3 – Solutions de transport des événements.*

Apache Kafka a été retenu pour trois propriétés [1][9]. La conservation des messages permet à Spark de relire l'historique des ventes pour calculer les vitesses. Le partitionnement par clé, ici le magasin, préserve l'ordre des ventes d'un même magasin tout en autorisant le traitement parallèle. Enfin, chaque consommateur mémorise sa position de lecture, ce qui permet de reprendre après un arrêt sans perte.

## 6. Traitement de flux

Les moteurs de traitement de flux se distinguent d'abord par leur modèle d'exécution : traitement par micro-lots ou traitement événement par événement.

| Moteur | Modèle | Points forts | Points faibles |
|---|---|---|---|
| Spark Structured Streaming [2][3][10] | Micro-lots à intervalle court (2 s dans le projet). | API unique pour le flux et le batch ; reprise par point de contrôle ; intégration avec Kafka et Parquet. | Latence de l'ordre de la seconde. |
| Apache Flink [4] | Traitement événement par événement. | Très faible latence ; gestion fine du temps des événements. | Exploitation plus lourde ; unification flux/batch moins immédiate. |
| Kafka Streams | Bibliothèque Java liée aux applications Kafka. | Aucun cluster à déployer. | Limité à l'écosystème Kafka et à la JVM ; peu adapté au batch sur l'historique. |
| Apache Storm | Traitement événement par événement. | Faible latence. | Largement supplanté par Flink et Spark. |

*Tableau 4 – Moteurs de traitement de flux.*

**Choix retenu.** Pour détecter des lots à risque sur plusieurs heures ou plusieurs jours, une latence de quelques secondes est suffisante : une décision de remise ne se prend pas à la milliseconde. L'avantage de Flink en latence n'apporte donc pas de bénéfice ici. L'argument décisif est la possibilité d'employer **un seul moteur pour le flux et le batch**, ce qui réduit le code à écrire et à maintenir.

### 6.1 Garanties de livraison

Dans un système distribué, un message peut être livré au plus une fois (risque de perte), au moins une fois (risque de doublon) ou exactement une fois. Les garanties offertes par Kafka et Spark sont élevées, mais l'exactitude de bout en bout dépend également du système de destination. La stratégie couramment adoptée, et retenue ici, associe une livraison *au moins une fois* à une **écriture idempotente** : rejouer une même vente ne modifie pas le résultat. Concrètement, chaque vente porte un identifiant unique et le stock n'est décrémenté que si cet identifiant n'a jamais été enregistré.

## 7. Stockage de l'état et des résultats

| Technologie | Type | Atouts | Rôle dans le projet |
|---|---|---|---|
| Redis [7] | Base clé-valeur en mémoire | Accès très rapide ; opérations atomiques (compteurs, scripts Lua) ; structures adaptées (hachages, ensembles). | État courant de chaque lot : stock, risque, alertes. |
| MongoDB | Base de documents | Schéma souple ; adaptée à l'historique. | Historique des alertes et des vitesses (prévu). |
| Apache Cassandra | Base orientée colonnes, distribuée | Très forte capacité d'écriture sur de nombreux nœuds. | Écartée : surdimensionnée pour 150 lots et 3 magasins. |
| PostgreSQL | Base relationnelle | Transactions, intégrité, SQL. | Déjà utilisée par Odoo ; inadaptée à un état modifié à chaque vente. |
| Apache Parquet [8] | Format de fichier en colonnes | Compact et rapide pour les calculs analytiques ; lisible par Spark. | Archive analytique des résultats du batch. |

*Tableau 5 – Technologies de stockage.*

**État courant.** Chaque vente doit modifier le stock d'un lot de façon atomique : si deux ventes arrivent simultanément, aucune ne doit écraser l'autre. Redis exécute un script Lua d'un seul bloc, sans interruption [7], ce qui fournit cette garantie sans verrou externe. Sa rapidité de lecture permet en outre à la synchronisation vers Odoo de consulter l'état sans attente.

**Séparation de l'état courant et de l'historique.** Une base en mémoire convient à l'état « à l'instant présent » mais devient coûteuse pour conserver plusieurs mois d'historique. Le projet prévoit donc de confier l'historique à MongoDB et à des fichiers Parquet, selon le principe courant de séparation entre stockage « chaud » et stockage « froid ».

## 8. Intégration avec le progiciel de gestion

Les ERP tels qu'Odoo exposent des interfaces d'échange : API XML-RPC et JSON-RPC, import de fichiers, modules sur mesure. L'ERP n'étant pas conçu pour analyser des flux de ventes, un schéma courant consiste à le conserver comme **référence des données maîtres** (produits, lots, dates de péremption) et à déléguer le calcul à une plateforme de données, qui renvoie ensuite son résultat dans l'ERP par son API. Cette organisation préserve les performances de l'ERP et évite de modifier son cœur.

## 9. Synthèse des choix technologiques

| Besoin | Choix | Justification principale |
|---|---|---|
| Transport des ventes et des lots | Apache Kafka | Conservation et relecture des messages ; partitionnement par magasin. |
| Traitement en continu et batch | Apache Spark | Moteur unique pour les deux modes ; latence de 2 s suffisante. |
| État courant des lots | Redis (scripts Lua) | Décrément atomique ; lectures très rapides. |
| Historique des alertes | MongoDB (prévu) | Documents souples adaptés à l'historique. |
| Archive analytique | Apache Parquet | Format en colonnes lisible par Spark. |
| Déploiement | Docker Compose | Reproductibilité sur un poste de travail. |
| Lien avec l'ERP | API d'Odoo et module sur mesure | L'ERP reste la référence ; le calcul est externe. |

*Tableau 6 – Synthèse des choix.*

## 10. Limites et perspectives

Le micro-lot de deux secondes n'est pas du temps réel au sens strict. Ce choix est adapté au cas d'usage, mais ne conviendrait pas à des décisions à la milliseconde. L'exactitude de bout en bout repose sur l'idempotence côté Redis, et non sur des transactions Kafka de bout en bout. Enfin, la projection par vitesse moyenne suppose une demande régulière : elle ne tient compte ni du jour de la semaine, ni de la météo, ni des promotions.

Deux axes d'amélioration se dégagent. D'une part, la prévision de la demande pourrait être affinée par des modèles statistiques ou d'apprentissage automatique intégrant la saisonnalité et l'effet des remises. D'autre part, la robustesse de la plateforme reste à mesurer : réplication de Kafka, de Redis et de MongoDB, tests de panne et évaluations de performance constituent les prochaines étapes.

## 11. Conclusion

Chaque composant répond à un besoin précis : Kafka conserve et distribue les événements, Spark les traite en flux et en lots avec un moteur unique, Redis tient l'état courant de manière atomique, et Odoo demeure la référence des données. Ces choix privilégient la simplicité et la reproductibilité plutôt que la performance maximale, ce qui est cohérent avec l'échelle du projet (3 magasins, 150 lots) tout en restant transposables à un volume supérieur.

## Références

[1] J. Kreps, N. Narkhede, J. Rao, « Kafka: a Distributed Messaging System for Log Processing », *NetDB Workshop*, 2011.

[2] M. Zaharia et al., « Discretized Streams: Fault-Tolerant Streaming Computation at Scale », *ACM SOSP*, 2013.

[3] M. Armbrust et al., « Structured Streaming: A Declarative API for Real-Time Applications in Apache Spark », *ACM SIGMOD*, 2018.

[4] P. Carbone et al., « Apache Flink: Stream and Batch Processing in a Single Engine », *IEEE Data Engineering Bulletin*, 36(4), 2015.

[5] N. Marz, J. Warren, *Big Data: Principles and Best Practices of Scalable Real-Time Data Systems*, Manning, 2015.

[6] J. Kreps, « Questioning the Lambda Architecture », *O'Reilly Radar*, 2014.

[7] Documentation Redis, « Scripting with Lua » : https://redis.io/docs

[8] Documentation Apache Parquet : https://parquet.apache.org/docs/

[9] Documentation Apache Kafka : https://kafka.apache.org/documentation/

[10] Apache Spark, « Structured Streaming Programming Guide » : https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html

[11] Loi n° 2016-138 du 11 février 2016 relative à la lutte contre le gaspillage alimentaire, République française.

[12] Loi n° 2020-105 du 10 février 2020 relative à la lutte contre le gaspillage et à l'économie circulaire, République française.

[13] Documentation Odoo 18, module Inventaire (dates d'expiration) : https://www.odoo.com/documentation/18.0/
