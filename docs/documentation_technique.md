# DOCUMENTATION TECHNIQUE

**Projet Big Data : plateforme de pilotage logistique et industriel**
Hadoop 3.5.0 (HDFS, YARN) · Apache Spark 4.3.0 · Docker Compose · Année 2026-2027

> **Légende d’avancement** : ✅ réalisé et validé · 🔶 partiel · ⏳ à faire.
> Les éléments marqués *(à vérifier)* sont déduits de l’énoncé ou de la logique des données, et doivent être confirmés sur les fichiers réels.

---

## 1. Contexte

### 1.1 Entreprise et besoin

L’entreprise (GlobalTech Industries dans l’énoncé du projet ; harmonisez le nom dans tous vos documents) est un groupe industriel présent dans plusieurs pays. Elle pilote sa chaîne logistique avec des fichiers Excel et des exports isolés. Les données sont dispersées, de qualité inégale, et aucun historique fiable n’existe.

L’équipe de data engineering doit réaliser un **prototype de plateforme Big Data** qui collecte, nettoie, historise et analyse ces données, puis les expose sous forme d’indicateurs fiables.

### 1.2 Objectifs

- Stocker les données de façon **distribuée, tolérante aux pannes et organisée** (HDFS).
- Exécuter les traitements Spark **sur un cluster YARN**, jamais en mode local.
- Produire des données **propres, historisées et tracées** (couches bronze, silver, gold, rejets).
- Calculer des **indicateurs métier** de façon performante.
- Traiter un **flux d’événements** de capteurs.
- Être **testé, documenté et exploitable** par une autre équipe.

### 1.3 Périmètre

| Dans le périmètre | Hors périmètre |
| --- | --- |
| HDFS, YARN, Spark (batch et Structured Streaming), Hadoop Streaming (comparaison MapReduce), Docker Compose, Git, pytest, CI | Spark MLlib, Kafka |

### 1.4 Environnement technique

| Élément | Valeur |
| --- | --- |
| Orchestration locale | Docker Compose (Docker Desktop, moteur Linux/WSL2) |
| Hadoop | 3.5.0 |
| Spark | 4.3.0, exécuté **sur YARN** (pas en Standalone) |
| Services | `namenode`, `datanode1`, `datanode2`, `datanode3`, `resourcemanager`, `nodemanager1`, `nodemanager2`, `spark-client`, `spark-history-server` |
| Adresse HDFS pour Spark | `hdfs://namenode:8020` (port RPC du NameNode) |
| Interfaces web | NameNode : `http://localhost:9870` · ResourceManager : `http://localhost:8088` · History Server : `http://localhost:18080` |
| Code et configuration dans le conteneur | `/opt/project/src/main.py`, `/opt/project/conf/app.json` |
| Données d’exemple | `data/echantillon/J1` |

La procédure de démarrage est détaillée dans le **Guide de démarrage rapide** (fichier `guide_demarrage_rapide.md`).

### 1.5 Contraintes imposées par l’énoncé

- Traitements finaux sur YARN.
- Pas d’UDF Python classique quand une fonction Spark native existe, sauf justification écrite.
- Chaque choix technique justifié par une mesure ou un calcul.
- Versions de Spark et Hadoop identiques à celles du cours.
- Code versionné, historique de contributions lisible pour chaque membre.

---

## 2. Présentation des données fournies et de leur format

### 2.1 Mode de livraison

Un générateur à graine fixe produit trois jours de données : **J1, J2 et J3**, livrés selon les jalons. Cela permet de tester le chargement incrémental et le rejeu sans doublon.

Le jeu **J1** est actuellement importé dans HDFS sous `/data/bronze` : **126 fichiers** répartis en cinq catégories (commandes, clients, produits, logs_web, capteurs). Le contrôle `hdfs fsck` initial a indiqué `HEALTHY`, 3 DataNodes, 126 blocs validés, réplication moyenne de 3, aucun bloc manquant ou corrompu.

### 2.2 Les cinq jeux de données

| Jeu | Format | Granularité d’une ligne | Remarques de l’énoncé |
| --- | --- | --- | --- |
| clients | CSV | Un client | Valeurs manquantes, doublons |
| produits | CSV | Une version d’un produit | Plusieurs versions d’un même produit (prix, famille) |
| commandes | CSV | Une ligne de commande (un produit acheté) | 10 à 50 millions de lignes, anomalies volontaires, produit très fréquent (déséquilibre de clé) |
| logs_web | Texte | Une requête web | Lignes mal formées, statuts 404 et 500 |
| capteurs | JSON, un fichier toutes les 5 s | Un événement de capteur | Événements en retard, doublons |

> **Point à vérifier** : l’énoncé parle de JSON, un fichier toutes les 5 secondes, alors que la liste des colonnes mentionne `jsonl`. Contrôlez le format exact (un objet par ligne ou un tableau) car cela change la lecture Spark.
>
> **Conséquence probable** : un fichier toutes les 5 secondes produit de très nombreux petits fichiers. Cela explique en partie les 126 fichiers de J1 *(à vérifier)* et pose la question classique du **problème des petits fichiers** sur HDFS (charge sur le NameNode, nombre de tâches Spark). À traiter au Lot 7.

### 2.3 Dictionnaire des colonnes

#### clients

| Colonne | Description |
| --- | --- |
| `customer_id` | Identifiant du client (clé) |
| `company_name` | Nom de la société ou de la filiale |
| `contact_first_name`, `contact_last_name` | Contact (donnée personnelle) |
| `email`, `phone` | Coordonnées (données personnelles) |
| `country`, `city` | Localisation |
| `segment` | Segment client |
| `created_at`, `updated_at` | Dates de création et de mise à jour |

#### produits

| Colonne | Description |
| --- | --- |
| `product_id` | Identifiant du produit (non unique : une ligne par version) |
| `product_name` | Libellé |
| `family`, `category` | Famille et catégorie |
| `unit_price_eur` | Prix unitaire en euros pour cette version |
| `updated_at` | Date d’effet de la version (base de l’historisation SCD2) |
| `extracted_at` | Date d’extraction du fichier |

#### commandes

| Colonne | Description |
| --- | --- |
| `order_id` | Identifiant de la commande (clé) |
| `order_ts` | Horodatage de la commande |
| `customer_id` | Client (référence vers `clients`) |
| `product_id` | Produit (référence vers `produits`) |
| `quantity` | Quantité |
| `unit_price_eur` | Prix unitaire enregistré sur la commande |
| `country` | Pays de la commande |
| `warehouse_id` | Entrepôt (aucune table de référence fournie) |
| `channel` | Canal de vente |
| `status` | Statut de la commande |

#### logs_web

| Colonne | Description |
| --- | --- |
| `IP_address` | Adresse IP (donnée personnelle) |
| `event_time` | Horodatage |
| `URI` | Ressource demandée |
| `method` | Méthode HTTP |
| `status` | Code HTTP (404 et 500 attendus) |

#### capteurs

| Colonne | Description |
| --- | --- |
| `event_id` | Identifiant de l’événement (censé être unique) |
| `sensor_id`, `machine_id` | Capteur et machine |
| `site`, `country` | Localisation |
| `metric`, `unit`, `value` | Mesure, unité, valeur |
| `event_time` | Horodatage de l’événement |

---

## 3. Analyse des données

Les données fournies sont regroupées **par dossier** : chaque dossier correspond à une même source. Les deux dernières colonnes de ce tableau décrivent le rôle de chaque source dans la plateforme.

| Dossier | Extension | Contenu | Rôle dans la plateforme |
| --- | --- | --- | --- |
| clients | csv | Informations sur les clients, par société, pays et ville | Dimension `dim_client` |
| produits | csv | Liste des produits et de leurs versions successives | Dimension `dim_produit` en SCD type 2 |
| commandes | csv | Transactions : un achat de produit par un client | Table de faits `fact_commandes` |
| logs_web | log | Traces de navigation web | Indicateur d’erreurs 404 et 500 |
| capteurs | jsonl | Événements émis par les capteurs des machines | Flux Streaming et agrégats par fenêtre |

---

## 4. Énumération des anomalies et traitement associé

Cette section reprend l’inventaire des anomalies détectées et ajoute, pour chacune, la décision de traitement. Trois types de traitement existent :

- **Normaliser** : corriger la valeur et conserver la ligne.
- **Dédoublonner** : conserver une ligne, écarter les autres.
- **Rejeter** : écarter la ligne vers `/data/rejects` avec un code de motif.

Seuls les rejets et les doublons entrent dans le contrôle d’égalité : **lignes propres + rejets + doublons = lignes lues**.

> **Règle de couche** : la couche bronze ne nettoie rien et ne déduplique rien. Les valeurs d’origine et les doublons doivent rester disponibles. Tout ce qui suit s’applique en **silver**.

### 4.1 Anomalies de clients

| Anomalie | Traitement | Règle |
| --- | --- | --- |
| Doublons exacts et liés à la casse | Dédoublonner | Clé normalisée (minuscules, sans espaces) ; garder la ligne au `updated_at` le plus récent |
| Casse des emails | Normaliser | Passage en minuscules |
| `_at_` à la place de `@` | Normaliser | Remplacement, puis validation par expression régulière ; sinon rejet `R05_INVALID_FORMAT` |
| Espaces en début et fin de valeur | Normaliser | `trim` sur toutes les colonnes texte |
| Colonnes vides dans certaines lignes | Normaliser ou rejeter | `NULL` conservé pour un champ non clé ; rejet `R03_MISSING_KEY` si `customer_id` est vide |
| Variantes de `country` (fr-France, Espana-es…) | Normaliser | Table de correspondance vers un code ISO ; non résolu : rejet `R04_INVALID_VALUE` |
| Formats de date mêlés pour `updated_at` (JJ/MM/AAAA au lieu de AAAA-MM-JJ) | Normaliser | Analyse avec plusieurs formats, sortie en date ISO |

### 4.2 Anomalies de produits

| Anomalie | Traitement | Règle |
| --- | --- | --- |
| Doublons exacts et liés à la casse | Dédoublonner | Clé `product_id` + `updated_at` normalisée |
| Incohérences de casse ou d’espacement | Normaliser | `trim`, casse uniforme |
| Catégorie incohérente avec le libellé du produit | **À décider** | Référentiel famille / catégorie par libellé ; non résolu : rejet `R04_INVALID_VALUE` |
| Virgule comme séparateur décimal dans le prix | Normaliser | Remplacement par un point, conversion en décimal |
| Prix négatif | Rejeter | `R04_INVALID_VALUE` |

### 4.3 Anomalies de commandes

| Anomalie | Traitement | Règle |
| --- | --- | --- |
| Lignes séparées par `;` au lieu de `,` | Normaliser | Détection du séparateur ligne par ligne, nouvelle séparation |
| Deux colonnes parasites (`EXTRA`, `42`) | Normaliser | Ignorer les colonnes au-delà du schéma |
| Lignes tronquées, coupées au milieu d’une valeur | Rejeter | `R02_MALFORMED_LINE` |
| Doublons d’`order_id` *(à vérifier)* | Dédoublonner | Une ligne par `order_id` |
| Quantité nulle ou négative, valeurs manquantes *(à vérifier)* | Rejeter | `R04_INVALID_VALUE` ou `R03_MISSING_KEY` |
| `customer_id` ou `product_id` inconnu *(à vérifier)* | Rejeter | `R06_REF_INTEGRITY` |
| Produit très fréquent (déséquilibre de clé) | Mesurer, traiter au Lot 7 | Ratio max sur médiane par `product_id` |

> **Conséquence pour la couche bronze** : les lignes à séparateur `;` et les lignes tronquées sont mal lues par un lecteur CSV standard. Pour que bronze conserve tout sans perte, deux options : lire `commandes` en **texte brut** (une colonne `raw_line`) et analyser en silver, ou lire en CSV avec une colonne de capture des lignes corrompues. Vérifiez laquelle votre ingestion actuelle utilise.

### 4.4 Anomalies de logs_web

| Anomalie | Traitement | Règle |
| --- | --- | --- |
| Lignes vides ou tronquées | Rejeter | `R02_MALFORMED_LINE` |
| Tiret pour indiquer une valeur absente | Normaliser | Remplacer `-` par `NULL` |
| Statuts 404 et 500 | Conserver | Ce ne sont pas des erreurs de données : ils alimentent un indicateur |

### 4.5 Anomalies de capteurs

| Anomalie | Traitement | Règle |
| --- | --- | --- |
| Valeurs négatives | Rejeter ou signaler | Règle par métrique : une température peut être négative, pas un débit |
| `event_id` en double | Dédoublonner | `dropDuplicates` sur `event_id` (avec watermark en streaming) |
| Événements en retard *(à vérifier)* | Traiter par watermark | Voir section 8, traitement T9 |
| Unités incohérentes *(à vérifier)* | Normaliser | Conversion vers une unité de référence par métrique |

### 4.6 Codes de rejet

| Code | Signification |
| --- | --- |
| `R01_DUPLICATE` | Doublon écarté |
| `R02_MALFORMED_LINE` | Ligne tronquée, vide ou mal structurée |
| `R03_MISSING_KEY` | Clé ou champ obligatoire absent |
| `R04_INVALID_VALUE` | Valeur hors domaine (négatif, pays inconnu) |
| `R05_INVALID_FORMAT` | Format invalide (email, date) |
| `R06_REF_INTEGRITY` | Référence vers un client ou un produit inexistant |

### 4.7 Pseudonymisation

| Champs concernés | Méthode proposée |
| --- | --- |
| `email`, `phone`, `contact_first_name`, `contact_last_name`, `IP_address` | Hachage SHA-256 avec sel ; le sel est stocké hors du dépôt Git |

Justification à rédiger : le hachage conserve la possibilité de joindre ou de compter par valeur distincte, tandis qu’un simple masquage la supprime.

---

## 5. Relations entre les données

### 5.1 Clés et références

| Relation | Colonne source | Colonne cible | Cardinalité | Remarque |
| --- | --- | --- | --- | --- |
| commandes → clients | `commandes.customer_id` | `clients.customer_id` | N à 1 | Contrôle d’intégrité (`R06`) |
| commandes → produits | `commandes.product_id` | `produits.product_id` | N à N *(par version)* | Il faut choisir la version valide à la date de commande |
| commandes → pays | `commandes.country` | `clients.country` | | Pays de la commande et pays du client peuvent différer ; à vérifier |
| commandes → entrepôt | `commandes.warehouse_id` | aucune | | Pas de table de référence : dimension dégénérée |
| capteurs → machine, site | `machine_id`, `site`, `country` | aucune | | Pas de table de référence fournie |
| logs_web | `IP_address`, `URI` | aucune | | Pas de clé vers les autres jeux *(à vérifier)* |

### 5.2 Relation centrale : prix applicable à la date de commande

Un produit a plusieurs versions (prix, famille). Pour une commande passée à `order_ts`, le prix applicable est celui de la version dont l’intervalle de validité contient cette date :

```
produits.valid_from <= commandes.order_ts < produits.valid_to
```

Avec `valid_from = updated_at` et `valid_to` = `updated_at` de la version suivante du même produit (`NULL` ou date très lointaine pour la version courante). L’écart entre `commandes.unit_price_eur` et ce prix applicable est lui-même un indicateur de qualité.

### 5.3 Relations entre jeux : synthèse

```mermaid
erDiagram
    CLIENTS ||--o{ COMMANDES : passe
    PRODUITS ||--o{ COMMANDES : concerne
    CLIENTS { string customer_id PK }
    PRODUITS { string product_id PK }
    COMMANDES { string order_id PK }
    CAPTEURS { string event_id PK }
    LOGS_WEB { string ligne "sans cle" }
```

---

## 6. Schéma d’architecture technique

### 6.1 Vue d’ensemble

```mermaid
flowchart LR
    S["Sources J1, J2, J3<br/>CSV, logs, JSON"] --> B["/data/bronze<br/>fichiers bruts"]
    B --> BP["/data/bronze_parquet<br/>Parquet par ingestion_date"]
    BP --> SI["/data/silver<br/>donnees propres, historisees"]
    BP --> RJ["/data/rejects<br/>lignes rejetees + motif"]
    SI --> G["/data/gold<br/>etoile et indicateurs"]
    CAP["Capteurs JSON<br/>un fichier / 5 s"] --> ST["Spark Structured Streaming"]
    ST --> G
    Y["YARN : 1 ResourceManager, 2 NodeManagers"] -. execute .-> BP
    Y -. execute .-> SI
    Y -. execute .-> G
    H["Spark History Server"] -. lit les event logs .-> Y
```

### 6.2 Couches HDFS

| Zone HDFS | Rôle | État |
| --- | --- | --- |
| `/data/bronze` | Fichiers sources bruts, conservés sans modification | ✅ J1 importé (126 fichiers) |
| `/data/bronze_parquet` | Données structurées en Parquet (Snappy), partitionnées par date d’ingestion | 🔶 Commandes validées (`ingestion_date=2026-12-06`, 2 fichiers `part-….snappy.parquet`, `_SUCCESS`) |
| `/data/silver` | Données nettoyées, contrôlées, dédupliquées, historisées | ⏳ |
| `/data/gold` | Modèle en étoile et indicateurs métier | ⏳ |
| `/data/rejects` | Enregistrements rejetés et leurs motifs | ⏳ |
| `/data/checkpoints` *(proposé)* | Checkpoints du streaming | ⏳ |
| `/data/audit` *(proposé)* | Journal d’exécution des jobs | ⏳ |

> **Choix d’architecture à justifier dans le rapport** : l’énoncé décrit la couche « Raw / Bronze » comme du Parquet partitionné. Votre architecture sépare les **fichiers bruts** (`/data/bronze`) du **Parquet** (`/data/bronze_parquet`). Ce choix est défendable (conservation exacte de la source, rejeu possible depuis les fichiers d’origine) mais il double le stockage et il faut l’expliquer, idéalement avec les volumes mesurés.

### 6.3 Plateforme (Lot 1)

| Composant | Quantité | Rôle |
| --- | --- | --- |
| NameNode | 1 | Métadonnées HDFS, point d’accès |
| DataNode | 3 | Stockage des blocs, réplication 3 possible |
| ResourceManager | 1 | Gestion des ressources YARN |
| NodeManager | 2 | Exécution des conteneurs YARN (les exécuteurs Spark s’y enregistrent) |
| Spark History Server | 1 | Historique des applications, source du benchmark |
| Spark client | 1 | Soumission des jobs avec `--master yarn --deploy-mode client` |

Avec 3 DataNodes, la comparaison **réplication 3 contre erasure coding** (Lot 7) est réalisable, ce qui n’aurait pas été le cas avec 2.

### 6.4 Principes de conception

- **Bronze immuable** : aucun nettoyage, aucune déduplication.
- **Rejeu idempotent** : relancer un même jour donne le même résultat (écriture par remplacement dynamique de partition).
- **Qualité en un seul passage** : toutes les règles sont évaluées en une passe et produisent un motif de rejet.
- **Schémas explicites** en silver, pas d’inférence.
- **Fonctions natives Spark** de préférence aux UDF Python.

---

## 7. Modélisation des données

### 7.1 Tables transverses

**`rejects`** : `source`, `ingestion_date`, `run_id`, `motif` (code R0x), `ligne_brute`, `regle_declenchee`.

**`audit_runs`** : `run_id`, `job`, `date_donnees`, `debut`, `fin`, `statut`, `lignes_lues`, `lignes_propres`, `lignes_rejetees`, `lignes_doublons`, `controle_egalite`, `version_code`.

### 7.2 Couche silver

| Table | Colonnes principales | Remarque |
| --- | --- | --- |
| `silver.clients` | customer_id, company_name, email_hash, phone_hash, nom_hash, prenom_hash, country_iso, city, segment, created_at, updated_at | Une ligne par client |
| `silver.produits` | product_id, product_name, family, category, unit_price_eur, valid_from, valid_to, is_current | SCD type 2 |
| `silver.commandes` | order_id, order_ts, order_date, customer_id, product_id, quantity, unit_price_eur, country_iso, warehouse_id, channel, status | Partition par `order_date` |
| `silver.logs_web` | ip_hash, event_time, uri, method, status | |
| `silver.capteurs` | event_id, sensor_id, machine_id, site, country_iso, metric, event_time, unit, value | |

### 7.3 Couche gold : modèle en étoile

```mermaid
erDiagram
    FACT_COMMANDES }o--|| DIM_DATE : date_key
    FACT_COMMANDES }o--|| DIM_CLIENT : customer_key
    FACT_COMMANDES }o--|| DIM_PRODUIT : product_key
    FACT_COMMANDES }o--|| DIM_PAYS : country_key
    FACT_COMMANDES }o--|| DIM_CANAL : channel_key
    FACT_COMMANDES {
        string order_id
        int quantity
        decimal prix_commande
        decimal prix_applicable
        decimal montant_ligne
        string warehouse_id
        string status
    }
    DIM_PRODUIT {
        int product_key PK
        string product_id
        date valid_from
        date valid_to
    }
```

**Grain** de `fact_commandes` : une ligne de commande.

| Dimension | Contenu |
| --- | --- |
| `dim_date` | date_key, jour, semaine, mois, trimestre, année |
| `dim_client` | customer_key, customer_id, société, segment, pays, ville |
| `dim_produit` | product_key, product_id, nom, famille, catégorie, prix, valid_from, valid_to |
| `dim_pays` | country_key, code ISO, nom |
| `dim_canal` | channel_key, canal |

**Autres faits** : `fact_capteurs_fenetre` (fenêtre, capteur, machine, site, pays, métrique, moyenne, min, max, nombre d’événements, alerte) et `fact_logs_horaire` (heure, URI, status, nombre de requêtes).

### 7.4 Indicateurs métier (au moins 6 exigés)

| N° | Indicateur | Technique |
| --- | --- | --- |
| 1 | Chiffre d’affaires par pays et par mois | Agrégation |
| 2 | Top N produits par pays | Fonction de fenêtre (`row_number` ou `rank`) |
| 3 | Chiffre d’affaires journalier et moyenne mobile 7 jours | Fenêtre glissante |
| 4 | Écart entre prix de commande et prix applicable | Jointure SCD2 |
| 5 | Répartition des commandes par statut et canal | Agrégation |
| 6 | Panier moyen par segment client | Jointure et agrégation |
| 7 | Taux d’erreurs 404 et 500 par heure | Agrégation sur logs |
| 8 | Alertes capteurs au-delà d’un seuil | Streaming |

---

## 8. Énumération des traitements à effectuer sur Spark

Tous les traitements sont lancés sur YARN :

```
spark-submit --master yarn --deploy-mode client <script>
```

| N° | Traitement | Entrée → sortie | Opérations principales | Lot | État |
| --- | --- | --- | --- | --- | --- |
| T1 | Ingestion bronze Parquet | `/data/bronze` → `/data/bronze_parquet/{source}` | Lecture sans nettoyage, ajout de `ingestion_date`, `source_file`, `run_id` ; écriture Parquet Snappy partitionnée ; remplacement dynamique de partition pour un rejeu sans doublon | 2 | 🔶 commandes validé, 4 sources à faire |
| T2 | Silver clients | bronze_parquet → silver + rejects | `trim`, `lower`, `regexp_replace` (`_at_`), correspondance des pays, dates multi-formats avec `coalesce(to_date(…))`, déduplication par `row_number`, `sha2` pour la pseudonymisation | 3 | ⏳ |
| T3 | Silver produits (SCD2) | bronze_parquet → silver + rejects | Normalisation des prix (virgule), rejet des prix négatifs, déduplication, calcul de `valid_to` avec `lead` sur `updated_at` par `product_id` | 3 | ⏳ |
| T4 | Silver commandes | bronze_parquet → silver + rejects | Gestion des séparateurs `;`, suppression des colonnes parasites, rejet des lignes tronquées, typage, déduplication sur `order_id`, contrôle d’intégrité vers clients et produits | 3 | ⏳ |
| T5 | Silver logs_web | bronze_parquet → silver + rejects | Extraction par `regexp_extract`, rejet des lignes vides ou tronquées, `-` vers `NULL`, hachage de l’IP | 3 | ⏳ |
| T6 | Silver capteurs (batch) | bronze_parquet → silver + rejects | Typage, règles par métrique, déduplication sur `event_id` | 3 | ⏳ |
| T7 | Contrôle d’égalité et audit | tous jobs → `/data/audit` | Calcul de lignes propres + rejets + doublons = lues, écriture dans `audit_runs` | 3, 8 | ⏳ |
| T8 | Gold étoile et indicateurs | silver → gold | Construction des dimensions et de `fact_commandes` ; jointure d’intervalle pour le prix applicable ; indicateurs 1 à 7 avec fonctions de fenêtre | 4 | ⏳ |
| T9 | Streaming capteurs | fichiers JSON → gold | Structured Streaming ; agrégats par fenêtre de temps ; `withWatermark` ; `dropDuplicates` ; checkpoint ; alertes sur seuil ; écriture idempotente | 5 | ⏳ |
| T10 | MapReduce contre Spark | commandes → chiffre d’affaires par pays | Même calcul avec Hadoop Streaming et avec Spark, avec compteurs de lignes invalides ; comparaison de temps, lignes lues, simplicité | 6 | ⏳ |
| T11 | Benchmark de performance | un indicateur, version naïve et optimisée | Format, partitionnement, traitement du skew par **deux méthodes** (salage, `broadcast`, AQE), cache justifié, compression ; lecture de trois `explain` | 7 | ⏳ |

### 8.1 Règles communes à tous les traitements

1. Ajouter `ingestion_date`, `source_file` et `run_id` dès bronze Parquet.
2. Écrire en **remplacement dynamique de partition** pour garantir le rejeu.
3. Évaluer toutes les règles de qualité **en un passage**, produire une colonne de motif, puis séparer propres, rejets et doublons.
4. Écrire une ligne dans `audit_runs` à chaque exécution.
5. Ne jamais écrire de chemin ou de paramètre en dur : tout passe par `conf/app.json`.

### 8.2 Traitements de benchmark à mesurer (Lot 7)

| Levier | Mesure à relever |
| --- | --- |
| Format (CSV, Parquet) | Volume sur HDFS, temps de lecture |
| Compression (Snappy, gzip, zstd) | Volume, temps |
| Partitionnement | Nombre de fichiers, partitions lues |
| Skew de `product_id` | Ratio max sur médiane avant et après, durée des tâches les plus lentes |
| Cache | Temps total sur plusieurs actions |
| Réplication 3 contre erasure coding | Volume physique, tolérance aux pannes, coût |
| Petits fichiers (capteurs) | Nombre de fichiers, durée de lecture |

---

## 9. Organisation et pilotage

### 9.1 État d’avancement

| Lot | Intitulé | État | Preuve ou reste à faire |
| --- | --- | --- | --- |
| 0 | Cadrage | 🔶 | Documentation technique en cours ; backlog Kanban et planning à créer |
| 1 | Plateforme | ✅ | Cluster Docker validé : 3 DataNodes, 2 NodeManagers, History Server ; `fsck` HEALTHY. Reste le test de relance en moins de 10 minutes par un tiers |
| 2 | Bronze | 🔶 | J1 brut en HDFS (126 fichiers) ; Parquet validé pour commandes. Restent 4 sources, J2 et J3, test de rejeu, droits et quotas |
| 3 | Silver | ⏳ | À développer |
| 4 | Gold | ⏳ | À développer |
| 5 | Streaming | ⏳ | À développer |
| 6 | MapReduce contre Spark | ⏳ | À développer |
| 7 | Performance | ⏳ | À développer |
| 8 | Industrialisation | ⏳ | Tests, CI, audit, simulation de panne |
| 9 | Rendu | ⏳ | README, runbook, rapport |

### 9.2 Backlog Kanban

Colonnes : **Backlog → À faire (semaine) → En cours → En revue → Terminé**, 2 à 3 cartes maximum en cours par personne. Une carte est terminée quand le code est fusionné, un test est écrit et une mesure ou capture est ajoutée au rapport.

Priorités : **M** indispensable · **S** important · **C** optionnel.

| Lot | Cartes principales | Heures | Priorité |
| --- | --- | --- | --- |
| 0 | Architecture, modèle, backlog, rôles, planning, dictionnaire, règles de qualité | 10 | M |
| 1 | Cluster Docker, guide de relance, test des 10 minutes | 18 | M |
| 2 | Arborescence HDFS, ingestion J1, J2, J3, rejeu idempotent, droits et quotas | 14 | M |
| 3 | Schémas, qualité en un passage, rejets, déduplication, SCD2, pseudonymisation, contrôle d’égalité | 22 | M |
| 4 | Étoile, 6 indicateurs, top N, moyenne mobile, prix applicable | 18 | M |
| 5 | Fenêtres, watermark, déduplication, checkpoint, alertes, idempotence | 16 | S |
| 6 | Calcul identique en Hadoop Streaming et Spark, tableau comparatif | 10 | S |
| 7 | Version naïve et optimisée, skew par deux méthodes, cache, compression, réplication contre erasure coding | 14 | S |
| 8 | Modules, config externe, logs, pytest, CI, table d’audit, panne d’un DataNode et fiche d’incident | 12 | S |
| 9 | README, dictionnaire, runbook, rapport, soutenance | 6 | M |
| **Total** | | **140** | |

### 9.3 Rôles

| Rôle | Lots | Livrables propres |
| --- | --- | --- |
| Architecte plateforme | 1, 2, volet HDFS du 7 | Cluster, arborescence, droits, quotas, erasure coding, fiche d’incident |
| Data engineer batch | 3, 4 | Silver, gold, indicateurs |
| Data engineer streaming et performance | 5, 6, 7 | Flux, comparaison MapReduce et Spark, benchmark |
| Responsable qualité et delivery | 0, 8, 9 | Backlog, tests, CI, audit, documentation |

Chaque membre contribue à au moins deux lots et doit pouvoir expliquer l’ensemble du projet à l’oral.

> **Situation actuelle** : le travail est mené par un seul membre du groupe. Les lots M forment un projet cohérent qui tient seul ; les lots S pourront être repris par les autres membres. Les contributions sont tracées dans Git (une branche par lot) et dans le tableau Kanban.

### 9.4 Planning

Dates à caler sur le calendrier réel (S1 = début du projet).

| Jalon | Semaines | Contenu | Critère de passage |
| --- | --- | --- | --- |
| J1 | S1 à S2 | Cadrage validé, cluster opérationnel, ingestion de J1 | Relance du cluster en moins de 10 minutes ; J1 en bronze |
| J2 | S3 à S4 | Silver complet, tests, première CI, ingestion de J2 | Égalité propres + rejets + doublons = total vérifiée ; rejeu de J2 sans doublon |
| J3 | S5 à S6 | Gold, streaming, MapReduce contre Spark, ingestion de J3 | 6 indicateurs ; reprise du flux après arrêt ; comparaison chiffrée |
| J4 | S7 à S8 | Benchmark, panne de DataNode, runbook, rapport, soutenance | Livrables déposés ; démonstration répétée |

### 9.5 Risques

| Risque | Parade |
| --- | --- |
| Machine insuffisante pour 10 à 50 millions de lignes | Limiter la mémoire par conteneur, tester sur échantillon (`data/echantillon/J1`), mesurer tôt |
| Perte des données HDFS par une commande destructive | Ne jamais lancer `docker compose down -v` sans vouloir effacer les volumes ; sauvegarder les fichiers sources |
| Bronze Parquet qui perd les lignes mal formées de commandes | Lire en texte brut ou capturer les lignes corrompues (voir section 4.3) |
| Règles de qualité floues | Codes de rejet figés (section 4.6) |
| Schéma modifié en J2 ou J3 | Schéma versionné, test sur un changement de colonne |
| Charge de travail en solo | Priorités M, S, C ; reprise des lots S par le groupe |

### 9.6 Conventions du dépôt

- Branches : `main` protégée, une branche par carte (`lot3-scd2-produits`), fusion par demande de revue.
- Commits : préfixe de lot (`[L3] …`).
- Structure : `infra/` (Docker Compose), `src/` (un module par couche), `conf/`, `tests/`, `docs/`, `benchmarks/`.
- Registre des décisions : un court fichier par décision (contexte, options, mesure, choix).

### 9.7 Livrables finaux

Dépôt Git (code, configuration, tests, CI, Docker Compose) · rapport technique · dictionnaire de données et schéma d’architecture légendé · tableau de benchmark · fiche d’incident (symptôme, hypothèses, preuves, cause, correction, validation, prévention) · runbook d’exploitation · démonstration de 15 minutes avec questions individuelles.
