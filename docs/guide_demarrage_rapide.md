# GUIDE DE DÉMARRAGE RAPIDE

**Projet Big Data — Hadoop, HDFS, YARN et Apache Spark**

**Objectif** : démarrer l’environnement Docker, vérifier le cluster Hadoop, puis lancer le traitement Spark sur YARN et contrôler les fichiers Parquet produits dans HDFS.

| Rubrique | Détail |
| --- | --- |
| Environnement | Docker Compose • Hadoop 3.5.0 • Spark 4.3.0 |
| Mode d’exécution | Spark sur YARN (pas Spark Standalone) |
| Données d’exemple | Livraison J1 |
| État couvert par ce guide | Infrastructure validée et ingestion Parquet des commandes |

> À utiliser depuis le dossier du projet contenant le fichier `docker-compose.yml`. Les commandes ci-dessous sont prévues pour PowerShell sous Windows.

---

## 1. Prérequis

- Docker Desktop installé et démarré, avec le moteur Linux/WSL2 opérationnel.
- PowerShell ouvert dans le dossier du projet (le dossier qui contient `docker-compose.yml`).
- Les fichiers de données de l’échantillon J1 présents dans le dossier `data/echantillon/J1`.

Vérifier que Docker répond :

```powershell
docker --version
docker compose version
docker info
```

Si `docker info` échoue, démarrer Docker Desktop avant de poursuivre.

---

## 2. Démarrer l’environnement

Depuis la racine du projet :

```powershell
docker compose up -d
```

Cette commande démarre les services définis dans `docker-compose.yml`. Le démarrage de Hadoop peut prendre un peu de temps.

### Vérifier les conteneurs

```powershell
docker compose ps
```

Les services principaux attendus sont :

- `namenode` : métadonnées et point d’accès HDFS.
- `datanode1`, `datanode2`, `datanode3` : stockage des blocs HDFS.
- `resourcemanager` : gestion des ressources YARN.
- `nodemanager1`, `nodemanager2` : exécution des conteneurs YARN.
- `spark-client` : environnement de soumission des jobs Spark.
- `spark-history-server` : historique des applications Spark.

---

## 3. Vérifier Hadoop et YARN

### Vérifier les DataNodes

```powershell
docker compose exec namenode /opt/hadoop/bin/hdfs dfsadmin -report
```

Le résultat doit notamment indiquer `Live datanodes (3)`.

### Vérifier les NodeManagers

```powershell
docker compose exec resourcemanager /opt/hadoop/bin/yarn node -list -all
```

Le résultat attendu est `Total Nodes: 2`, avec `nodemanager1` et `nodemanager2` à l’état `RUNNING`.

### Interfaces web

| Interface | Adresse |
| --- | --- |
| HDFS NameNode | http://localhost:9870 |
| YARN ResourceManager | http://localhost:8088 |
| Spark History Server | http://localhost:18080 |

---

## 4. Vérifier les données dans HDFS

Les fichiers sources bruts sont conservés dans `/data/bronze`. Pour afficher leur répartition :

```powershell
docker compose exec namenode /opt/hadoop/bin/hdfs dfs -count /data/bronze
docker compose exec namenode /opt/hadoop/bin/hdfs dfs -ls -R /data/bronze
```

Le jeu J1 importé contient **126 fichiers** dans cinq catégories : commandes, clients, produits, logs_web et capteurs. Le contrôle d’intégrité HDFS peut être relancé avec :

```powershell
docker compose exec namenode /opt/hadoop/bin/hdfs fsck /data/bronze -files -blocks -locations
```

Lors du contrôle initial, HDFS a indiqué `HEALTHY`, 3 DataNodes, 126 blocs validés, une réplication moyenne de 3 et aucun bloc manquant ou corrompu.

---

## 5. Vérifier la configuration Spark

Le client Spark utilise la configuration montée dans le conteneur. Le NameNode écoute sur le port RPC **8020** : la configuration doit donc pointer vers `hdfs://namenode:8020`.

```powershell
docker compose exec spark-client ls -l /opt/project/conf/app.json
docker compose exec spark-client python3 -m py_compile /opt/project/src/main.py
```

La deuxième commande vérifie la syntaxe Python. Si elle ne produit aucun message, le fichier est syntaxiquement valide. Cela ne garantit pas encore que le traitement fonctionnera à l’exécution.

---

## 6. Lancer le traitement Spark sur YARN

La soumission doit se faire avec le master YARN. Depuis PowerShell :

```powershell
docker compose exec spark-client bash -c '/opt/spark/bin/spark-submit --master yarn --deploy-mode client /opt/project/src/main.py'
```

Pendant l’exécution, repérer dans les logs :

- Un identifiant d’application de la forme `application_…`.
- L’état `RUNNING` dans les rapports YARN.
- L’enregistrement d’exécuteurs sur `nodemanager1` et `nodemanager2`.
- Les messages de fin d’écriture Parquet et, à la fin, `exitCode 0`.

Un avertissement `NativeCodeLoader` ou l’absence de `resource-types.xml` n’a pas empêché les exécutions déjà validées. En revanche, une exception Python, Spark ou HDFS doit être examinée.

---

## 7. Contrôler le résultat Parquet

Pour l’ingestion des commandes, le répertoire de sortie est :

```
/data/bronze_parquet/commandes
```

Afficher les fichiers créés :

```powershell
docker compose exec namenode /opt/hadoop/bin/hdfs dfs -ls -R /data/bronze_parquet/commandes
```

Une exécution validée a produit le dossier partitionné `ingestion_date=2026-12-06`, deux fichiers `part-….snappy.parquet` et un fichier `_SUCCESS`. La présence de `_SUCCESS` indique que l’écriture Spark s’est achevée correctement.

Pour consulter l’historique des applications, ouvrir le Spark History Server à l’adresse http://localhost:18080.

---

## 8. Arrêter l’environnement

```powershell
docker compose down
```

Cette commande arrête et supprime les conteneurs et le réseau du projet, mais conserve normalement les volumes nommés. Pour supprimer également les volumes et donc les données persistées dans ces volumes, il faudrait utiliser une commande destructive :

```powershell
docker compose down -v
```

> ⚠️ **Attention** : ne pas utiliser `docker compose down -v` sans vouloir effacer les volumes persistants du cluster, notamment les données HDFS.

---

## 9. Repères d’architecture

| Zone HDFS | Rôle |
| --- | --- |
| `/data/bronze` | Fichiers sources bruts, conservés sans modification. |
| `/data/bronze_parquet` | Données structurées au format Parquet, partitionnées par date d’ingestion. |
| `/data/silver` | Zone prévue pour les données nettoyées, contrôlées et dédupliquées. |
| `/data/gold` | Zone prévue pour les tables et indicateurs métier. |
| `/data/rejects` | Zone prévue pour les enregistrements rejetés et leurs motifs. |

> **Règle importante** : Bronze ne doit pas effectuer de nettoyage ni de déduplication. Les valeurs d’origine et les doublons doivent rester disponibles ; les contrôles qualité, conversions et déduplications relèvent de Silver.

---

## 10. Pannes fréquentes : premiers contrôles

| Symptôme | Contrôle conseillé |
| --- | --- |
| Un service est arrêté | `docker compose ps` puis `docker compose logs --tail=100 NOM_DU_SERVICE` |
| Spark ne trouve pas HDFS | Vérifier `fs.defaultFS` / `spark.hadoop.fs.defaultFS` : `hdfs://namenode:8020`. |
| Erreur de permission HDFS | Contrôler les droits du répertoire cible avec `hdfs dfs -ls -d CHEMIN`. |
| Aucun NodeManager disponible | Contrôler `yarn node -list -all` et les logs `nodemanager1` / `nodemanager2`. |
| Erreur Python | Lancer `python3 -m py_compile /opt/project/src/main.py` dans `spark-client`. |
| Échec d’un job | Lire la première exception complète dans les logs et consulter YARN / Spark History. |

> **Périmètre actuel** : ce guide décrit le démarrage du cluster et le traitement d’ingestion des commandes déjà testé. Les traitements complets Silver, Gold, capteurs, logs web, streaming, tests et indicateurs métier restent à développer ou à valider selon l’avancement du projet.
