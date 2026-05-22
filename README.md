
# 1. Configuration

##  1.1 Configuration AWS (S3 & IAM)

### Déclaration des variables
```powershell
$BUCKET_NAME = "<MY_BUCKET_NAME>"
$REGION = "eu-west-1"
$PROFILE = "<MY_PROFILE_USE>"
$ACCOUNT_ID = "<MY_ACCOUNT_ID>"

```

### Création du Bucket S3

```powershell
aws s3 mb s3://$BUCKET_NAME --region $REGION --profile $PROFILE

```

### Configuration des accès (Policies & Trust)

Créez un fichier local nommé `policy.json` pour définir les droits de lecture/écriture :

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Sid": "AirbyteReadWriteS3",
            "Effect": "Allow",
            "Action": [
                "s3:PutObject",
                "s3:GetObject",
                "s3:ListBucket",
                "s3:DeleteObject"
            ],
            "Resource": [
                "arn:aws:s3:::<MY_BUCKET_NAME>",
                "arn:aws:s3:::<MY_BUCKET_NAME>/*"
            ]
        }
    ]
}

```

Créez un fichier `trust.json` pour autoriser l'assomption de rôle :

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "AWS": "arn:aws:iam::<MY_ACCOUNT>:root"
      },
      "Action": "sts:AssumeRole"
    }
  ]
}

```

### Application des droits et création des rôles

```powershell
# Appliquer la policy au bucket
aws s3api put-bucket-policy --bucket $BUCKET_NAME --policy file://policy.json --profile $PROFILE

# Créer le rôle sur AWS
aws iam create-role --role-name DemoS3ExecutionRole --assume-role-policy-document file://trust.json --profile $PROFILE

# Attacher la policy au rôle
aws iam attach-role-policy --role-name DemoS3ExecutionRole --policy-arn "arn:aws:iam::${ACCOUNT_ID}:policy/S3AccessPolicy" --profile $PROFILE

```

### Création de l'utilisateur Airflow et génération des clés

```powershell
# 1. Créer l'utilisateur IAM
aws iam create-user --user-name airflow-user --profile $PROFILE

# 2. Attacher la politique de droits S3
aws iam attach-user-policy --user-name airflow-user --policy-arn "arn:aws:iam::${ACCOUNT_ID}:policy/S3AccessPolicy" --profile $PROFILE

# 3. Générer les clés magiques sans Session Token
aws iam create-access-key --user-name airflow-user --profile $PROFILE

```

>  **Note :** Conservez précieusement l'`AccessKeyId` et la `SecretAccessKey` renvoyées par cette dernière commande. Vous devrez les configurer dans Airflow (Connexion `aws_default`).

---

##  1.2 Base de données locale (PostgreSQL)

Lancement du conteneur Docker pour héberger la base de données :

```powershell
docker run --name db_demo `
  -e POSTGRES_USER=moi `
  -e POSTGRES_PASSWORD=pwd `
  -e POSTGRES_DB=db_demo `
  -p 5432:5432 `
  -d postgres:15

```

---

##  1.3 Configuration d'Airflow

### Dépendances Python (`requirements.txt`)

Ajoutez les paquets suivants à votre environnement Airflow pour permettre l'exécution du DAG :

```text
pandas
apache-airflow-providers-amazon
apache-airflow-providers-postgres

```

### Connexion PostgreSQL (UI Airflow)

Dans l'interface d'administration d'Airflow (**Admin** > **Connections**), créez une nouvelle connexion :

* **Connection Id** : `connexion_postgres`
* **Connection Type** : `Postgres`
* **Host** : `host.docker.internal` (ou l'IP de votre machine)
* **Database** : `db_demo`
* **User** : `moi`
* **Password** : `pwd`
* **Port** : `5432`

---

# 2. Architecture des Données (Modèle Médaillon : Bronze & Gold)

Le pipeline repose sur les principes d'une architecture de données structurée en couches (inspirée du modèle Médaillon), garantissant la traçabilité et la qualité de la donnée.

### Couche S3 Bronze (Données Brutes / Raw)
* **Rôle :** Zone d'atterrissage (Landing zone).
* **Fonctionnement :** Les données extraites des API (Météo et Vélib) sont immédiatement sauvegardées au format JSON d'origine, sans altération.
* **Avantage :** Cette couche sert de sauvegarde historique permanente. En cas d'anomalie ou de modification des règles métier dans les étapes ultérieures, il est possible de rejouer l'ensemble du processus de transformation à partir de cette donnée source sans solliciter à nouveau les API externes.

### Couche S3 Gold (Données Qualifiées / Business)
* **Rôle :** Zone de consommation.
* **Fonctionnement :** Les scripts Pandas nettoient, filtrent et typent les données brutes de la couche Bronze afin de générer un fichier CSV parfaitement structuré. C'est ici que s'effectuent le renommage des colonnes, la suppression des données superflues et la conversion des formats complexes (comme la transformation des timestamps Unix Vélib en dates lisibles).
* **Avantage :** Les données sont prêtes à être exploitées directement par des outils décisionnels, des analystes ou à être chargées dans des bases de données relationnelles.

---

#  3. Processus d'Ingestion PostgreSQL

L'intégration des données finalisées de la couche Gold vers PostgreSQL s'effectue en deux étapes distinctes et complémentaires pour sécuriser les flux de données.

### 🔧 La tâche `create_table_task` (Préparation)
* **Objectif :** Garantir l'existence de la structure d'accueil.
* **Mécanisme :** Exécution d'une instruction SQL `CREATE TABLE IF NOT EXISTS`. 
* **Importance :** Cette étape définit explicitement le schéma cible (noms des colonnes, types de données comme `FLOAT`, `INTEGER`, `TIMESTAMP` ou `VARCHAR`) et configure les clés primaires auto-incrémentées (`SERIAL PRIMARY KEY`). Elle évite tout plantage lié à une absence de table lors de la phase d'insertion.

### 🚀 La tâche `load_to_postgres_task` (Chargement Massif)
* **Objectif :** Insérer efficacement de gros volumes de données.
* **Mécanisme :** Utilisation d'un opérateur personnalisé exécutant la commande native PostgreSQL `COPY ... FROM STDIN WITH CSV HEADER`.
* **Importance :** Contrairement à l'utilisation répétée de requêtes `INSERT INTO` ligne par ligne (qui génère un coût réseau et de transaction élevé), la commande `COPY` diffuse le contenu du fichier CSV Gold en un seul bloc dans la base de données. C'est la méthode recommandée en ingénierie des données pour optimiser les performances de chargement.

---

# 4. Orchestration : TaskGroup et Exécution Parallèle

Pour optimiser les ressources de calcul et la lisibilité visuelle, le flux d'orchestration d'Airflow exploite des structures avancées.

### Le mécanisme `TaskGroup`
* **Rôle :** Modularisation et isolation logique des flux.
* **Fonctionnement :** Permet de regrouper visuellement des blocs de tâches connexes au sein de l'interface graphique d'Airflow sous forme de conteneurs dépliables (`pipeline_meteo_api` et `pipeline_velib_api`). 
* **Impact technique :** L'utilisation d'un `TaskGroup` modifie l'espace de nommage des tâches en ajoutant un préfixe à leur identifiant unique (ex: `pipeline_meteo_api.transform_weather_task`). Cette modification doit être prise en compte lors des échanges de données via les mécanismes XCom.

### L'Exécution Parallèle
* **Rôle :** Optimisation du temps d'exécution (Performance).
* **Fonctionnement :** En définissant la dépendance globale `start >> [groupe_meteo, groupe_velib] >> end`, le pipeline indique à l'ordonnanceur d'Airflow que les flux Météo et Vélib sont totalement indépendants.
* **Avantage :** Airflow distribue simultanément les tâches de chaque groupe sur les workers disponibles. Si une branche subit un ralentissement ou un échec, la seconde branche continue de s'exécuter de manière autonome, maximisant ainsi l'efficacité globale de l'infrastructure d'orchestration.

<img width="1291" height="421" alt="image" src="https://github.com/user-attachments/assets/92f328c0-e66e-4e70-885b-afb0dca03047" />



##  5. Nettoyage

Une fois vos expérimentations terminées, n'oubliez pas de supprimer le bucket S3 pour éviter des frais indésirables :

```powershell
# Vider le bucket
aws s3 rm s3://$BUCKET_NAME --recursive --profile $PROFILE

# Supprimer le bucket
aws s3 rb s3://$BUCKET_NAME --profile $PROFILE

```


Tu n'as plus qu'à télécharger ce fichier et à le placer à la racine de ton projet Git !

```
