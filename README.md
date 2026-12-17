# FraudPulse - Real-Time Fraud Detection Pipeline

Pipeline de detection de transactions suspectes en temps reel construit avec **Python**, **Apache Kafka (KRaft)**, **Spark Structured Streaming**, **PostgreSQL**, **Grafana** et **Docker Compose**.

> **Note importante** : Les transactions generees sont 100 % synthetiques et les regles de score sont purement pedagogiques. Ce projet est une demonstration d'ingenierie de donnees temps reel et ne constitue pas un systeme de production bancaire. Les identifiants PostgreSQL (`fraud` / `fraud`) sont reserves uniquement au demonstrateur local.

---

## Architecture

```mermaid
flowchart LR
  G["Python Producer (src/producer.py)"] -->|"JSON events (key: transaction_id)"| K["Kafka: transactions"]
  K --> S["Spark Structured Streaming (src/stream_processor.py)"]
  S -->|"Valid events + 60s event-time window + upsert"| P[("PostgreSQL: transactions")]
  S -->|"Malformed / invalid events"| R[("PostgreSQL: rejected_events")]
  S -->|"is_suspicious = true"| A["Kafka: fraud-alerts"]
  P --> D["SQL / Grafana (dashboards/fraudpulse-dashboard.json)"]
```

---

## Contrat de donnees (`transactions`)

| Champ | Type | Role |
|---|---|---|
| `transaction_id` | `string` (UUID) | Cle unique et cle de deduplication / upsert |
| `customer_id` | `string` | Identifiant client synthetique (`customer-001` a `customer-050`) |
| `device_id` | `string` | Identifiant appareil synthetique (`device-001` a `device-100`) |
| `event_time` | ISO 8601 UTC | Horodatage evenementiel UTC pour fenetrage et watermark |
| `amount` | `double` | Montant de la transaction (`>= 0`) |
| `currency` | `string` | Devise (`EUR`) |
| `channel` | `string` | Canal autorise : `web`, `mobile` ou `store` |
| `merchant_id` | `string` | Commercant (`watchlist-merchant` inclus dans la liste de surveillance) |
| `country` / `usual_country` | `string` | Pays observe et pays habituel (`FR`, `US`, `GB`, `DE`, `ES`) |

---

## Règles de detection explicables

| Signal | Condition | Points | Raison (`risk_reasons`) |
|---|---|---:|---|
| Montant eleve | `amount > 2000` | +40 | `high_amount` |
| Pays inhabituel | `country != usual_country` | +30 | `unusual_country` |
| Frequence elevee | `>= 4` transactions du client sur fenetre glissante de 60s (`event_time`) | +20 | `high_frequency` |
| Commercant surveille | `merchant_id == "watchlist-merchant"` | +30 | `watchlist_merchant` |
| **Seuil d'alerte** | `risk_score >= 50` | - | `is_suspicious = true` |

Les constantes et regles partagees sont centralisees dans `src/fraud_rules.py`.

---

## Demarrage rapide (Docker Compose)

Prerequis : **Docker Desktop** demarre.

```bash
# 1. Valider la configuration Compose
docker compose config

# 2. Construire et demarrer toute la stack
docker compose up --build -d

# 3. Verifier l'etat des services
docker compose ps

# 4. Suivre les logs de traitement Spark
docker compose logs -f spark
```

Services exposes localement :
* **Kafka** : `localhost:9092`
* **PostgreSQL** : `localhost:5432` (base `frauddb`, utilisateur `fraud`, mot de passe de demo `fraud`)
* **Grafana** : `http://localhost:3000` (importable avec `dashboards/fraudpulse-dashboard.json`)

---

## Exemples observes (Source, Base SQL, Alerte)

### 1. Evenement source (producteur)

```json
{
  "transaction_id": "ca7df435-76d3-4116-9ac5-a8c4d884da6d",
  "customer_id": "customer-002",
  "device_id": "device-048",
  "event_time": "2026-12-17T10:05:21.589417+00:00",
  "amount": 286.25,
  "currency": "EUR",
  "channel": "web",
  "merchant_id": "electronics-04",
  "country": "GB",
  "usual_country": "GB"
}
```

### 2. Requete SQL de controle dans PostgreSQL

```bash
docker compose exec postgres psql -U fraud -d frauddb -c "
SELECT transaction_id, device_id, amount, channel, risk_score, is_suspicious, risk_reasons
FROM transactions
ORDER BY event_time DESC
LIMIT 5;"
```

Exemple de resultat observe :

```text
            transaction_id            | device_id  | amount  | channel | risk_score | is_suspicious |         risk_reasons
--------------------------------------+------------+---------+---------+------------+---------------+-------------------------------
 605e4cc6-f925-42e9-83d2-065444f6b317 | device-036 | 5701.47 | web     |         70 | t             | {high_amount,unusual_country}
```

### 3. Alerte publiee dans Kafka (`fraud-alerts`)

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic fraud-alerts \
  --from-beginning --max-messages 3
```

```json
{
  "transaction_id": "4023578f-f0b4-4ff5-ac60-6b56d01d5089",
  "customer_id": "customer-008",
  "device_id": "device-074",
  "event_time": "2026-12-17T10:13:57.836Z",
  "amount": 44.23,
  "currency": "EUR",
  "channel": "mobile",
  "merchant_id": "watchlist-merchant",
  "country": "FR",
  "risk_score": 80,
  "is_suspicious": true,
  "risk_reasons": ["unusual_country", "high_frequency", "watchlist_merchant"]
}
```

### 4. Rejets & qualite des donnees

Les messages malformes (JSON invalide, horodatage invalide, `channel` hors contrat, montant negatif) ne font pas planter le flux : ils sont comptabilises dans les logs Spark (`[REJECTED]`) et enregistres dans la table `rejected_events`.

```bash
docker compose exec postgres psql -U fraud -d frauddb -c "
SELECT id, rejection_reason, kafka_offset, raw_value
FROM rejected_events
ORDER BY id DESC
LIMIT 5;"
```

---

## Choix d'architecture et resilience

* **Pourquoi Kafka ?** Decouple le producteur (~5 transactions/s par defaut via `TRANSACTION_RATE_PER_SECOND`) du moteur Spark et tamponne les pics ou redemarrages de consommateur sans perte d'evenements.
* **Latence et micro-batches** : Spark traite les evenements avec un trigger `processingTime="5 seconds"` (latence bout-en-bout observee de quelques secondes) et une politique de **watermark** de `2 minutes` (`withWatermark` + `dropDuplicatesWithinWatermark(["transaction_id"])`).
* **Fenêtre evenementielle de 60s** : le comptage de frequence s'appuie sur `event_time` (`rangeBetween(-60s, 0)`) combine a l'historique recent indexe dans PostgreSQL (`idx_transactions_customer_event_time`) afin de fonctionner de maniere coherente entre micro-batches consecutifs.
* **Livraison au moins une fois & idempotence** : les checkpoints Spark (`spark_checkpoint` sur `/tmp/spark-checkpoint`) permettent la reprise apres arret sans relecture complete, tandis que `INSERT ... ON CONFLICT (transaction_id) DO UPDATE` dans `src/db.py` garantit l'absence de doublons en cas de rejeu.

---

## Tests

Tests unitaires locaux (regles et cas de reference) :

```bash
source .venv/bin/activate
python -m unittest discover -s tests -v
```

Tests complets avec Spark 3.5.1 et PostgreSQL (via Docker Compose) :

```bash
docker compose run --rm \
  -e RUN_SPARK_TESTS=1 \
  -e RUN_DB_TESTS=1 \
  -e PYTHONPATH=/app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
  -v "$(pwd)/tests:/app/tests" \
  spark python3 -m unittest discover -s /app/tests -v
```

---

## Structure du projet

```text
src/
  producer.py          # Generateur de transactions synthetiques (Kafka)
  fraud_rules.py       # Seuils et regles explicables partagees
  db.py                # Schema PostgreSQL, fenetrage recent, upsert idempotent & rejets
  stream_processor.py  # Spark Structured Streaming (watermark, fenetre 60s, rejets, alertes)
sql/
  init.sql             # Initialisation des tables transactions / rejected_events et index
dashboards/
  fraudpulse-dashboard.json  # Dashboard Grafana de suivi temps reel
tests/
  test_pipeline.py     # Tests unitaires et d'integration Spark/PostgreSQL
docker-compose.yml
Dockerfile
requirements.txt
```

---

## Arret, nettoyage et depannage

```bash
# Arreter les conteneurs en conservant les volumes (donnees + checkpoints)
docker compose down

# Reinitialiser completement les donnees et repartir de zero
docker compose down -v
```

| Symptome | Verification rapide |
|---|---|
| `No module named kafka` | Activer `.venv` (`source .venv/bin/activate`) et verifier `requirements.txt` |
| `Connection refused` sur `9092` | Verifier que Docker Desktop est lance et que `docker compose ps` affiche `kafka` en `healthy` |
| `Topic introuvable` | Verifier `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092` |
| `Pas de nouvelle sortie Spark` | Verifier `docker compose logs -f producer` et `docker compose logs -f spark` |
| `Lignes dupliquees` | Verifier la cle primaire `transaction_id` et la fonction `upsert_transactions` dans `src/db.py` |
