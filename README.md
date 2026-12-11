# Real-Time Transaction Fraud Detection System

Production-style reference implementation inspired by enterprise systems such as **Sift** and **Stripe Radar**.

**Stack:** Python · Kafka (Redpanda) · FastAPI · XGBoost · MLflow · SHAP

---

## What it does

1. **Streams** transactions through a message queue (Kafka) or an in-process simulator.
2. **Scores** each transaction with a trained XGBoost model for fraud probability.
3. **Decides** `APPROVE` / `REVIEW` / `BLOCK` based on calibrated thresholds.
4. **Explains** every score with SHAP (which features drove the risk up or down).
5. **Raises alerts** for high-risk transactions (log + optional webhook).
6. **Tracks** experiments and models with MLflow.

---

## Architecture

```
┌─────────────────┐     transactions.raw      ┌──────────────────┐
│  Producer /     │ ─────────────────────────►│  Stream Scorer   │
│  Payment API    │                           │  (consumer)      │
└─────────────────┘                           └────────┬─────────┘
                                                       │
                       ┌───────────────────────────────┼───────────────────────────────┐
                       │                               │                               │
                       ▼                               ▼                               ▼
              ┌────────────────┐            ┌────────────────┐              ┌────────────────┐
              │  FastAPI       │            │  scored topic  │              │  alerts topic  │
              │  /score        │            │  + decisions   │              │  + webhook     │
              │  + SHAP        │            └────────────────┘              └────────────────┘
              └───────┬────────┘
                      │
                      ▼
              ┌────────────────┐
              │  XGBoost model │◄──── MLflow registry / local artifacts
              │  + TreeExplainer│
              └────────────────┘
```

**Features used (17):** amount, hour, day-of-week, weekend flag, distance from home / last txn, velocity (1h & 24h counts), amount vs personal average, foreign/online flags, merchant risk, device trust, IP risk, card age, failed auth attempts.

---

## Quick start (no Kafka required)

```bash
cd fraud-detection-system
python -m venv .venv && source .venv/bin/activate   # or Windows equivalent
pip install -r requirements.txt

# One command: generate data → train → stream & alert for 15s
python run_demo.py --duration 15 --tps 6
```

Then start the scoring API:

```bash
uvicorn api.main:app --reload --port 8000
# Open http://localhost:8000/docs
```

Example request:

```bash
curl -X POST http://localhost:8000/score \
  -H "Content-Type: application/json" \
  -d '{
    "transaction_id": "txn_demo_001",
    "user_id": "user_00042",
    "amount": 1899.50,
    "is_foreign": true,
    "is_online": true,
    "distance_from_home_km": 4200,
    "distance_from_last_txn_km": 3800,
    "txn_count_1h": 9,
    "txn_count_24h": 22,
    "avg_amount_24h": 85.0,
    "device_trust_score": 0.15,
    "ip_risk_score": 0.88,
    "merchant_risk_score": 0.75,
    "card_age_days": 12,
    "failed_attempts_24h": 4
  }'
```

Response includes `fraud_probability`, `decision`, `risk_level`, and `top_features` with SHAP values and directions.

---

## Step-by-step

### 1. Generate data

```bash
python -m data.generate_synthetic_data --n 50000 --fraud-rate 0.015 --out data/transactions.csv
```

### 2. Train & register

```bash
python -m ml.train_model --data data/transactions.csv --model-dir models
# Artifacts: models/fraud_model.joblib, models/shap_explainer.joblib, models/model_meta.json
# MLflow runs stored under ./mlruns (or a tracking server if MLFLOW_TRACKING_URI is set)
```

### 3. Score via API

```bash
uvicorn api.main:app --host 0.0.0.0 --port 8000
```

### 4. Streaming modes

**Simulation (default – no infra):**

```bash
python -m streaming.consumer --mode sim --duration 30 --tps 5
```

**Kafka / Redpanda:**

```bash
docker compose up -d          # starts Redpanda on localhost:19092 + Redis + MLflow
# set in .env: SIMULATION_MODE=false  and  KAFKA_BOOTSTRAP_SERVERS=localhost:19092
python -m streaming.producer --duration 60 --tps 10
python -m streaming.consumer --mode kafka
```

---

## Project layout

```
fraud-detection-system/
├── api/
│   ├── main.py          # FastAPI app (/score, /score/batch, /health)
│   ├── schemas.py       # Pydantic models
│   └── scoring.py       # Model + SHAP loading & inference
├── ml/
│   ├── features.py      # Shared feature engineering (training = serving)
│   └── train_model.py   # XGBoost + SMOTE + MLflow + SHAP
├── streaming/
│   ├── producer.py      # Synthetic / replay publisher
│   └── consumer.py      # Score + decide + alert
├── alerts/
│   └── alerter.py       # Log + webhook + in-memory history
├── data/
│   └── generate_synthetic_data.py
├── config/
│   └── settings.py      # Pydantic settings (env-driven)
├── models/              # Persisted model & explainer (created on train)
├── docker-compose.yml   # Redpanda + Redis + MLflow
├── run_demo.py          # End-to-end demo entrypoint
└── requirements.txt
```

---

## Design notes

| Concern | Approach |
|--------|----------|
| Training / serving skew | Single `ml/features.py` used by both trainer and online scorer |
| Class imbalance | SMOTE on train + `scale_pos_weight` in XGBoost |
| Threshold | Precision-constrained search on PR curve (default target precision ≥ 0.75) |
| Explainability | SHAP `TreeExplainer` – top-k features with direction (increases/decreases risk) |
| Latency | Tree model + TreeExplainer typically < 5–15 ms per transaction on CPU |
| Model governance | MLflow experiment tracking + local artifact registry; easy to promote via Model Registry |
| Alerting | Kafka alerts topic + optional webhook; in-memory ring buffer for demo |
| Fallback | `SIMULATION_MODE=true` runs the full pipeline without Kafka |

---

## Extending toward production

- **Feature store** – replace the simple `user_state` dict with Redis / Feast for real velocity & profile features.
- **Champion/challenger** – load model by MLflow stage alias and A/B score in the consumer.
- **Feedback loop** – write confirmed fraud / false-positive labels back and retrain on a schedule.
- **Rules layer** – combine model score with hard rules (velocity limits, geo-block lists) before final decision.
- **3DS / step-up** – map `REVIEW` to authentication challenges instead of pure block.
- **Monitoring** – export Prometheus metrics (score latency, fraud rate, drift on feature distributions).

---

## License

MIT – for educational and reference use. Not a substitute for a regulated fraud platform.
```