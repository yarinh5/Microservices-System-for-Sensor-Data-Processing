Microservices System for Sensor Data Processing
==============================================

Overview
--------
מערכת דמו בסגנון Microservices לקליטת נתוני חיישנים (טמפ', מהירות, מיקום), עיבוד בזמן-כמעט-אמת (פילטרים/חישובים/התראות), ושמירה/תצוגה ב-Web UI.

- Service 1 – Ingest (REST) – `services/ingest-service`
  - קליטת נתונים ב-POST ודחיפה ל-Redis Streams (`sensor:ingest`)
- Service 2 – Processing – `services/processing-service`
  - צריכה מ-Redis Streams, חישוב ממוצע נע, זיהוי התראות, פרסום `sensor:processed` ו-`sensor:alerts`
- Service 3 – Storage + Web UI – `services/storage-ui-service`
  - צריכה מ-Redis Streams, שמירה ל-PostgreSQL, API לתצוגה ו-UI סטטי (Tailwind)

Infrastructure
--------------
- Redis (תור/Stream)
- PostgreSQL (שמירת נתונים)
- Docker Compose להרצה מקומית

Quick Start
-----------
1) הרצה:

```bash
docker compose up -d --build
```

2) בדיקות מהירות:

- בריאות:
  - Ingest: `http://localhost:3001/health`
  - UI/Storage: `http://localhost:3003/api/health`
- UI: `http://localhost:3003`

3) שליחת נתון ידני (curl):

```bash
curl -X POST http://localhost:3001/api/readings \
  -H "Content-Type: application/json" \
  -d '{
    "sensorId":"sensor-1",
    "temperature": 28.5,
    "speed": 65.2,
    "location": {"lat": 32.07, "lng": 34.79},
    "timestamp": "2025-01-01T10:00:00.000Z"
  }'
```

4) יצירת דאטה דמה (Bulk):

```bash
curl -X POST http://localhost:3001/api/generate \
  -H "Content-Type: application/json" \
  -d '{"sensors": 5, "count": 200}'
```

אחרי כמה שניות, פתחו את ה-UI: `http://localhost:3003` כדי לראות נתונים והתראות.

Architecture Notes
------------------
- פרוטוקול בין-שירותי: Redis Streams
  - ingest → `sensor:ingest`
  - processing → `sensor:processed`, `sensor:alerts`
- עיבוד:
  - ממוצע נע לטמפ' (חלון 5)
  - התראות: טמפ' גבוהה, מהירות גבוהה, חריגת גדר (GeoFence), קפיצה חדה של טמפ'
- שמירה:
  - טבלאות `readings`, `alerts` ב-Postgres
  - API: `/api/readings`, `/api/alerts`, `/api/stats`

Troubleshooting
---------------
- ודאו ש-Docker מותקן ופעיל.
- אם Postgres לא עלה בזמן: `docker compose ps` ונסו `docker compose up -d postgres`.
- ריסט ל-Redis Streams (איפוס): ניתן למחוק מפתחות ב-redis-cli (זהירות!).
- לוגים:
  ```bash
  docker compose logs -f ingest-service
  docker compose logs -f processing-service
  docker compose logs -f storage-ui-service
  ```

Tech
----
- Node.js 18 (Express, ioredis, pg)
- Redis 7 (Streams + Groups)
- Postgres 16
- Tailwind CSS (CDN) ל-UI קליל עם סגנון נקי


