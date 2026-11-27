# AntonTutorPlus — Розподілена мікросервісна платформа для управління навчальним процесом

## 1. Vision (Опис системи та її призначення)

**AntonTutorPlus** — це відмовостійка розподілена платформа на базі мікросервісної архітектури для організації навчання з математики (підготовка до іспитів **GCSE** та **A-Level**).

Система дозволяє репетитору та учням працювати в єдиному просторі:
- реєструватися та проходити автентифікацію з розподіленим збереженням сесій;
- призначати домашні завдання з математики (*Quadratic Equations*, *Trigonometry*, *Integration* тощо) із цільовим балом (`target_score`) та дедлайном (`deadline`);
- переглядати список завдань, відправляти рішення та оцінювати роботи за життєвим циклом `assigned` -> `submitted` -> `graded`;
- асинхронно фіксувати всі навчальні події в журналі активності та формувати агреговану аналітику прогресу учня (Event Sourcing + CQRS).

Архітектура спроєктована для демонстрації ключових патернів розподілених систем:
1. **Балансування навантаження (Round-Robin) та відмовостійкість інстансів** за рахунок дублювання `auth-service` (`auth-service-1`, `auth-service-2`) і виносу сесій у розподілене in-memory сховище **Redis**.
2. **NoSQL-реплікація з кворумом та автоматичним переходом у режим Read-Only** на базі 3-нодового **MongoDB Replica Set (`rs0`)** (`readPreference=primaryPreferred`, `w="majority"`).
3. **Асинхронна взаємодія через брокер повідомлень RabbitMQ** з подієвим журналом та CQRS-проєкцією статистики в `activity-service`.

---

## 2. Use Cases / Product Backlog

| ID | Актор | Сценарій використання (Use Case) | Передумови | Очікуваний результат |
|---|---|---|---|---|
| **UC-01** | Учень / Репетитор | Реєстрація в системі (`POST /auth/register`) | Унікальний `username`, пароль (>= 6 символів), роль (`tutor` або `student`) | Користувач зберігається в PostgreSQL (`auth-db`) із `bcrypt`-хешем пароля (`201 Created`). |
| **UC-02** | Учень / Репетитор | Вхід у систему (`POST /auth/login`) | Користувач зареєстрований у системі | Генерується UUID-токен, сесія записується в **Redis**, повертається `access_token` та `handled_by` (`200 OK`). |
| **UC-03** | Учень / Репетитор | Перевірка активної сесії при відмові інстансу (`GET /auth/me`) | Валідний Bearer-токен; `auth-service-1` зупинено | API Gateway прозоро перенаправляє запит на `auth-service-2`, сесія читається з Redis (`200 OK`). |
| **UC-04** | Учень / Репетитор | Вихід із системи (`POST /auth/logout`) | Валідний Bearer-токен | Токен фізично видаляється з Redis (`DEL`); наступні запити з цим токеном отримують `401 Unauthorized`. |
| **UC-05** | Репетитор | Створення домашнього завдання (`POST /assignments`) | Кворум MongoDB `rs0` активний (>= 2 з 3 нод) | Завдання зберігається з `w="majority"` (`201 Created`), у RabbitMQ публікується подія `AssignmentCreated`. |
| **UC-06** | Учень / Репетитор | Перегляд завдань при втраті кворуму MongoDB (`GET /assignments`) | 2 з 3 нод MongoDB зупинено (`mongo2`, `mongo3`) | Читання працює з ноди `mongo1`, що залишилася (`readPreference=primaryPreferred`, `200 OK`), запис повертає `503 Service Unavailable`. |
| **UC-07** | Учень | Здача рішення завдання (`PATCH /assignments/{id}/submit`) | Завдання існує в статусі `assigned`, кворум MongoDB активний | Статус змінюється на `submitted` (`200 OK`), у RabbitMQ публікується подія `AssignmentSubmitted`. |
| **UC-08** | Репетитор | Оцінювання зданої роботи (`PATCH /assignments/{id}/grade`) | Завдання існує в статусі `submitted` | Статус змінюється на `graded`, фіксується `achieved_score`, у RabbitMQ публікується `AssignmentGraded`. |
| **UC-09** | Репетитор / Учень | Перегляд журналу активності та статистики (`GET /activity/{student_id}`) | Консюмер `activity-service` обробив події з RabbitMQ | Повертається історія подій та розрахований відсоток виконання (`completion_rate`) і середній бал (`200 OK`). |

---

## 3. Архітектура системи

```mermaid
flowchart TB
    Client["Client (curl / PowerShell / Browser)"]

    subgraph GatewayLayer["API Gateway (:8000)"]
        NGINX["Nginx Reverse Proxy\nRound-Robin + Auto Failover"]
    end

    subgraph AuthCluster["Auth Service (2 Replicas)"]
        AUTH1["auth-service-1 (:8001)\nAPI -> Service -> Repository"]
        AUTH2["auth-service-2 (:8001)\nAPI -> Service -> Repository"]
        AUTHDB[("PostgreSQL\nauth-db")]
        REDIS[("Redis\nDistributed Sessions")]
    end

    subgraph AssignmentsCluster["Assignments Service"]
        ASSIGN["assignments-service (:8002)\nAPI -> Service -> Repository"]
        subgraph MongoRS["MongoDB Replica Set (rs0)"]
            M1[("mongo1\nPRIMARY / priority 2")]
            M2[("mongo2\nSECONDARY")]
            M3[("mongo3\nSECONDARY")]
            M1 <--> M2
            M1 <--> M3
            M2 <--> M3
        end
    end

    subgraph Messaging["Message Broker"]
        RMQ["RabbitMQ\nExchange: antontutorplus.events\nQueue: assignment_events\nUI: :15672"]
    end

    subgraph ActivityCluster["Activity & Analytics Service"]
        ACT["activity-service (:8003)\nAPI -> Service -> Repository\n+ Async RabbitMQ Consumer"]
        ACTDB[("PostgreSQL\nactivity-db\n(Event Log + CQRS Projection)")]
    end

    Client -->|HTTP :8000| NGINX
    NGINX -->|/auth/* Round-Robin| AUTH1
    NGINX -->|/auth/* Round-Robin| AUTH2
    NGINX -->|/assignments/*| ASSIGN
    NGINX -->|/activity/*| ACT

    AUTH1 --> AUTHDB
    AUTH2 --> AUTHDB
    AUTH1 --> REDIS
    AUTH2 --> REDIS

    ASSIGN -->|w=majority / primaryPreferred| M1
    ASSIGN -.->|Read-Only Fallback| M1
    ASSIGN -.->|Token Validation| REDIS
    ASSIGN -->|Publish Events| RMQ

    RMQ -->|Consume Events| ACT
    ACT --> ACTDB
```

### Трьохрівнева структура всередині кожного мікросервісу

Кожен мікросервіс (`services/auth-service`, `services/assignments-service`, `services/activity-service`) має чіткий поділ на шари:
- `app/api/` — Web/REST шар (FastAPI роутери, Pydantic v2 схеми запитів/відповідей, DI).
- `app/services/` — Service + Domain шар (бізнес-логіка, правила переходів статусів, розрахунок CQRS-прогресу).
- `app/repositories/` — Persistence шар (ізольована робота з PostgreSQL, Redis, MongoDB, RabbitMQ).
- `app/core/` — конфігурація та клієнти підключення до інфраструктури.

---

## 4. Запуск системи однією командою

### Передумови
- Docker та Docker Compose v2 (`docker compose`).

### Старт усіх контейнерів
```bash
docker compose up --build -d
```

Перевірка статусу всіх сервісів та healthchecks:
```bash
docker compose ps
```

### Доступні точки входу
- **API Gateway:** `http://localhost:8000`
  - `GET /health`
  - `POST /auth/register`, `POST /auth/login`, `GET /auth/me`, `POST /auth/logout`
  - `POST /assignments`, `GET /assignments`, `GET /assignments/{id}`, `PATCH /assignments/{id}/submit`, `PATCH /assignments/{id}/grade`
  - `GET /activity/{student_id}`
- **RabbitMQ Management UI:** `http://localhost:15672` (логін: `tutor`, пароль: `tutorpass`)

### Швидка автоматична перевірка E2E
```bash
python scripts/test_e2e_scenarios.py
```

---

## 5. Покрокова демонстрація всіх 3 сценаріїв відмовостійкості на захисті

### Сценарій 1: Відмовостійкість `auth-service` + розподілені сесії в Redis + `logout`

#### Варіант A — PowerShell (Windows)
```powershell
# 1. Реєстрація репетитора
Invoke-RestMethod -Method Post -Uri http://localhost:8000/auth/register `
  -ContentType "application/json" `
  -Body '{"username":"anton_tutor","password":"password123","role":"tutor"}'

# 2. Вхід у систему та збереження токена
$login = Invoke-RestMethod -Method Post -Uri http://localhost:8000/auth/login `
  -ContentType "application/json" `
  -Body '{"username":"anton_tutor","password":"password123"}'
$TOKEN = $login.access_token
$login

# 3. Перевірка Round-Robin (виконайте двічі — побачите auth-service-1 та auth-service-2 у полі handled_by)
Invoke-RestMethod -Uri http://localhost:8000/auth/me -Headers @{ Authorization = "Bearer $TOKEN" }
Invoke-RestMethod -Uri http://localhost:8000/auth/me -Headers @{ Authorization = "Bearer $TOKEN" }

# 4. Зупиняємо перший інстанс auth-service
docker stop auth-service-1

# 5. Запит /auth/me продовжує працювати без повторного логіну — відповідає auth-service-2!
Invoke-RestMethod -Uri http://localhost:8000/auth/me -Headers @{ Authorization = "Bearer $TOKEN" }

# 6. Виконуємо logout — токен фізично видаляється з Redis
Invoke-RestMethod -Method Post -Uri http://localhost:8000/auth/logout -Headers @{ Authorization = "Bearer $TOKEN" }

# 7. Повторний запит із тим самим токеном повертає 401 Unauthorized
Invoke-RestMethod -Uri http://localhost:8000/auth/me -Headers @{ Authorization = "Bearer $TOKEN" }

# 8. Відновлюємо інстанс після демонстрації
docker start auth-service-1
```

#### Варіант B — Bash / `curl`
```bash
curl -s -X POST http://localhost:8000/auth/register \
  -H "Content-Type: application/json" \
  -d '{"username":"anton_tutor","password":"password123","role":"tutor"}'

TOKEN=$(curl -s -X POST http://localhost:8000/auth/login \
  -H "Content-Type: application/json" \
  -d '{"username":"anton_tutor","password":"password123"}' | python3 -c "import sys,json; print(json.load(sys.stdin)['access_token'])")

# Round-Robin (2 запити поспіль)
curl -s http://localhost:8000/auth/me -H "Authorization: Bearer $TOKEN"
curl -s http://localhost:8000/auth/me -H "Authorization: Bearer $TOKEN"

# Імітація падіння першої репліки
docker stop auth-service-1

# Сесія зберігається завдяки Redis, відповідає auth-service-2
curl -s http://localhost:8000/auth/me -H "Authorization: Bearer $TOKEN"

# Logout видаляє токен з Redis
curl -s -X POST http://localhost:8000/auth/logout -H "Authorization: Bearer $TOKEN"

# Очікуємо 401 Unauthorized
curl -i http://localhost:8000/auth/me -H "Authorization: Bearer $TOKEN"

# Відновлення
docker start auth-service-1
```

---

### Сценарій 2: MongoDB Replica Set (3 ноди) — втрата кворуму та режим Read-Only

#### Варіант A — PowerShell (Windows)
```powershell
# 1. Створюємо домашнє завдання (кворум 3/3 активний -> 201 Created)
$assignment = Invoke-RestMethod -Method Post -Uri http://localhost:8000/assignments `
  -ContentType "application/json" `
  -Body '{"student_id":"student_oleg","topic":"Quadratic Equations","description":"GCSE Higher Paper 2","target_score":85,"deadline":"2026-12-20T18:00:00Z"}'
$ASSIGNMENT_ID = $assignment.id
$assignment

# 2. Зупиняємо 2 з 3 нод MongoDB (втрата кворуму: залишається лише mongo1)
docker stop mongo2 mongo3

# Зачекайте ~5-10 секунд, поки mongo1 перейде зі статусу PRIMARY у SECONDARY
Start-Sleep -Seconds 8

# 3. Читання ПРОДОВЖУЄ ПРАЦЮВАТИ з ноди mongo1 (200 OK, readPreference=primaryPreferred)
Invoke-RestMethod -Method Get -Uri http://localhost:8000/assignments

# 4. Спроба запису повертає HTTP 503 Service Unavailable (немає кворуму для w="majority")
try {
  Invoke-RestMethod -Method Post -Uri http://localhost:8000/assignments `
    -ContentType "application/json" `
    -Body '{"student_id":"student_oleg","topic":"Integration","description":"A-Level sheet","target_score":90,"deadline":"2026-12-25T18:00:00Z"}'
} catch {
  Write-Host "HTTP Status:" $_.Exception.Response.StatusCode.value__
}

# 5. Відновлюємо ноди MongoDB — кворум і запис повертаються автоматично
docker start mongo2 mongo3
```

#### Варіант B — Bash / `curl`
```bash
# 1. Створення завдання при активному кворумі (201 Created)
curl -i -X POST http://localhost:8000/assignments \
  -H "Content-Type: application/json" \
  -d '{"student_id":"student_oleg","topic":"Quadratic Equations","description":"GCSE Higher Paper 2","target_score":85,"deadline":"2026-12-20T18:00:00Z"}'

# 2. Втрата кворуму (зупиняємо 2 з 3 нод)
docker stop mongo2 mongo3
sleep 8

# 3. Читання працює (200 OK)
curl -i http://localhost:8000/assignments

# 4. Запис відхиляється з HTTP 503 Service Unavailable
curl -i -X POST http://localhost:8000/assignments \
  -H "Content-Type: application/json" \
  -d '{"student_id":"student_oleg","topic":"Integration","description":"A-Level sheet","target_score":90,"deadline":"2026-12-25T18:00:00Z"}'

# 5. Відновлення кворуму
docker start mongo2 mongo3
```

---

### Сценарій 3: Асинхронна черга RabbitMQ + журнал активності та CQRS-аналітика

#### Варіант A — PowerShell (Windows)
```powershell
# 1. Створюємо 2 завдання для учня student_maria
$a1 = Invoke-RestMethod -Method Post -Uri http://localhost:8000/assignments `
  -ContentType "application/json" `
  -Body '{"student_id":"student_maria","topic":"Trigonometry","description":"Sine & Cosine rules","target_score":88,"deadline":"2026-12-21T18:00:00Z"}'

$a2 = Invoke-RestMethod -Method Post -Uri http://localhost:8000/assignments `
  -ContentType "application/json" `
  -Body '{"student_id":"student_maria","topic":"Integration","description":"Definite integrals","target_score":92,"deadline":"2026-12-24T18:00:00Z"}'

# 2. Учень здає перше завдання (публікується AssignmentSubmitted у RabbitMQ)
Invoke-RestMethod -Method Patch -Uri "http://localhost:8000/assignments/$($a1.id)/submit" `
  -ContentType "application/json" `
  -Body '{"solution_text":"Applied sine rule to exercises 1-8."}'

# 3. Репетитор оцінює здану роботу (публікується AssignmentGraded у RabbitMQ)
Invoke-RestMethod -Method Patch -Uri "http://localhost:8000/assignments/$($a1.id)/grade" `
  -ContentType "application/json" `
  -Body '{"achieved_score":94,"feedback":"Great accuracy!"}'

# 4. Перевіряємо асинхронно оновлену статистику та журнал подій в activity-service
Start-Sleep -Seconds 2
Invoke-RestMethod -Method Get -Uri http://localhost:8000/activity/student_maria | ConvertTo-Json -Depth 5
```

#### Варіант B — Bash / `curl`
```bash
A1_ID=$(curl -s -X POST http://localhost:8000/assignments \
  -H "Content-Type: application/json" \
  -d '{"student_id":"student_maria","topic":"Trigonometry","description":"Sine & Cosine rules","target_score":88,"deadline":"2026-12-21T18:00:00Z"}' \
  | python3 -c "import sys,json; print(json.load(sys.stdin)['id'])")

curl -s -X POST http://localhost:8000/assignments \
  -H "Content-Type: application/json" \
  -d '{"student_id":"student_maria","topic":"Integration","description":"Definite integrals","target_score":92,"deadline":"2026-12-24T18:00:00Z"}'

curl -s -X PATCH "http://localhost:8000/assignments/${A1_ID}/submit" \
  -H "Content-Type: application/json" \
  -d '{"solution_text":"Applied sine rule to exercises 1-8."}'

sleep 2
curl -s http://localhost:8000/activity/student_maria
```

Також ви можете відкрити **RabbitMQ Management UI** за адресою `http://localhost:15672` (`tutor` / `tutorpass`) і показати викладачу exchange `antontutorplus.events`, чергу `assignment_events` та графік оброблених повідомлень.

---

## 6. Локальний запуск модульних тестів та CI

```bash
python -m compileall -q services tests scripts
pytest -v tests/
```

У репозиторії також налаштовано GitHub Actions CI (`.github/workflows/ci.yml`), який автоматично перевіряє синтаксис Python і запускає `pytest` при кожному `push` та `pull_request`.

## 7. Зупинка та очищення

```bash
docker compose down -v
```
