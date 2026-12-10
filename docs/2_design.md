# Розділ 2. Проєктування архітектури системи

Вимоги: [SRS](./srs.md). Архітектурне рішення: [ADR-001](./adr/0001-choice-of-technology.md).

Примітка щодо синтаксису: діаграми виконано у синтаксисі `flowchart` із нотацією C4 у підписах вузлів (`[Person]`, `[System_Ext]`, `[Container: технологія]`). Це гарантує коректний рендеринг у GitHub, де нативна підтримка `C4Context` / `C4Container` є експериментальною.

## 2.1. Обґрунтування архітектурної структури, контекстне та контейнерне моделювання системи (C4 Model)

### <a id="section-2-1-rationale"></a>2.1.1. Глобальний архітектурний стиль

Для системи GlucoBuddy обрано подієво-керовану мікросервісну архітектуру з розділенням моделей запису й читання (CQRS). Система складається з восьми прикладних контейнерів (Ingestion Service, Outbox Relay, Projection Service, Gamification Service, Reminder Service, BFF Service, Auth and Audit Service, CGM Adapter), інфраструктурних контейнерів Kong, Keycloak, Apache Kafka, PostgreSQL, TimescaleDB, Redis та стеку спостережуваності ([C4 L2](#diagram-level2)). Розгортання виконується в Docker Compose на стенді 4 vCPU / 8 ГБ RAM.

Вибір стилю визначено трьома вимогами SRS, що конфліктують між собою в синхронній моделі:

1. [SRS-NFR-PERF-01](./srs.md#srs-nfr-perf-01) вимагає Latency p95 ≤ 200 мс для запису події при 500 RPS. Синхронний шлях запису обмежено однією транзакцією PostgreSQL (INSERT у таблиці event, outbox, idempotency_key). Нарахування XP, оновлення часових рядів і перевірка нагадувань винесені з критичного шляху в асинхронних споживачів Kafka, тому їх тривалість не входить у бюджет 200 мс.
2. [SRS-NFR-PERF-04](./srs.md#srs-nfr-perf-04) вимагає p95 ≤ 150 мс для запитів читання. Запити опікуна та лікаря обслуговує окрема read-модель: continuous aggregate glucose_hourly у TimescaleDB (не більше 2160 рядків на пацієнта за 90 діб) та ключі Redis. Агрегатні запити не конкурують із транзакціями запису за блокування рядків і буфер PostgreSQL.
3. [SRS-NFR-REL-02](./srs.md#srs-nfr-rel-02) вимагає доставки at-least-once. Transactional Outbox усуває подвійний запис (dual write): подія і повідомлення фіксуються атомарно, а Outbox Relay публікує їх у Kafka після COMMIT. Втрата брокера призводить до затримки read-моделі, а не до втрати даних ([ADR-001](./adr/0001-choice-of-technology.md)).

Ціна вибраного стилю зафіксована явно. Для навантаження 500 RPS модульний моноліт з асинхронною чергою в PostgreSQL забезпечив би ті самі показники Latency з меншими витратами пам'яті стенда. Мікросервісний поділ прийнято з двох вимірюваних причин: (а) ізоляція відмов — падіння Gamification або Reminder Service не зупиняє прийом показників, що є критичним для безпеки пацієнта; (б) незалежне масштабування трьох consumer groups, кожна з яких має власний offset і метрику lag ([SRS-NFR-SCAL-01](./srs.md#srs-nfr-scal-01)). Мікросервісна побудова також є предметом дослідження за постановкою задачі. Схеми PostgreSQL розміщено в одному інстансі з окремими ролями доступу на сервіс, тому система належить до проміжного класу «мікросервіси зі спільним сервером БД». Цей компроміс зафіксовано як ризик зв'язності через інфраструктуру.

Консистентність між моделями запису й читання є кінцевою (eventual consistency). Допустиме відставання визначено [SRS-NFR-PERF-03](./srs.md#srs-nfr-perf-03): p95 ≤ 2 с від відповіді HTTP 2xx до запису в read-модель. Клієнт отримує eventId одразу після COMMIT і показує подію локально, тому затримка read-моделі не впливає на сценарій реєстрації показника.

### 2.1.2. Патерни мікрорівня

| Патерн | Місце застосування | Проблема, яку вирішує |
| --- | --- | --- |
| Ports and Adapters, Dependency Injection | Ingestion Service: 6 портів у пакеті `application`, реалізації в `adapters`, складання в `cmd/ingestion/main.go` | Доменна логіка не імпортує Fiber, pgx та gRPC; адаптер замінюється без зміни use case; модульні тести без БД |
| Chain of Responsibility | Middleware Ingestion: Recover → Telemetry → JWT → RateLimit → AccessPolicyGuard → Validation | Кожна наскрізна перевірка ізольована; порядок фіксований в одному місці |
| Repository, Unit of Work | PgEventRepository, PgOutboxWriter, PgTxManager | Атомарність події та outbox ([SRS-FUN-05](./srs.md#srs-fun-05)) без розподілених транзакцій |
| Transactional Outbox | ingestion.outbox, Outbox Relay | Усуває dual write між PostgreSQL і Kafka |
| Idempotent Consumer (Inbox) | consumer_inbox, UNIQUE у xp_ledger | Повторна доставка не змінює XP і streak ([SRS-FUN-08](./srs.md#srs-fun-08)) |
| CQRS | Write: PostgreSQL; Read: TimescaleDB, Redis | Розділення навантаження запису та агрегатного читання |
| Strategy | XPRule[EventType], оцінювачі умов досягнень за condition_type | Додавання типу досягнення без зміни циклу обробки (алгоритм [2.6.2](#alg-gamification)) |
| Cache-aside з резервним читанням | BFF: Redis → репліка PostgreSQL | Промах кешу не призводить до відмови ([SRS-NFR-PERF-05](./srs.md#srs-nfr-perf-05)) |
| Timeout, Retry з експоненційною затримкою, Circuit Breaker | gRPC Authorize (200 мс), ListNotificationTargets (1 с), FCM/APNs (5 с) | Обмежує каскадні збої при деградації залежностей |

Патерн Singleton не застосовується для доступу до даних: пул з'єднань pgx створюється один раз у composition root і передається конструкторами, що зберігає можливість підміни в тестах.

### 2.1.3. Стійкість до збоїв і точки єдиної відмови

Синхронні міжсервісні виклики обмежено двома: Authorize/WriteAuditRecord (Ingestion, BFF → Auth and Audit) та ListNotificationTargets (Reminder → Auth and Audit). Для кожного виклику задано дедлайн, Circuit Breaker (відкриття після 5 послідовних помилок, напіввідкритий стан через 30 с) і правило поведінки при відкритому стані. Для читання медичних даних діє fail-closed: BFF повертає HTTP 503, оскільки доступ без перевірки AccessGrant і без запису аудиту порушує [SRS-FUN-17](./srs.md#srs-fun-17) і [SRS-FUN-18](./srs.md#srs-fun-18). Для запису Ingestion використовує TTL-кеш рішень Authorize (30 с), тому короткочасна недоступність Auth and Audit не зупиняє прийом подій від уже авторизованих користувачів.

Точки єдиної відмови стенда: один брокер Kafka, один primary PostgreSQL, один інстанс Kong. Для Kafka ризик компенсовано outbox; для PostgreSQL — асинхронною реплікою, архівацією WAL і RTO ≤ 30 хв ([SRS-NFR-REL-03](./srs.md#srs-nfr-rel-03)); для Kong — перезапуском контейнера (`restart: unless-stopped`). Відмовостійка конфігурація (3 брокери, replication factor 3, два інстанси Kong за балансувальником) визначена як умова продакшн-розгортання і не входить у межі стенда.

Фінансові витрати хмарного розгортання не оцінювалися; основним ресурсним обмеженням стенда є оперативна пам'ять: Kafka (JVM), Keycloak (JVM) і три СУБД разом займають понад половину з 8 ГБ, що перевіряється навантажувальним тестом [SRS-NFR-PERF-01](./srs.md#srs-nfr-perf-01).

### <a id="diagram-level1"></a>C4 Level 1 — System Context Diagram

```mermaid
flowchart TB
  child["Дитина<br/>[Person]<br/>Реєструє показники, взаємодіє з компаньйоном"]
  caregiver["Опікун<br/>[Person]<br/>Переглядає метрики, отримує ескалації, надає згоду"]
  clinician["Лікар-ендокринолог<br/>[Person]<br/>Аналізує агреговані метрики за AccessGrant"]
  sys["GlucoBuddy<br/>[Software System]<br/>Збір, відмовостійка обробка та рольовий доступ до даних ЦД1, гейміфікація"]
  dexcom["Dexcom API<br/>[System_Ext]<br/>Постачальник CGM-даних"]
  push["FCM / APNs<br/>[System_Ext]<br/>Доставка push-повідомлень"]

  child -->|"REST / HTTPS"| sys
  caregiver -->|"REST / HTTPS"| sys
  clinician -->|"REST / HTTPS"| sys
  sys -->|"REST / HTTPS, OAuth 2.0 (polling)"| dexcom
  sys -->|"HTTPS (FCM HTTP v1), HTTP/2 (APNs)"| push

  classDef person fill:#08427b,stroke:#052e56,color:#fff
  classDef system fill:#1168bd,stroke:#0b4884,color:#fff
  classDef ext fill:#999999,stroke:#6b6b6b,color:#fff
  class child,caregiver,clinician person
  class sys system
  class dexcom,push ext
```

#### Опис вузлів та зв'язків (L1)

| Вузол / зв'язок | Опис | Трасування в SRS |
| --- | --- | --- |
| Дитина → GlucoBuddy, REST / HTTPS | Відправка подій показників, отримання стану компаньйона | [SRS-FUN-01](./srs.md#srs-fun-01), [SRS-FUN-12](./srs.md#srs-fun-12) |
| Опікун → GlucoBuddy, REST / HTTPS | Перегляд метрик, підтвердження згоди, прийом ескалацій | [SRS-FUN-13](./srs.md#srs-fun-13), [SRS-FUN-15](./srs.md#srs-fun-15), [SRS-FUN-20](./srs.md#srs-fun-20) |
| Лікар → GlucoBuddy, REST / HTTPS | Перегляд метрик лише за активним AccessGrant | [SRS-FUN-13](./srs.md#srs-fun-13), [SRS-FUN-17](./srs.md#srs-fun-17) |
| GlucoBuddy → Dexcom API, REST / HTTPS + OAuth 2.0 | Polling кожні 15 хв; доступ лише на читання | [SRS-FUN-19](./srs.md#srs-fun-19) |
| GlucoBuddy → FCM / APNs | Доставка нагадувань та ескалацій | [SRS-FUN-14](./srs.md#srs-fun-14), [SRS-FUN-15](./srs.md#srs-fun-15) |

### <a id="diagram-level2"></a>C4 Level 2 — Container Diagram

```mermaid
flowchart LR
  user["Користувачі<br/>[Person]<br/>Дитина, опікун, лікар"]
  dexcom["Dexcom API<br/>[System_Ext]"]
  push["FCM / APNs<br/>[System_Ext]"]

  subgraph GB["GlucoBuddy [Docker Compose]"]
    mobile["Mobile App<br/>[Container: React Native]"]
    gw["API Gateway<br/>[Container: Kong]<br/>TLS, rate limiting, JWT"]
    idp["Identity Provider<br/>[Container: Keycloak]<br/>OIDC, видача JWT"]

    subgraph SVC["Backend services"]
      ingest["Ingestion Service<br/>[Container: Go + Fiber]"]
      relay["Outbox Relay<br/>[Container: Go]"]
      proj["Projection Service<br/>[Container: Go]"]
      gam["Gamification Service<br/>[Container: NestJS]"]
      rem["Reminder Service<br/>[Container: Go]"]
      bff["BFF Service<br/>[Container: NestJS]"]
      auth["Auth and Audit Service<br/>[Container: NestJS]"]
      cgm["CGM Adapter<br/>[Container: Go]"]
    end

    kafka["Apache Kafka<br/>[Container: Message Broker]<br/>glucose.events, *.dlq"]
    pg[("PostgreSQL<br/>[Container: Database]<br/>events, outbox, auth, gamification, reminder")]
    pgr[("PostgreSQL Replica<br/>[Container: Database]")]
    ts[("TimescaleDB<br/>[Container: Database]")]
    redis[("Redis<br/>[Container: Cache]")]
    s3["Backup Storage<br/>[Container: MinIO, S3 API]"]

    otel["OTel Collector<br/>[Container]"]
    prom["Prometheus<br/>[Container]"]
    graf["Grafana<br/>[Container]"]
  end

  user -->|"UI"| mobile
  mobile -->|"REST / HTTPS"| gw
  mobile -->|"OIDC Authorization Code + PKCE / HTTPS"| gw
  gw -->|"OIDC / HTTP"| idp
  gw -->|"JWKS / HTTP (перевірка JWT)"| idp
  gw -->|"REST / HTTP: POST /v1/events"| ingest
  gw -->|"REST / HTTP: GET /v1/patients/{id}/companion, /v1/patients/{id}/metrics/glucose-summary"| bff
  gw -->|"REST / HTTP: GET /v1/patients, PUT /v1/devices/{id}, consent, grants, erasure"| auth

  ingest -->|"SQL / TCP (подія + outbox, 1 транзакція)"| pg
  relay -->|"SQL / TCP (polling outbox)"| pg
  relay -->|"Kafka protocol / TCP (acks=all, key=patientId)"| kafka
  cgm -->|"REST / HTTPS + OAuth 2.0 (polling 15 хв)"| dexcom
  cgm -->|"REST / HTTP: POST /v1/events"| ingest

  kafka -->|"Kafka protocol / TCP (group: projection)"| proj
  kafka -->|"Kafka protocol / TCP (group: gamification)"| gam
  kafka -->|"Kafka protocol / TCP (group: reminder)"| rem
  proj -->|"SQL / TCP"| ts
  gam -->|"SQL / TCP (XPLedger, Achievement)"| pg
  gam -->|"RESP / TCP (CompanionState)"| redis
  rem -->|"SQL / TCP (Reminder)"| pg
  rem -->|"HTTPS (FCM HTTP v1), HTTP/2 (APNs)"| push
  rem -->|"gRPC / HTTP/2: ListNotificationTargets"| auth

  bff -->|"SQL / TCP (read-only)"| ts
  bff -->|"RESP / TCP"| redis
  bff -->|"gRPC / HTTP/2: Authorize, WriteAuditRecord"| auth
  bff -->|"SQL / TCP (read-only, cache miss)"| pgr
  auth -->|"SQL / TCP (AccessGrant, AuditLogRecord)"| pg

  pg -->|"Streaming replication / TCP"| pgr
  pg -->|"WAL archiving / HTTPS (S3 API)"| s3

  SVC -->|"OTLP / gRPC"| otel
  otel -->|"Prometheus remote write / HTTP"| prom
  graf -->|"PromQL / HTTP"| prom

  classDef ext fill:#999999,stroke:#6b6b6b,color:#fff
  class dexcom,push ext
```

#### Опис контейнерів (L2)

| Контейнер | Технологія | Відповідальність | SRS |
| --- | --- | --- | --- |
| Mobile App | React Native | Єдиний клієнт для трьох ролей (рольовий UI) | [FUN-01](./srs.md#srs-fun-01), [FUN-12](./srs.md#srs-fun-12), [FUN-13](./srs.md#srs-fun-13) |
| API Gateway | Kong | Термінація TLS, rate limiting (sliding window, 429), перевірка JWT, маршрутизація | [NFR-SEC-01](./srs.md#srs-nfr-sec-01), [NFR-SEC-02](./srs.md#srs-nfr-sec-02), [NFR-SEC-03](./srs.md#srs-nfr-sec-03) |
| Identity Provider | Keycloak | OIDC (Authorization Code + PKCE), видача та ротація токенів, JWKS | [FUN-16](./srs.md#srs-fun-16) |
| Ingestion Service | Go, Fiber | Прийом, валідація, ідемпотентність, атомарний запис події та outbox | [FUN-01](./srs.md#srs-fun-01)–[FUN-05](./srs.md#srs-fun-05) |
| Outbox Relay | Go | Публікація outbox у Kafka з ключем `patientId` | [FUN-06](./srs.md#srs-fun-06) |
| Projection Service | Go | Часові ряди в TimescaleDB | [FUN-07](./srs.md#srs-fun-07) |
| Gamification Service | NestJS, TypeScript | XP, streak, Achievements, CompanionState у Redis | [FUN-08](./srs.md#srs-fun-08)–[FUN-11](./srs.md#srs-fun-11) |
| Reminder Service | Go | Планування, доставка та ескалація нагадувань | [FUN-14](./srs.md#srs-fun-14), [FUN-15](./srs.md#srs-fun-15) |
| BFF Service | NestJS | Агреговані read-запити для клієнта | [FUN-12](./srs.md#srs-fun-12), [FUN-13](./srs.md#srs-fun-13) |
| Auth and Audit Service | NestJS | RBAC/ABAC, згода опікуна, аудит, видалення даних | [FUN-17](./srs.md#srs-fun-17), [FUN-18](./srs.md#srs-fun-18), [FUN-20](./srs.md#srs-fun-20), [FUN-21](./srs.md#srs-fun-21) |
| CGM Adapter | Go | Polling Dexcom API і передача в Ingestion API | [FUN-19](./srs.md#srs-fun-19) |
| Apache Kafka | Kafka (KRaft) | Топік `glucose.events`, DLQ-топіки; рішення обґрунтовано в [ADR-001](./adr/0001-choice-of-technology.md) | [FUN-06](./srs.md#srs-fun-06), [NFR-REL-02](./srs.md#srs-nfr-rel-02) |
| PostgreSQL / Replica | PostgreSQL | Події, outbox, XPLedger, AccessGrant, AuditLogRecord; асинхронна репліка | [NFR-REL-03](./srs.md#srs-nfr-rel-03), [NFR-REL-04](./srs.md#srs-nfr-rel-04) |
| TimescaleDB | TimescaleDB | Read-модель часових рядів | [FUN-07](./srs.md#srs-fun-07), [FUN-13](./srs.md#srs-fun-13) |
| Redis | Redis | `CompanionState`, кеш | [FUN-11](./srs.md#srs-fun-11), [NFR-PERF-05](./srs.md#srs-nfr-perf-05) |
| Backup Storage | MinIO (S3 API) | Архів WAL та повних копій | [NFR-REL-04](./srs.md#srs-nfr-rel-04) |
| OTel Collector, Prometheus, Grafana | OpenTelemetry, Prometheus, Grafana | Трасування, метрики, дашборди | [NFR-MNT-02](./srs.md#srs-nfr-mnt-02) |

**Примітка:** усі схеми PostgreSQL (events/outbox, auth, gamification, reminder) розміщуються в одному інстансі з окремими базовими ролями доступу на сервіс; окремі інстанси перевищують ресурси стенду (4 vCPU / 8 ГБ).

#### Список зв'язків та протоколів (зведення)

| Зв'язок | Протокол |
| --- | --- |
| Mobile App → API Gateway | REST / HTTPS; OIDC (Authorization Code + PKCE) / HTTPS |
| API Gateway → Ingestion, BFF, Auth | REST / HTTP (внутрішня мережа Docker) |
| API Gateway → Keycloak | OIDC / HTTP; JWKS / HTTP |
| Ingestion, Relay, Gamification, Reminder, Auth → PostgreSQL | SQL / TCP |
| Relay → Kafka; Kafka → Projection, Gamification, Reminder | Kafka protocol / TCP |
| Projection, BFF → TimescaleDB | SQL / TCP |
| Gamification, BFF → Redis | RESP / TCP |
| BFF → Auth and Audit | gRPC / HTTP/2 |
| CGM Adapter → Dexcom API | REST / HTTPS + OAuth 2.0 |
| Reminder → FCM / APNs | HTTPS (FCM HTTP v1), HTTP/2 (APNs) |
| PostgreSQL → Replica; PostgreSQL → Backup Storage | Streaming replication / TCP; WAL archiving / HTTPS (S3 API) |
| Backend services → OTel Collector → Prometheus | OTLP / gRPC; Prometheus remote write / HTTP |

**Трасування SRS → контейнери:** усі 21 функціональна вимога має контейнер-власника (колонка «SRS» у таблиці вище); нефункціональні вимоги безпеки, надійності та спостережуваності покрито інфраструктурними контейнерами.

## 2.2. Компонентне моделювання критичного сервісу системи (C4 Component)

**Обраний сервіс:** Ingestion Service (Go + Fiber). **Обґрунтування вибору:** критичний шлях запису ([SRS-NFR-PERF-01](./srs.md#srs-nfr-perf-01): p95 ≤ 200 мс при 500 RPS); реалізує ідемпотентність ([SRS-FUN-04](./srs.md#srs-fun-04)) та атомарний запис події з outbox ([SRS-FUN-05](./srs.md#srs-fun-05)); містить найбільшу кількість інваріантів цілісності даних.

### <a id="diagram-level3"></a>C4 Level 3 — Component Diagram

```mermaid
flowchart TB
  gw["API Gateway<br/>[Container: Kong]"]
  cgm["CGM Adapter<br/>[Container: Go]"]
  idp["Identity Provider<br/>[Container: Keycloak]"]
  auth["Auth and Audit Service<br/>[Container: NestJS]"]
  pg[("PostgreSQL<br/>[Container: Database]")]
  redis[("Redis<br/>[Container: Cache]")]
  otel["OTel Collector<br/>[Container]"]

  subgraph ING["Ingestion Service [Container: Go + Fiber]"]
    subgraph MW["Middleware pipeline (chain of responsibility)"]
      rec["RecoverMiddleware<br/>Global Error Handler"]
      tel["TelemetryMiddleware<br/>requestId, OTel trace, structured log"]
      jwt["JWTAuthMiddleware<br/>RS256, JWKS cache"]
      rl["RateLimitMiddleware<br/>sliding window 100/хв на sub"]
      guard["AccessPolicyGuard<br/>RBAC / ABAC"]
      val["ValidationMiddleware<br/>JSON Schema + ranges"]
    end

    subgraph INB["Inbound adapters"]
      h["EventsHandler<br/>POST /v1/events"]
      hl["HealthHandler<br/>/healthz, /metrics"]
    end

    subgraph APP["Application layer"]
      uc["IngestEventUseCase"]
      map["EventMapper<br/>DTO to Domain"]
      pIdem["port: IdempotencyStore"]
      pTx["port: TxManager"]
      pRepo["port: EventRepository"]
      pOut["port: OutboxWriter"]
      pPol["port: PolicyClient"]
      pMet["port: MetricsRecorder"]
    end

    subgraph DOM["Domain layer"]
      ev["Event aggregate<br/>GlucoseReading, CarbEntry, InsulinDose"]
      rules["DomainRules<br/>ranges, invariants"]
    end

    subgraph OUTB["Outbound adapters"]
      aIdem["PgIdempotencyStore"]
      aTx["PgTxManager<br/>pgx"]
      aRepo["PgEventRepository"]
      aOut["PgOutboxWriter"]
      aPol["GrpcPolicyClient<br/>TTL cache 30 s"]
      aMet["OtelMetricsRecorder"]
    end
  end

  gw -->|"REST / HTTP"| rec
  cgm -->|"REST / HTTP + service JWT"| rec
  rec -->|"next()"| tel
  tel -->|"next()"| jwt
  jwt -->|"next()"| rl
  rl -->|"next()"| guard
  rl -->|"RESP / TCP (Lua, ZSET rl:sub)"| redis
  guard -->|"next()"| val
  val -->|"next(), validated DTO"| h
  hl -.->|"HTTP"| gw
  jwt -->|"JWKS / HTTP (cached)"| idp
  guard -->|"interface call"| pPol

  h -->|"function call (DTO)"| uc
  uc -->|"function call"| map
  map -->|"constructs"| ev
  ev -->|"invokes"| rules
  uc -->|"DI: interface"| pIdem
  uc -->|"DI: interface"| pTx
  uc -->|"DI: interface"| pRepo
  uc -->|"DI: interface"| pOut
  uc -->|"DI: interface"| pMet

  aIdem -.->|"implements"| pIdem
  aTx -.->|"implements"| pTx
  aRepo -.->|"implements"| pRepo
  aOut -.->|"implements"| pOut
  aPol -.->|"implements"| pPol
  aMet -.->|"implements"| pMet

  aIdem -->|"SQL / TCP (pgx)"| pg
  aTx -->|"SQL / TCP (pgx)"| pg
  aRepo -->|"SQL / TCP (pgx)"| pg
  aOut -->|"SQL / TCP (pgx)"| pg
  aPol -->|"gRPC / HTTP/2: Authorize"| auth
  aMet -->|"OTLP / gRPC"| otel
```

#### Технічний опис компонентів

| Компонент | Шар | Роль та взаємодія | SRS |
| --- | --- | --- | --- |
| RecoverMiddleware | Middleware | Global Error Handler: перехоплює panic і помилки, мапить їх на HTTP-коди (422, 429, 500), не розкриває внутрішніх деталей | [NFR-SEC-05](./srs.md#srs-nfr-sec-05) |
| TelemetryMiddleware | Middleware | Генерує `requestId`, створює OTel span, пише структурований лог без PHI | [NFR-MNT-02](./srs.md#srs-nfr-mnt-02) |
| JWTAuthMiddleware | Middleware (безпека) | Верифікація JWT (RS256) за кешованим JWKS; поглиблена перевірка поверх Gateway | [FUN-16](./srs.md#srs-fun-16), [NFR-SEC-01](./srs.md#srs-nfr-sec-01) |
| AccessPolicyGuard | Middleware (безпека) | RBAC/ABAC: запис лише для власного `patientId` або за активним `AccessGrant`; викликає `PolicyClient` | [FUN-17](./srs.md#srs-fun-17) |
| ValidationMiddleware | Middleware | Валідація JSON Schema та діапазонів; повертає 422 | [FUN-02](./srs.md#srs-fun-02), [FUN-03](./srs.md#srs-fun-03) |
| EventsHandler | Inbound | REST-контролер: парсинг запиту, виклик use case, формування відповіді; не має доступу до БД | [FUN-01](./srs.md#srs-fun-01) |
| HealthHandler | Inbound | `/healthz`, `/metrics` (Prometheus) | [NFR-MNT-03](./srs.md#srs-nfr-mnt-03) |
| IngestEventUseCase | Application | Оркестрація: перевірка `Idempotency-Key` → транзакція (запис події + outbox + ключ) → метрики. Залежить лише від інтерфейсів (ports) | [FUN-04](./srs.md#srs-fun-04), [FUN-05](./srs.md#srs-fun-05) |
| EventMapper | Application | Перетворення DTO → доменна сутність; ізолює домен від формату транспорту | [FUN-01](./srs.md#srs-fun-01) |
| Ports (6 інтерфейсів) | Application | Визначені в пакеті `application`; реалізації в `adapters` (Dependency Inversion) | — |
| Event aggregate, DomainRules | Domain | Інваріанти подій (діапазони); без залежностей від Fiber та pgx | [FUN-03](./srs.md#srs-fun-03) |
| Pg* adapters | Outbound | Реалізації портів через pgx; `PgTxManager` забезпечує одну транзакцію для `EventRepository` та `OutboxWriter`; SQL / TCP | [FUN-05](./srs.md#srs-fun-05) |
| GrpcPolicyClient | Outbound | Виклик `Authorize` у Auth and Audit (gRPC / HTTP/2) з TTL-кешем 30 с | [FUN-17](./srs.md#srs-fun-17) |
| OtelMetricsRecorder | Outbound | Метрики latency/помилок (OTLP / gRPC) | [NFR-PERF-01](./srs.md#srs-nfr-perf-01) |

**Dependency Injection:** усі залежності збираються в composition root (`cmd/ingestion/main.go`) через конструкторну ін'єкцію; `IngestEventUseCase` не імпортує пакети `adapters`. **Патерни:** Chain of Responsibility (middleware), Ports and Adapters, Unit of Work (`TxManager`), Repository, Mapper. **Потік запиту:** Gateway → Recover → Telemetry → JWT → RateLimit → Guard → Validation → Handler → UseCase → (Idempotency, Tx[Repository + Outbox]) → PostgreSQL.

**Трасування до ADR-001:** патерн outbox у `PgOutboxWriter` базується на рішенні про Kafka як брокера, зафіксованому в [ADR-001](./adr/0001-choice-of-technology.md).

### <a id="section-2-2-core"></a>2.2.1. Опис серверного ядра Ingestion Service

Ingestion Service побудовано за схемою Ports and Adapters з трьома рівнями. Залежності спрямовані всередину: Inbound Layer залежить від Application Layer, Application Layer — від Domain Layer та інтерфейсів (портів), Outbound Layer реалізує порти. Пакет `domain` не імпортує жодного пакета фреймворків (Fiber, pgx, gRPC, OpenTelemetry); перевірка виконується правилом depguard у golangci-lint на етапі CI.

**Inbound Layer (Middleware та Handlers).** Запит проходить ланцюжок middleware у фіксованому порядку, заданому в composition root (`cmd/ingestion/main.go`):

1. RecoverMiddleware перехоплює panic і помилки, повертає RFC 9457 Problem без стеку викликів і внутрішніх повідомлень; деталі пишуться лише в журнал із requestId.
2. TelemetryMiddleware створює span OpenTelemetry, бере або генерує X-Request-Id, пише структурований журнал (zap, JSON) без тіла запиту і без значень PHI.
3. JWTAuthMiddleware верифікує RS256-підпис за JWKS (кеш 10 хв, примусове оновлення при невідомому kid), перевіряє iss, aud = glucobuddy-api, exp, nbf з допуском 30 с; алгоритми, відмінні від RS256, відхиляються до перевірки підпису. Результат — незмінна структура Principal {sub, roles} у контексті запиту.
4. RateLimitMiddleware застосовує sliding window 100 запитів/хв на sub (Redis ZSET `rl:{sub}`, атомарний Lua-скрипт). При недоступності Redis використовується локальний лічильник інстансу з тим самим лімітом, щоб відмова кешу не відкривала необмежений доступ.
5. AccessPolicyGuard виконує ABAC-перевірку: patientId з тіла порівнюється з Principal через PolicyClient (Authorize, TTL-кеш 30 с). Роль PATIENT допускається лише до власного patientId, CAREGIVER — за активним grant зі scope WRITE_EVENTS, SERVICE_CGM — за активним cgm_connection.
6. ValidationMiddleware декодує тіло з DisallowUnknownFields (поля, відсутні в DTO, дають 422 UNKNOWN_FIELD — захист від Mass Assignment), перевіряє JSON Schema, діапазони та інтервал occurredAt.

EventsHandler отримує вже валідований DTO, викликає IngestEventUseCase і формує HTTP-відповідь. Handler не має доступу до пулу з'єднань БД і не містить бізнес-правил.

**Core Layer (Application та Domain).** IngestEventUseCase оркеструє алгоритм [2.6.1](#alg-ingest) через шість портів: IdempotencyStore, TxManager, EventRepository, OutboxWriter, PolicyClient, MetricsRecorder. EventMapper перетворює DTO на агрегат Event; конструктор агрегату перевіряє інваріанти DomainRules (рівно одне значення показника для типу події, діапазони, schemaVersion) і повертає доменну помилку, яку Handler мапить на 422. Use case не знає про HTTP-статуси і SQL, тому тестується з in-memory реалізаціями портів (покриття domain та application ≥ 80 %, [SRS-NFR-MNT-01](./srs.md#srs-nfr-mnt-01)).

**Outbound Layer (Adapters).** PgTxManager відкриває транзакцію pgx і передає її адаптерам через контекст (Unit of Work); PgIdempotencyStore, PgEventRepository, PgOutboxWriter виконують лише параметризовані запити ($1…$n), рядкова конкатенація SQL заборонена правилами gosec G201/G202. Сервіс підключається до PostgreSQL роллю `ingestion_rw` з правами INSERT/SELECT/UPDATE лише на схему `ingestion` і SELECT на `core.patient` (timezone). GrpcPolicyClient викликає Authorize з дедлайном 200 мс і Circuit Breaker (sony/gobreaker); OtelMetricsRecorder експортує гістограми latency та лічильники помилок через OTLP.

| Компонент | Рівень | Вхідний інтерфейс | Вихідна залежність | Інваріант |
| --- | --- | --- | --- | --- |
| JWTAuthMiddleware | Inbound | HTTP-запит з Authorization | JWKS (Keycloak) | Principal існує лише після валідного RS256 |
| RateLimitMiddleware | Inbound | Principal.sub | Redis (ZSET) | ≤ 100 запитів за будь-які 60 с на sub |
| AccessPolicyGuard | Inbound | Principal, patientId | port PolicyClient | Запис лише в дозволений patientId |
| ValidationMiddleware | Inbound | тіло ≤ 1 КБ | — | Невідомі поля відхиляються |
| IngestEventUseCase | Application | DTO | 6 портів | Подія, outbox і ключ — в одній транзакції |
| Event, DomainRules | Domain | значення DTO | — | Рівно одне значення показника, діапазони |
| Pg* adapters | Outbound | порти | PostgreSQL (`ingestion_rw`) | Лише параметризовані запити |
| GrpcPolicyClient | Outbound | port PolicyClient | Auth and Audit (gRPC) | Дедлайн 200 мс, Circuit Breaker, fail-closed без кешу |

Засоби захисту наскрізно описано в підрозділі [2.3](#section-2-3-appsec).

## 2.3. Документування архітектурних рішень та контур безпеки (Application Security)

| ADR | Рішення | Статус |
| --- | --- | --- |
| [ADR-001](./adr/0001-choice-of-technology.md) | Вибір брокера повідомлень: Apache Kafka | Approved |

### <a id="section-2-3-appsec"></a>2.3.1. Контур безпеки: активи та межі довіри

Вхід: [C4 L3](#diagram-level3), [SRS 1.2](./srs.md), [openapi.yaml](./api/openapi.yaml) 1.1.0.

Активи: медичні дані пацієнта (значення глюкози, ХО, інсуліну), ідентифікатори та імена, токени доступу, push-токени, OAuth-токени Dexcom, ключі шифрування. Межі довіри: (1) Mobile App ↔ Kong — публічна мережа; (2) Kong ↔ сервіси — внутрішня мережа Docker backend; (3) сервіси ↔ СУБД і брокер — мережа data без зовнішнього доступу; (4) CGM Adapter і Reminder Service ↔ зовнішні API (Dexcom, FCM, APNs). Порушники: зовнішній анонімний клієнт, автентифікований користувач, що намагається отримати чужі дані (опікун без grant, лікар після відкликання доступу), скомпрометована залежність.

### 2.3.2. Автентифікація та керування сесіями

| Механізм | Реалізація | Параметри |
| --- | --- | --- |
| Протокол | OIDC Authorization Code + PKCE (S256), Keycloak 26 | implicit і password grant вимкнено |
| Зберігання паролів | Keycloak, Argon2id | m = 7168 КБ, t = 5, p = 1 (параметри за замовчуванням Keycloak ≥ 25) |
| Політика паролів | Keycloak password policy | довжина ≥ 12, notUsername, passwordHistory 3 |
| Brute-force | Keycloak brute force detection | 5 невдалих спроб → блокування 60 с з подвоєнням до 15 хв; 20 запитів/хв на IP до `/token` на Kong |
| MFA | Conditional OTP (TOTP) | обов'язково для ролі CLINICIAN |
| Access-токен | JWT RS256 | TTL 15 хв; aud = glucobuddy-api; ротація ключів підпису кожні 90 діб, попередній ключ зберігається в JWKS до завершення TTL |
| Refresh-токен | Keycloak | TTL 7 діб; Revoke Refresh Token = ON (одноразовий, повторне використання відкликає сесію) |
| Зберігання на клієнті | react-native-keychain | iOS Keychain (WhenUnlockedThisDeviceOnly), Android Keystore; AsyncStorage для токенів заборонено |
| Вихід | `POST /protocol/openid-connect/logout` | відкликання refresh-токена; видалення токенів із Keychain |
| Міжсервісна автентифікація | Service JWT (client credentials, Keycloak) | gRPC-метадані authorization; кожен метод [authz.proto](./api/authz.proto) перевіряє роль сервісу |

### 2.3.3. Авторизація (RBAC + ABAC)

Політика за замовчуванням — deny. RBAC визначає дозволені операції ролі (BFLA): PATIENT — запис власних подій і читання власного стану; CAREGIVER — читання метрик і запис подій за grant; CLINICIAN — лише читання метрик за grant; SERVICE_CGM — лише `POST /v1/events`. ABAC перевіряє зв'язок суб'єкта з ресурсом (BOLA/IDOR): кожен маршрут із patientId проходить Authorize(sub, patientId, action), рішення приймає Auth and Audit Service за core.access_grant (status = ACTIVE, valid_from ≤ now і now менше за valid_to, scopes містить потрібну дію). Guards реалізовано в кожному сервісі незалежно від Kong: AccessPolicyGuard (Ingestion, Go), PatientAccessGuard (BFF, NestJS), RolesGuard для API-REQ-02 і API-REQ-05. Відмова повертає 403 без розкриття існування пацієнта. Відповіді формуються з окремих response DTO з явним переліком полів (захист від Excessive Data Exposure): created_by, request_id та службові поля назовні не повертаються.

### 2.3.4. Валідація вводу та захист від ін'єкцій

| Загроза | Компонент | Механізм |
| --- | --- | --- |
| SQL Injection | Pg* adapters (Go), репозиторії NestJS | Лише параметризовані запити (pgx, node-postgres, $1…$n); правила gosec G201/G202 і semgrep для NestJS у CI; ролі БД з мінімальними правами на схему |
| Mass Assignment | ValidationMiddleware (Go), ValidationPipe (NestJS) | Go: DisallowUnknownFields + go-playground/validator; NestJS: ValidationPipe {whitelist: true, forbidNonWhitelisted: true, transform: true} з DTO class-validator; невідоме поле → 422 |
| Ін'єкції в Redis | RateLimitMiddleware, Gamification | Ключі формуються лише з провалідованих UUID; Lua-скрипти отримують дані через KEYS/ARGV, динамічний EVAL заборонено |
| Отруєні повідомлення Kafka | Споживачі | Перевірка schemaVersion та JSON Schema, невалідні повідомлення — у DLQ без повторів |
| SSRF | CGM Adapter | HTTP-клієнт з allowlist хоста Dexcom; заборона редиректів і приватних IP-діапазонів |
| Log Injection | TelemetryMiddleware | Структуровані JSON-журнали (zap, pino); значення полів екрануються серіалізатором |
| Розмір запиту | Kong, Fiber BodyLimit | 1 КБ для `/v1/events`, 8 КБ для `/v1/devices`; Fiber ReadTimeout 5 с |

### 2.3.5. Криптографія даних

Канал: TLS 1.2+ на Kong (пріоритет TLS 1.3; набори ECDHE з AES-GCM або ChaCha20-Poly1305), HSTS max-age = 31536000. Поля `*_enc` шифруються AES-256-GCM на рівні застосунку: ключ 256 біт із Docker secret, унікальний nonce 96 біт (crypto/rand) на кожне шифрування, AAD = «таблиця:стовпець:id рядка» (запобігає перенесенню шифртексту між рядками), перший байт шифртексту — ідентифікатор ключа для ротації без масового перешифрування. Пошук push-токена виконується за SHA-256 (token_hash) без розшифрування. Томи PostgreSQL, TimescaleDB і Redis розміщено на зашифрованих розділах LUKS ([SRS-NFR-SEC-02](./srs.md#srs-nfr-sec-02), v1.1).

### 2.3.6. Обмеження ресурсів (Rate Limiting, DoS)

Двоступенева схема: Kong (Kong OSS, fixed window) — 600 запитів/хв на IP і 20 запитів/хв на IP для `/token`; сервіси — sliding window 100 запитів/хв на sub у Redis ([SRS-NFR-SEC-03](./srs.md#srs-nfr-sec-03), v1.2). Додаткові межі: розмір тіла (п. 2.3.4), limit ≤ 100 для API-REQ-02, тренд ≤ 336 інтервалів, період ≤ 90 діб, дедлайни gRPC 200 мс / 300 мс / 1 с, тайм-аут upstream Kong 10 с. Зловживання бізнес-потоком (накручування XP масовими подіями) обмежено rate limit, нарахуванням streak не частіше разу на добу та одноразовим присвоєнням досягнень.

### 2.3.7. Секрети та ланцюг постачання

Секрети (ключі AES, client secrets Keycloak, облікові дані FCM/APNs, паролі ролей БД) передаються як Docker secrets і читаються з `/run/secrets`; файли `.env` відсутні в репозиторії (`.gitignore`), gitleaks виконується в pre-commit і в CI ([SRS-NFR-SEC-06](./srs.md#srs-nfr-sec-06)). Залежності: govulncheck (Go), `npm audit --omit=dev --audit-level=high` (NestJS), Trivy для образів (0 CRITICAL/HIGH із наявним виправленням), Dependabot щотижня; SonarQube Quality Gate. Образи збираються з distroless або alpine, запускаються від непривілейованого користувача з read-only файловою системою.

### 2.3.8. Аудит і виявлення інцидентів

Кожне читання медичних даних фіксується в audit.audit_log (WriteAuditRecord), запис — у незмінному рядку ingestion.event ([SRS-FUN-18](./srs.md#srs-fun-18), v1.1). Події безпеки експортуються в Prometheus: лічильники 401, 403, 429 у розрізі sub та IP, події Keycloak LOGIN_ERROR. Правила алертів Grafana: понад 20 відповідей 403 для одного sub за 5 хв (перебір patientId), понад 50 відповідей 401 з одного IP за 5 хв (підбір токенів), ненульовий розмір DLQ. Журнали не містять тіл запитів, значень PHI та токенів.

### 2.3.9. Відповідність OWASP API Security Top 10 (2023)

| Ризик | Механізм захисту в GlucoBuddy |
| --- | --- |
| API1 Broken Object Level Authorization | Authorize для кожного patientId; AccessPolicyGuard, PatientAccessGuard; UUIDv7 |
| API2 Broken Authentication | Keycloak OIDC + PKCE, Argon2id, brute-force detection, RS256 з перевіркою iss/aud/exp, ротація refresh |
| API3 Broken Object Property Level Authorization | Whitelist DTO на вході, response DTO на виході |
| API4 Unrestricted Resource Consumption | Rate limiting у двох рівнях, ліміти тіла, пагінація, дедлайни |
| API5 Broken Function Level Authorization | RolesGuard / RBAC для кожного маршруту, deny за замовчуванням |
| API6 Unrestricted Access to Sensitive Business Flows | Обмеження XP і streak, rate limit на sub |
| API7 Server Side Request Forgery | Allowlist хоста Dexcom у CGM Adapter |
| API8 Security Misconfiguration | CORS вимкнено, HSTS, відсутність стеку в помилках, debug-режими вимкнено в образах |
| API9 Improper Inventory Management | Версіонований openapi.yaml; `/healthz`, `/metrics`, gRPC не публікуються на Kong |
| API10 Unsafe Consumption of APIs | Валідація відповідей Dexcom, тайм-аути та Circuit Breaker для FCM/APNs і Dexcom |

## Матриця трасування «вимога → архітектура → рішення»

| SRS | Контейнер (L2) | Компонент (L3) | ADR |
| --- | --- | --- | --- |
| [FUN-01…04](./srs.md#srs-fun-01) | Ingestion Service | EventsHandler, ValidationMiddleware, IngestEventUseCase, PgIdempotencyStore | — |
| [FUN-05](./srs.md#srs-fun-05) | Ingestion Service, PostgreSQL | PgTxManager, PgEventRepository, PgOutboxWriter | [ADR-001](./adr/0001-choice-of-technology.md) |
| [FUN-06](./srs.md#srs-fun-06) | Outbox Relay, Kafka | — (поза межами L3) | [ADR-001](./adr/0001-choice-of-technology.md) |
| [FUN-16](./srs.md#srs-fun-16), [FUN-17](./srs.md#srs-fun-17) | Keycloak, Auth and Audit | JWTAuthMiddleware, AccessPolicyGuard, GrpcPolicyClient | — |
| [NFR-SEC-03](./srs.md#srs-nfr-sec-03) | API Gateway | — | — |
| [NFR-MNT-02](./srs.md#srs-nfr-mnt-02) | OTel Collector, Prometheus, Grafana | TelemetryMiddleware, OtelMetricsRecorder | — |

## <a id="section-2-4"></a>2.4. Проєктування та моделювання баз даних

Шар збереження даних (Data Layer) за принципом Data-as-Code. Вхід: контейнери баз даних [C4 L2](#diagram-level2) та вимоги [SRS](./srs.md).

**СУБД та їх тип:** PostgreSQL 16 (реляційна, write-модель та службові дані); TimescaleDB 2.x на PostgreSQL 16 (часові ряди, read-модель CQRS); Redis 7 (key-value, стан компаньйона).

**Правило посилань між схемами.** Фізичні FK (`REFERENCES`) встановлюються лише в межах схеми одного сервісу. Посилання зі схем `ingestion`, `gamification`, `reminder`, `audit` на `core.patient` та `core.app_user` є логічними FK (UUID без обмеження `REFERENCES`). Причина: незалежні міграції кожного сервісу та можливість винесення схеми в окремий інстанс без зміни моделі. Цілісність логічних посилань забезпечує процедура видалення даних ([FUN-21](./srs.md#srs-fun-21)).

### <a id="erd-postgresql"></a>2.4.1. Логіко-фізична модель PostgreSQL

```mermaid
erDiagram
  app_user ||--o| patient : "профіль пацієнта"
  app_user ||--o{ guardian_consent : "надає згоду"
  patient ||--o{ guardian_consent : "отримує згоду"
  patient ||--o{ access_grant : "надає доступ"
  app_user ||--o{ access_grant : "отримує доступ"
  app_user ||--o{ device_token : "реєструє"
  patient ||--o| cgm_connection : "підключає CGM"
  patient ||--o{ erasure_request : "є предметом"
  app_user ||--o{ erasure_request : "ініціює"
  patient ||--o{ event : "генерує"
  app_user ||--o{ event : "створює"
  event ||--o| outbox : "публікується через"
  event ||--o| idempotency_key : "фіксує результат"
  app_user ||--o{ idempotency_key : "надсилає"
  patient ||--o{ xp_ledger : "накопичує XP"
  patient ||--o{ daily_activity : "має добову активність"
  patient ||--|| streak : "має streak"
  patient ||--o{ patient_achievement : "отримує"
  achievement ||--o{ patient_achievement : "присвоюється"
  patient ||--o{ reminder_schedule : "має розклад"
  reminder_schedule ||--o{ reminder_instance : "породжує"

  app_user {
    uuid id PK "UUIDv7"
    uuid idp_subject UK "sub з Keycloak"
    user_role role "PATIENT, CAREGIVER, CLINICIAN, SERVICE_CGM"
    bytea display_name_enc "AES-256-GCM"
    timestamptz created_at "NOT NULL DEFAULT now()"
    timestamptz updated_at "NOT NULL"
    timestamptz deleted_at "NULL, soft delete"
  }
  patient {
    uuid id PK "UUIDv7"
    uuid user_id FK,UK "app_user.id"
    smallint birth_year "мінімізація даних"
    varchar timezone "IANA, varchar(64)"
    glucose_unit display_unit "MMOL_L, MG_DL"
    timestamptz created_at "NOT NULL"
    timestamptz updated_at "NOT NULL"
    integer version "оптимістичне блокування"
  }
  guardian_consent {
    uuid id PK
    uuid patient_id FK "patient.id"
    uuid caregiver_id FK "app_user.id"
    varchar consent_version "varchar(16)"
    timestamptz granted_at "NOT NULL"
    timestamptz revoked_at "NULL"
  }
  access_grant {
    uuid id PK
    uuid patient_id FK "patient.id"
    uuid grantee_id FK "app_user.id"
    grant_scope scopes "масив: READ_METRICS, WRITE_EVENTS"
    grant_status status "PENDING, ACTIVE, REVOKED, EXPIRED"
    timestamptz valid_from "NOT NULL"
    timestamptz valid_to "NULL"
    timestamptz created_at "NOT NULL"
    timestamptz revoked_at "NULL"
    integer version "оптимістичне блокування"
  }
  device_token {
    uuid installation_id PK "ідентифікатор інсталяції"
    uuid user_id FK "app_user.id"
    push_platform platform "FCM, APNS"
    bytea token_enc "AES-256-GCM"
    bytea token_hash UK "SHA-256"
    timestamptz last_seen_at "NOT NULL"
    timestamptz revoked_at "NULL"
  }
  cgm_connection {
    uuid id PK
    uuid patient_id FK,UK "patient.id"
    cgm_provider provider "DEXCOM"
    bytea access_token_enc "AES-256-GCM"
    bytea refresh_token_enc "AES-256-GCM"
    timestamptz token_expires_at "NOT NULL"
    timestamptz last_record_at "watermark polling"
    cgm_status status "ACTIVE, REAUTH_REQUIRED, DISABLED"
  }
  erasure_request {
    uuid id PK
    uuid patient_id FK "patient.id"
    uuid requested_by FK "app_user.id"
    erasure_status status "REQUESTED, IN_PROGRESS, COMPLETED, FAILED"
    timestamptz requested_at "NOT NULL"
    timestamptz due_at "requested_at + 30 діб"
    timestamptz completed_at "NULL"
  }
  event {
    uuid id PK "eventId, UUIDv7"
    uuid patient_id FK "core.patient, логічний"
    event_type event_type "GLUCOSE, CARBS, INSULIN"
    event_source source "MANUAL, CGM"
    varchar external_id "varchar(64), UK з patient_id, source"
    timestamptz occurred_at "NOT NULL"
    timestamptz received_at "NOT NULL DEFAULT now()"
    varchar patient_tz "IANA, знімок на момент події"
    numeric glucose_mmol "numeric(4,1), 0.6..33.3"
    numeric carbs_xe "numeric(4,1), 0..30"
    numeric insulin_units "numeric(5,2), 0.05..30"
    insulin_type insulin_type "BOLUS, BASAL"
    smallint schema_version "NOT NULL"
    uuid created_by FK "core.app_user, логічний"
    uuid request_id "аудит запису"
  }
  outbox {
    bigint id PK "GENERATED ALWAYS AS IDENTITY"
    uuid event_id FK,UK "event.id"
    varchar topic "glucose.events"
    uuid partition_key "patient_id"
    jsonb payload "NOT NULL"
    jsonb headers "traceparent, schemaVersion"
    timestamptz created_at "NOT NULL"
    timestamptz published_at "NULL до підтвердження acks=all"
    smallint attempts "DEFAULT 0"
  }
  idempotency_key {
    uuid user_id PK "core.app_user, логічний"
    varchar idem_key PK "varchar(64)"
    bytea request_hash "SHA-256 тіла запиту"
    uuid event_id FK "event.id"
    smallint response_status "201"
    jsonb response_body "NOT NULL"
    timestamptz created_at "NOT NULL"
    timestamptz expires_at "created_at + 24 год"
  }
  consumer_inbox {
    varchar consumer_group PK "gamification, reminder"
    uuid event_id PK "логічне посилання на event.id"
    timestamptz processed_at "NOT NULL"
  }
  xp_ledger {
    bigint id PK "IDENTITY"
    uuid patient_id FK "core.patient, логічний"
    uuid event_id "UK з reason, ref_id"
    xp_reason reason "EVENT_LOGGED, STREAK_BONUS, ACHIEVEMENT"
    varchar ref_id "varchar(40), порожній або achievement.id"
    integer xp_delta "CHECK xp_delta ≥ 0"
    timestamptz created_at "NOT NULL"
  }
  daily_activity {
    uuid patient_id PK "core.patient, логічний"
    date local_date PK "дата в patient_tz"
    smallint glucose_count "DEFAULT 0"
    boolean qualified "glucose_count ≥ 4"
  }
  streak {
    uuid patient_id PK "core.patient, логічний"
    integer current_length "DEFAULT 0"
    integer best_length "DEFAULT 0"
    date last_qualified_date "NULL"
    bigint xp_total "денормалізація для Redis"
    integer level "DEFAULT 1"
    integer version "оптимістичне блокування"
    timestamptz updated_at "NOT NULL"
  }
  achievement {
    varchar id PK "код, varchar(40)"
    varchar title "varchar(80)"
    condition_type condition_type "STREAK_DAYS, EVENTS_TOTAL, XP_TOTAL"
    integer threshold "CHECK threshold > 0"
    integer xp_reward "CHECK xp_reward ≥ 0"
    boolean is_active "DEFAULT true"
  }
  patient_achievement {
    uuid patient_id PK "core.patient, логічний"
    varchar achievement_id PK,FK "achievement.id"
    uuid source_event_id "подія-тригер"
    timestamptz awarded_at "NOT NULL"
  }
  reminder_schedule {
    uuid id PK
    uuid patient_id FK "core.patient, логічний"
    reminder_kind kind "GLUCOSE_CHECK, INSULIN, CARBS"
    time local_time "час у patient_tz"
    smallint days_mask "біти 0..6, пн..нд"
    boolean is_active "DEFAULT true"
    integer version "оптимістичне блокування"
    timestamptz updated_at "NOT NULL"
  }
  reminder_instance {
    uuid id PK
    uuid schedule_id FK "reminder_schedule.id"
    uuid patient_id "core.patient, логічний"
    timestamptz due_at "UK з schedule_id"
    reminder_status status "SCHEDULED, SENT, ACKNOWLEDGED, ESCALATED, FAILED, CANCELLED"
    smallint attempts "DEFAULT 0"
    timestamptz sent_at "NULL"
    timestamptz escalated_at "NULL"
    varchar fail_reason "NO_DEVICE, PUSH_FAILED, NULL"
    uuid ack_event_id "NULL"
    integer version "оптимістичне блокування"
  }
  audit_log {
    bigint id PK "IDENTITY, партиції за місяцем"
    timestamptz occurred_at PK "ключ партиціонування"
    uuid user_id "без FK, append-only"
    uuid patient_id "без FK, псевдонім"
    audit_action action "READ_METRICS, READ_COMPANION, WRITE_EVENT, GRANT_CHANGE, ERASURE"
    varchar resource "varchar(128)"
    uuid request_id "NOT NULL"
    char trace_id "char(32), W3C"
    audit_outcome outcome "ALLOWED, DENIED"
  }
```

#### Розподіл таблиць за схемами

| Схема | Сервіс-власник (C4 L2) | Таблиці |
| --- | --- | --- |
| `core` | Auth and Audit Service | `app_user`, `patient`, `guardian_consent`, `access_grant`, `device_token`, `cgm_connection`, `erasure_request` |
| `ingestion` | Ingestion Service, Outbox Relay | `event`, `outbox`, `idempotency_key` |
| `gamification` | Gamification Service | `consumer_inbox`, `xp_ledger`, `daily_activity`, `streak`, `achievement`, `patient_achievement` |
| `reminder` | Reminder Service | `consumer_inbox`, `reminder_schedule`, `reminder_instance` |
| `audit` | Auth and Audit Service | `audit_log` |

Таблиця `consumer_inbox` існує окремо в схемах `gamification` та `reminder` (кожен споживач веде власний журнал оброблених подій).

#### Типи ENUM

| Тип | Значення |
| --- | --- |
| `user_role` | PATIENT, CAREGIVER, CLINICIAN, SERVICE_CGM |
| `glucose_unit` | MMOL_L, MG_DL (лише одиниця відображення; зберігання завжди в ммоль/л) |
| `grant_scope` / `grant_status` | READ_METRICS, WRITE_EVENTS / PENDING, ACTIVE, REVOKED, EXPIRED |
| `event_type` / `event_source` / `insulin_type` | GLUCOSE, CARBS, INSULIN / MANUAL, CGM / BOLUS, BASAL |
| `push_platform` | FCM, APNS |
| `cgm_provider` / `cgm_status` | DEXCOM / ACTIVE, REAUTH_REQUIRED, DISABLED |
| `erasure_status` | REQUESTED, IN_PROGRESS, COMPLETED, FAILED |
| `xp_reason` / `condition_type` | EVENT_LOGGED, STREAK_BONUS, ACHIEVEMENT / STREAK_DAYS, EVENTS_TOTAL, XP_TOTAL |
| `reminder_kind` / `reminder_status` | GLUCOSE_CHECK, INSULIN, CARBS / SCHEDULED, SENT, ACKNOWLEDGED, ESCALATED, FAILED, CANCELLED |
| `audit_action` / `audit_outcome` | READ_METRICS, READ_COMPANION, WRITE_EVENT, GRANT_CHANGE, ERASURE / ALLOWED, DENIED |

### 2.4.2. Специфікація таблиць PostgreSQL

#### `core.app_user` — обліковий запис (дзеркало суб'єкта Keycloak)

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | uuid | PK | UUIDv7, генерується застосунком |
| idp_subject | uuid | NOT NULL, UNIQUE | claim `sub` з Keycloak |
| role | user_role | NOT NULL | роль RBAC |
| display_name_enc | bytea | NULL | ім'я, AES-256-GCM (nonce 12 Б, шифртекст, тег 16 Б) |
| created_at, updated_at | timestamptz | NOT NULL | службові мітки часу |
| deleted_at | timestamptz | NULL | soft delete на період відкликання; фізичне видалення — процедурою erasure |

#### `core.patient` — профіль пацієнта (1:1 з `app_user`)

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | uuid | PK | ідентифікатор пацієнта (`patientId` в API та ключ партиції Kafka) |
| user_id | uuid | FK → `app_user.id`, UNIQUE, ON DELETE CASCADE | зв'язок 1:1 |
| birth_year | smallint | NOT NULL, CHECK (birth_year ≥ 2000) | рік замість повної дати (мінімізація даних, GDPR ст. 5) |
| timezone | varchar(64) | NOT NULL | часовий пояс IANA; перевірка за `pg_timezone_names` у тригері |
| display_unit | glucose_unit | NOT NULL DEFAULT 'MMOL_L' | одиниця відображення в клієнті |
| created_at, updated_at | timestamptz | NOT NULL | службові мітки |
| version | integer | NOT NULL DEFAULT 0 | оптимістичне блокування |

#### `core.guardian_consent` — згода опікуна ([FUN-20](./srs.md#srs-fun-20))

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | uuid | PK | — |
| patient_id | uuid | FK → `patient.id`, ON DELETE CASCADE | дитина |
| caregiver_id | uuid | FK → `app_user.id` | опікун, що надав згоду |
| consent_version | varchar(16) | NOT NULL | версія тексту згоди |
| granted_at | timestamptz | NOT NULL | момент надання |
| revoked_at | timestamptz | NULL | момент відкликання |

UNIQUE (patient_id, caregiver_id) WHERE revoked_at IS NULL.

#### `core.access_grant` — доступ опікуна або лікаря ([FUN-17](./srs.md#srs-fun-17))

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | uuid | PK | — |
| patient_id | uuid | FK → `patient.id`, ON DELETE CASCADE | власник даних |
| grantee_id | uuid | FK → `app_user.id` | отримувач доступу |
| scopes | grant_scope[] | NOT NULL, CHECK (cardinality(scopes) ≥ 1) | READ_METRICS, WRITE_EVENTS |
| status | grant_status | NOT NULL | стан доступу |
| valid_from | timestamptz | NOT NULL | початок дії |
| valid_to | timestamptz | NULL, CHECK (valid_to > valid_from) | кінець дії |
| created_at, revoked_at | timestamptz | NOT NULL / NULL | службові мітки |
| version | integer | NOT NULL DEFAULT 0 | оптимістичне блокування |

UNIQUE (patient_id, grantee_id) WHERE status = 'ACTIVE'.

#### `core.device_token` — push-токен інсталяції застосунку

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| installation_id | uuid | PK | ідентифікатор інсталяції (шлях `PUT /v1/devices/{installationId}`) |
| user_id | uuid | FK → `app_user.id`, ON DELETE CASCADE | власник пристрою |
| platform | push_platform | NOT NULL | FCM або APNS |
| token_enc | bytea | NOT NULL | токен, AES-256-GCM |
| token_hash | bytea | NOT NULL, UNIQUE, CHECK (octet_length = 32) | SHA-256 для пошуку без розшифрування |
| last_seen_at | timestamptz | NOT NULL | останнє оновлення |
| revoked_at | timestamptz | NULL | встановлюється при відповіді UNREGISTERED |

#### `core.cgm_connection` — підключення до Dexcom API ([FUN-19](./srs.md#srs-fun-19))

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | uuid | PK | — |
| patient_id | uuid | FK → `patient.id`, UNIQUE, ON DELETE CASCADE | одне підключення на пацієнта |
| provider | cgm_provider | NOT NULL | DEXCOM |
| access_token_enc, refresh_token_enc | bytea | NOT NULL | OAuth 2.0 токени, AES-256-GCM |
| token_expires_at | timestamptz | NOT NULL | для завчасного оновлення токена |
| last_record_at | timestamptz | NULL | watermark: час останнього отриманого запису |
| status | cgm_status | NOT NULL | REAUTH_REQUIRED після відмови refresh |

#### `core.erasure_request` — запит на видалення ([FUN-21](./srs.md#srs-fun-21))

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | uuid | PK | — |
| patient_id | uuid | FK → `patient.id`, ON DELETE SET NULL | предмет видалення |
| requested_by | uuid | FK → `app_user.id` | опікун |
| status | erasure_status | NOT NULL | стан процедури |
| requested_at | timestamptz | NOT NULL | момент запиту |
| due_at | timestamptz | NOT NULL | requested_at + 30 діб (обчислює застосунок) |
| completed_at | timestamptz | NULL | підтвердження видалення з PostgreSQL, TimescaleDB, Redis |

#### `ingestion.event` — журнал подій (джерело істини, [ADR-001](./adr/0001-choice-of-technology.md))

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | uuid | PK | eventId, UUIDv7 |
| patient_id | uuid | NOT NULL, логічний FK | ключ партиції Kafka |
| event_type | event_type | NOT NULL | тип показника |
| source | event_source | NOT NULL, CHECK ((source = 'CGM') = (external_id IS NOT NULL)) | джерело |
| external_id | varchar(64) | NULL | ідентифікатор запису Dexcom |
| occurred_at | timestamptz | NOT NULL | момент виміру |
| received_at | timestamptz | NOT NULL DEFAULT now() | момент прийому (для [NFR-PERF-03](./srs.md#srs-nfr-perf-03)) |
| patient_tz | varchar(64) | NOT NULL | знімок часового поясу на момент події (для streak) |
| glucose_mmol | numeric(4,1) | CHECK (glucose_mmol BETWEEN 0.6 AND 33.3) | ммоль/л |
| carbs_xe | numeric(4,1) | CHECK (carbs_xe BETWEEN 0 AND 30) | ХО |
| insulin_units | numeric(5,2) | CHECK (insulin_units BETWEEN 0.05 AND 30) | од. |
| insulin_type | insulin_type | NULL | BOLUS, BASAL |
| schema_version | smallint | NOT NULL | версія схеми payload |
| created_by | uuid | NOT NULL, логічний FK | автор запису (пацієнт, опікун або SERVICE_CGM) |
| request_id | uuid | NOT NULL | кореляція з аудитом і трасуванням |

CHECK `ck_event_payload`: для кожного `event_type` заповнене рівно одне значення показника (GLUCOSE → glucose_mmol; CARBS → carbs_xe; INSULIN → insulin_units і insulin_type), інші — NULL. UNIQUE (patient_id, source, external_id) WHERE external_id IS NOT NULL.

#### `ingestion.outbox` — transactional outbox ([FUN-05](./srs.md#srs-fun-05), [FUN-06](./srs.md#srs-fun-06))

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id | bigint | PK, GENERATED ALWAYS AS IDENTITY | порядок публікації |
| event_id | uuid | FK → `event.id`, UNIQUE, ON DELETE CASCADE | один запис outbox на подію |
| topic | varchar(64) | NOT NULL | `glucose.events` |
| partition_key | uuid | NOT NULL | patient_id |
| payload | jsonb | NOT NULL | тіло повідомлення Kafka |
| headers | jsonb | NOT NULL | traceparent, schemaVersion |
| created_at | timestamptz | NOT NULL | — |
| published_at | timestamptz | NULL | встановлюється після acks=all |
| attempts | smallint | NOT NULL DEFAULT 0 | кількість спроб публікації |

Опубліковані записи старші 24 год видаляються пакетами по 5000 рядків.

#### `ingestion.idempotency_key` — ключі ідемпотентності ([FUN-04](./srs.md#srs-fun-04))

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| user_id, idem_key | uuid, varchar(64) | PK (user_id, idem_key) | ключ унікальний у межах користувача |
| request_hash | bytea | NOT NULL, CHECK (octet_length = 32) | SHA-256 канонізованого тіла |
| event_id | uuid | FK → `event.id`, NULL до UpdateIdem у тій самій транзакції | створена подія |
| response_status, response_body | smallint, jsonb | NULL до UpdateIdem | збережена відповідь для повтору |
| created_at, expires_at | timestamptz | NOT NULL | expires_at = created_at + 24 год |

#### `gamification.*` та `reminder.*`

| Таблиця | Ключові поля та обмеження | Призначення |
| --- | --- | --- |
| consumer_inbox | PK (consumer_group, event_id); зберігання 30 діб (> retention Kafka 7 діб) | ідемпотентність споживача: повторна доставка не змінює стан |
| xp_ledger | UNIQUE (event_id, reason, ref_id); xp_delta CHECK ≥ 0; ref_id NOT NULL DEFAULT '' | журнал нарахувань XP, [FUN-08](./srs.md#srs-fun-08) |
| daily_activity | PK (patient_id, local_date); glucose_count CHECK ≥ 0 | лічильник подій глюкози за добу пацієнта, [FUN-09](./srs.md#srs-fun-09) |
| streak | PK patient_id; version для оптимістичного блокування | поточний і найкращий streak, xp_total, level |
| achievement | PK id CHECK (id ~ '^[A-Z0-9_]{3,40}$'); threshold CHECK > 0 | каталог досягнень |
| patient_achievement | PK (patient_id, achievement_id) | присвоєння не більше одного разу, [FUN-10](./srs.md#srs-fun-10) |
| reminder_schedule | days_mask CHECK (days_mask BETWEEN 1 AND 127); version | розклад нагадувань у локальному часі пацієнта |
| reminder_instance | UNIQUE (schedule_id, due_at); status; attempts; fail_reason; version | конкретне нагадування, ескалація [FUN-15](./srs.md#srs-fun-15) |

#### `audit.audit_log` — аудит-журнал ([FUN-18](./srs.md#srs-fun-18))

| Поле | Тип | Обмеження | Опис |
| --- | --- | --- | --- |
| id, occurred_at | bigint, timestamptz | PK (id, occurred_at); PARTITION BY RANGE (occurred_at), місячні партиції | ключ партиціонування входить у PK |
| user_id, patient_id | uuid | NOT NULL, без FK | псевдонімізовані ідентифікатори зберігаються після видалення профілю |
| action, outcome | audit_action, audit_outcome | NOT NULL | дія та результат авторизації |
| resource | varchar(128) | NOT NULL | шаблон шляху API |
| request_id | uuid | NOT NULL | X-Request-Id |
| trace_id | char(32) | NULL | W3C trace-id |

Append-only: для ролі сервісу виконано `REVOKE UPDATE, DELETE`. Зберігання — 12 місяців (`DROP PARTITION`), параметр конфігурується.

### <a id="erd-timescaledb"></a>2.4.3. Read-модель TimescaleDB

```mermaid
erDiagram
  glucose_reading ||--o{ glucose_hourly : "continuous aggregate"
  glucose_reading {
    uuid event_id PK "UK разом із ts"
    timestamptz ts PK "вимір партиціонування, chunk 7 діб"
    uuid patient_id "логічний FK core.patient, segmentby"
    numeric value_mmol "numeric(4,1)"
    event_source source "MANUAL, CGM"
  }
  treatment_event {
    uuid event_id PK "UK разом із ts"
    timestamptz ts PK "chunk 30 діб"
    uuid patient_id "логічний FK core.patient"
    event_type kind "CARBS, INSULIN"
    numeric carbs_xe "numeric(4,1), NULL"
    numeric insulin_units "numeric(5,2), NULL"
    insulin_type insulin_type "BOLUS, BASAL, NULL"
  }
  glucose_hourly {
    uuid patient_id PK
    timestamptz bucket PK "time_bucket 1 год, UTC"
    integer n "кількість вимірів"
    integer n_in_range "3.9 ≤ v ≤ 10.0"
    integer n_below "v < 3.9"
    integer n_above "v > 10.0"
    numeric sum_v "Σv"
    numeric sum_v2 "Σv², для CV"
    numeric min_v
    numeric max_v
  }
```

| Об'єкт | Параметри | Обґрунтування |
| --- | --- | --- |
| glucose_reading (hypertable) | chunk_time_interval 7 діб; UNIQUE (event_id, ts); компресія після 30 діб, segmentby patient_id, orderby ts DESC | вставка `INSERT … ON CONFLICT DO NOTHING` робить Projection ідемпотентним; унікальний індекс hypertable зобов'язаний містити стовпець часу |
| treatment_event (hypertable) | chunk_time_interval 30 діб; UNIQUE (event_id, ts) | ХО та інсулін мають на два порядки менший обсяг, ніж CGM |
| glucose_hourly (continuous aggregate) | refresh кожні 5 хв; start_offset 3 доби; end_offset 5 хв | запізнілі події (до 3 діб) перераховуються; бюджет [NFR-PERF-03](./srs.md#srs-nfr-perf-03) не зачіпається, бо сирі дані доступні одразу |

Добові значення тренду обчислюються на запит із glucose_hourly: `time_bucket('1 day', bucket, timezone => patient_tz)`. Для 90 діб це не більше 2160 рядків на пацієнта.

Формули метрик ([FUN-13](./srs.md#srs-fun-13)), де N = Σn, S1 = Σsum_v, S2 = Σsum_v2 за період:

- TIR := Σn_in_range / N · 100; TBR := Σn_below / N · 100; TAR := Σn_above / N · 100;
- Mean := S1 / N;
- SD := √((S2 − S1² / N) / (N − 1)); CV := SD / Mean · 100 (обчислюється лише при N ≥ 2);
- Coverage := N / (Тривалість періоду, хв / 5) · 100.

### 2.4.4. Структура ключів Redis

| Ключ | Тип | Поля | TTL | Запис / читання |
| --- | --- | --- | --- | --- |
| `companion:{patientId}` | HASH | level, xp_total, xp_to_next, streak_current, streak_best, last_qualified_date, today_count, required_per_day, timezone, mood, recent_achievements (JSON, ≤ 10), version, updated_at | 30 діб від останнього запису | Gamification (Lua-скрипт: запис лише при version > збереженої); BFF (HGETALL) |
| `rl:{sub}` | ZSET | часові мітки запитів у мс (score = member) | 60 с | RateLimitMiddleware Ingestion та ThrottlerGuard BFF: ZREMRANGEBYSCORE (now − 60 с), ZCARD, ZADD в одному Lua-скрипті; ZCARD ≥ 100 → 429 ([NFR-SEC-03](./srs.md#srs-nfr-sec-03) v1.2) |

Політика пам'яті volatile-lru; персистентність AOF everysec. Redis не є джерелом істини: при відсутності ключа BFF читає знімок із репліки PostgreSQL (схема `gamification`) і повторно заповнює кеш. Цей набір ключів є базою для [NFR-PERF-05](./srs.md#srs-nfr-perf-05).

### 2.4.5. План індексування

| Таблиця | Індекс | Тип | Запит, що обслуговується |
| --- | --- | --- | --- |
| event | PK (id), UUIDv7 | B-Tree | монотонні ключі: вставка в кінець індексу без масових розщеплень сторінок, на відміну від UUIDv4 |
| event | (patient_id, occurred_at DESC) | B-Tree | історія пацієнта, процедура видалення |
| event | UNIQUE (patient_id, source, external_id) WHERE external_id IS NOT NULL | B-Tree, частковий | дедуплікація CGM ([FUN-19](./srs.md#srs-fun-19)) |
| outbox | (id) WHERE published_at IS NULL | B-Tree, частковий | `SELECT … ORDER BY id LIMIT 500 FOR UPDATE SKIP LOCKED` в Outbox Relay; розмір індексу пропорційний лише кількості неопублікованих записів |
| idempotency_key | PK (user_id, idem_key); (expires_at) | B-Tree | перевірка ключа; пакетне очищення |
| access_grant | UNIQUE (patient_id, grantee_id) WHERE status = 'ACTIVE'; (grantee_id) WHERE status = 'ACTIVE' | B-Tree, часткові | Authorize; список пацієнтів лікаря |
| device_token | UNIQUE (token_hash); (user_id) WHERE revoked_at IS NULL | B-Tree | реєстрація; ListNotificationTargets |
| xp_ledger | UNIQUE (event_id, reason, ref_id); (patient_id) INCLUDE (xp_delta) | B-Tree | ідемпотентність; SumXP через index-only scan |
| reminder_instance | (due_at) WHERE status = 'SCHEDULED'; (sent_at) WHERE status = 'SENT' | B-Tree, часткові | вибірки алгоритму [2.6.3](#alg-reminder) |
| audit_log | BRIN (occurred_at); (patient_id, occurred_at) | BRIN; B-Tree | append-only дані фізично впорядковані за часом, BRIN на 2–3 порядки менший за B-Tree; запит «хто звертався до даних пацієнта» |
| glucose_reading | (patient_id, ts DESC) у кожному chunk | B-Tree | діапазонні запити BFF |
| glucose_hourly | (patient_id, bucket DESC) | B-Tree | [NFR-PERF-04](./srs.md#srs-nfr-perf-04) (p95 ≤ 150 мс) |

Не застосовуються: GIN (payload jsonb не фільтрується за вмістом), Hash (B-Tree покриває рівність і підтримує UNIQUE), векторні HNSW/IVF (у системі відсутні ембедінги).

#### Обґрунтування типів

- `uuid` (16 Б) замість `varchar(36)` (37 Б): менший розмір індексів, коректне порівняння. UUIDv7 генерується застосунком (у PostgreSQL 16 відсутня вбудована функція).
- `numeric(p,s)` замість `real` / `double precision`: точне десяткове значення доз без похибки IEEE 754; діапазони контролюються CHECK.
- `timestamptz` замість `timestamp` або `date`: абсолютний момент у UTC; локальна дата обчислюється з patient_tz.
- ENUM-типи замість `varchar`: 4 Б на значення, обмеження домену; нове значення додається `ALTER TYPE … ADD VALUE` без перезапису таблиці.
- `bytea` для шифртексту; `jsonb` для payload outbox (перевірка синтаксису при вставці).
- Технічні поля: created_at / updated_at; deleted_at лише в app_user (решта сутностей видаляється фізично згідно з GDPR ст. 17); version для оптимістичного блокування в patient, access_grant, streak, reminder_schedule, reminder_instance.

## <a id="section-2-5"></a>2.5. Специфікація міжсервісних контрактів (API)

Підхід API-First Design: контракт фіксується до реалізації та є джерелом для генерації серверних стабів (oapi-codegen для Go Fiber, NestJS DTO) і клієнтського SDK (openapi-generator, typescript-fetch для React Native).

Деталізовану специфікацію ендпоінтів у форматі OpenAPI 3.0 зафіксовано у файлі [openapi.yaml](./api/openapi.yaml); внутрішній gRPC-контракт Auth and Audit Service (proto3) — у файлі [authz.proto](./api/authz.proto).

**Контейнери, між якими реалізовано інтерфейси ([C4 L2](#diagram-level2))**

| Інтерфейс | Споживач → Постачальник | Протокол | Ендпоінт / метод | SRS |
| --- | --- | --- | --- | --- |
| [openapi.yaml](./api/openapi.yaml) | Mobile App → API Gateway (Kong) → Ingestion Service | REST / HTTPS | `POST /v1/events` | [FUN-01…05](./srs.md#srs-fun-01) |
| [openapi.yaml](./api/openapi.yaml) | CGM Adapter → Ingestion Service (service JWT, роль SERVICE_CGM) | REST / HTTP | `POST /v1/events` | [FUN-19](./srs.md#srs-fun-19) |
| [openapi.yaml](./api/openapi.yaml) | Mobile App → Kong → BFF Service | REST / HTTPS | `GET /v1/patients/{patientId}/companion` | [FUN-12](./srs.md#srs-fun-12) |
| [openapi.yaml](./api/openapi.yaml) | Mobile App → Kong → BFF Service | REST / HTTPS | `GET /v1/patients/{patientId}/metrics/glucose-summary` | [FUN-13](./srs.md#srs-fun-13) |
| [openapi.yaml](./api/openapi.yaml) | Mobile App → Kong → Auth and Audit Service | REST / HTTPS | `PUT /v1/devices/{installationId}` | [FUN-14](./srs.md#srs-fun-14) |
| [authz.proto](./api/authz.proto) | Ingestion, BFF → Auth and Audit Service | gRPC / HTTP/2 | `Authorize`, `WriteAuditRecord` | [FUN-17](./srs.md#srs-fun-17), [FUN-18](./srs.md#srs-fun-18) |
| [authz.proto](./api/authz.proto) | Reminder Service → Auth and Audit Service | gRPC / HTTP/2 | `ListNotificationTargets` | [FUN-14](./srs.md#srs-fun-14), [FUN-15](./srs.md#srs-fun-15) |

**Критичний бізнес-сценарій:** реєстрація показника з гарантією «рівно один запис» при повторах мережі (Idempotency-Key, 201 → 200 Idempotent-Replayed) → асинхронна обробка → читання стану компаньйона та метрик за правами RBAC/ABAC.

### 2.5.1. Ключові рішення контракту

- Ідентичність користувача береться лише з JWT (claim `sub`); тіло запиту не містить userId. `patientId` передається явно й перевіряється AccessPolicyGuard (захист від BOLA, OWASP API1).
- Подія описана через `oneOf` + `discriminator` (eventType): типізовані поля glucoseMmolL, carbsXe, insulinUnits замість рядкового value.
- Розмежування кодів: 400 — синтаксично некоректний запит; 422 — порушення схеми, діапазону або періоду ([FUN-02](./srs.md#srs-fun-02), [FUN-03](./srs.md#srs-fun-03)); 409 — запит із тим самим ключем ще обробляється; 413 — тіло більше 1 КБ.
- Формат помилок RFC 9457 (`application/problem+json`) з полями code, requestId та errors[].pointer (JSON Pointer).
- Схема безпеки `bearerAuth` (JWT RS256, [NFR-SEC-01](./srs.md#srs-nfr-sec-01)); 429 з `Retry-After` і `RateLimit-*` ([NFR-SEC-03](./srs.md#srs-nfr-sec-03)); 503 з `Retry-After` для недоступних залежностей.

### 2.5.2. Матриця обробки помилок (4xx/5xx) та gRPC-контракт

| Код | code (RFC 9457) | POST /v1/events | GET companion | GET glucose-summary | PUT devices |
| --- | --- | --- | --- | --- | --- |
| 400 | MALFORMED_REQUEST, IDEMPOTENCY_KEY_MISSING | ✓ | ✓ | ✓ | ✓ |
| 401 | TOKEN_INVALID | ✓ | ✓ | ✓ | ✓ |
| 403 | ACCESS_DENIED | ✓ | ✓ | ✓ | — |
| 404 | PATIENT_NOT_FOUND | — | ✓ | ✓ | — |
| 409 | IDEMPOTENCY_IN_PROGRESS | ✓ | — | — | — |
| 413 / 415 | PAYLOAD_TOO_LARGE / UNSUPPORTED_MEDIA_TYPE | ✓ | — | — | — |
| 422 | VALIDATION_FAILED, IDEMPOTENCY_KEY_REUSED, INVALID_PERIOD | ✓ | — | ✓ | ✓ |
| 429 | RATE_LIMITED | ✓ | ✓ | ✓ | ✓ |
| 500 | INTERNAL_ERROR | ✓ | ✓ | ✓ | ✓ |
| 503 | DEPENDENCY_UNAVAILABLE | ✓ | ✓ | ✓ | — |

**gRPC-контракт [authz.proto](./api/authz.proto)** (пакет `glucobuddy.authz.v1`, сервіс `AuthorizationService`) реалізує ребро C4 L2 «BFF → Auth and Audit: gRPC / HTTP/2» та GrpcPolicyClient із [C4 L3](#diagram-level3) Ingestion Service. Статуси помилок: INVALID_ARGUMENT, UNAUTHENTICATED, PERMISSION_DENIED, UNAVAILABLE, DEADLINE_EXCEEDED.

**Валідація:** YAML розібрано парсером без помилок; усі посилання `$ref` розв'язуються; кожна операція має 2xx та повний набір 4xx/5xx. Генерація стабів: `oapi-codegen -generate fiber,types` (Ingestion), `buf generate` (authz.proto).

### <a id="api-topology"></a>2.5.3. Карта інтерфейсних маршрутів системи

Зовнішній периметр — Kong (`https://localhost:8443`). Внутрішні маршрути (gRPC, `/healthz`, `/metrics`) не публікуються на Gateway і доступні лише в мережі Docker backend. Матриця відповідає [openapi.yaml](./api/openapi.yaml) версії 1.1.0 (додано API-REQ-02 з пагінацією) та [authz.proto](./api/authz.proto).

| ID маршруту | Метод / RPC | Шлях (URI) | Вхідні параметри / Payload | Призначення та контейнер-обробник | Доступ |
| --- | --- | --- | --- | --- | --- |
| API-REQ-01 | POST | `/v1/events` | Header: Authorization (Bearer JWT), Idempotency-Key (string 16…64, `^[A-Za-z0-9_-]+$`). Body (≤ 1 КБ): EventCreateRequest — oneOf GlucoseEvent / CarbsEvent / InsulinEvent; patientId (uuid), eventType (enum), occurredAt (date-time), source (enum), externalId (string ≤ 64), schemaVersion (1), glucoseMmolL (number 0.6…33.3) / carbsXe (0…30) / insulinUnits (0.05…30) + insulinType | Реєстрація показника; Ingestion Service (Go, Fiber). 201 / 200 (повтор) / 400, 401, 403, 409, 413, 415, 422, 429, 500, 503 | PATIENT (власний patientId), CAREGIVER (grant WRITE_EVENTS), SERVICE_CGM |
| API-REQ-02 | GET | `/v1/patients` | Query: limit (integer 1…100, default 20), cursor (string ≤ 128, `^[A-Za-z0-9_-]+$`) | Перелік доступних пацієнтів (власний профіль або активні AccessGrant), keyset-пагінація; Auth and Audit Service (NestJS). 200 / 400, 401, 422, 429, 500, 503 | Будь-яка автентифікована роль; результат фільтрується за sub |
| API-REQ-03 | GET | `/v1/patients/{patientId}/companion` | Path: patientId (uuid). Header: If-None-Match (string ≤ 64) | Стан компаньйона, XP, streak; BFF Service (NestJS). 200 + ETag / 304 / 400, 401, 403, 404, 429, 500, 503 | PATIENT (власний), CAREGIVER (grant READ_METRICS) |
| API-REQ-04 | GET | `/v1/patients/{patientId}/metrics/glucose-summary` | Path: patientId (uuid). Query: from, to (date-time, 1 доба ≤ to − from ≤ 90 діб), bucket (HOUR ≤ 14 діб / DAY) | TIR, TBR, TAR, Mean, CV, тренд ≤ 336 інтервалів; BFF Service. 200 / 400, 401, 403, 404, 422, 429, 500, 503 | PATIENT, CAREGIVER, CLINICIAN (grant READ_METRICS) |
| API-REQ-05 | PUT | `/v1/devices/{installationId}` | Path: installationId (uuid). Body (≤ 8 КБ, additionalProperties: false): platform (FCM / APNS), pushToken (string 32…4096), appVersion (semver) | Реєстрація push-токена; Auth and Audit Service. 204 / 400, 401, 422, 429, 500 | Будь-яка автентифікована роль; власник = sub |
| API-REQ-06 | GET, POST | `/auth/realms/glucobuddy/protocol/openid-connect/{auth, token, certs}` | Authorization Code + PKCE (code_challenge S256); refresh_token grant | Видача та оновлення токенів, JWKS; Keycloak через Kong | Публічний (brute-force detection Keycloak) |
| API-RPC-01 | rpc | `glucobuddy.authz.v1.AuthorizationService/Authorize` | AuthorizeRequest: subject_id, patient_id (string uuid), action (enum Action), request_id | Рішення RBAC/ABAC; Auth and Audit Service; дедлайн 200 мс | Service JWT: Ingestion, BFF |
| API-RPC-02 | rpc | `…/WriteAuditRecord` | WriteAuditRecordRequest: user_id, patient_id, action, resource, request_id, trace_id, outcome, occurred_at | Запис audit_log; дедлайн 300 мс | Service JWT: BFF, Ingestion |
| API-RPC-03 | rpc | `…/ListNotificationTargets` | ListNotificationTargetsRequest: patient_id, include_caregivers (bool) | Цільові пристрої для push; дедлайн 1 с | Service JWT: Reminder |

**Правила периметра Kong (`kong.yml`).**

| Політика | Значення | Плагін Kong OSS |
| --- | --- | --- |
| Протокол | Лише HTTPS (TLS 1.2+); HTTP → 426; Strict-Transport-Security: max-age=31536000 | route protocols: [https], response-transformer |
| Max Body Size | `/v1/events` — 1 КБ; `/v1/devices` — 8 КБ; GET — без тіла | request-size-limiting (size_unit: kilobytes) |
| Rate limiting (периметр) | 600 запитів/хв на IP, fixed window; 20 запитів/хв на IP для `/auth/…/token` | rate-limiting (limit_by: ip) |
| Rate limiting (користувач) | 100 запитів/хв на sub, sliding window у Redis ([SRS-NFR-SEC-03](./srs.md#srs-nfr-sec-03), v1.2) | RateLimitMiddleware у сервісах (Kong OSS не підтримує sliding window) |
| CORS | Заборонено: браузерні origin не обслуговуються, клієнт — нативний застосунок; плагін cors вимкнено, preflight OPTIONS → 405 | — |
| Заголовки | Authorization, Idempotency-Key не логуються; X-Request-Id генерується, якщо відсутній | correlation-id, file-log з фільтром заголовків |

### 2.5.4. Наскрізні потоки даних (Data Flows)

**DF-01. Реєстрація показника (API-REQ-01).**

1. Mobile App серіалізує EventCreateRequest (≤ 1 КБ), додає Authorization: Bearer (токен із Keychain/Keystore) та Idempotency-Key і надсилає HTTPS `POST /v1/events`.
2. Kong: термінація TLS 1.2+; request-size-limiting відхиляє тіло понад 1 КБ (413) до передачі в сервіс; rate-limiting за IP (600/хв); correlation-id додає X-Request-Id; маршрут у мережу backend (HTTP).
3. Ingestion: JWTAuthMiddleware перевіряє підпис RS256 за кешованим JWKS, iss, aud, exp (допуск розбіжності годинника 30 с); RateLimitMiddleware — 100/хв на sub (ZSET у Redis, при недоступності Redis — локальний лічильник інстансу); AccessPolicyGuard порівнює patientId із тіла з рішенням Authorize (захист від BOLA/IDOR); ValidationMiddleware — strict decoding (DisallowUnknownFields), діапазони.
4. Ingestion → PostgreSQL: одна транзакція з параметризованими запитами pgx ($1…$n): idempotency_key, event, outbox. Відповідь 201.
5. Outbox Relay → Kafka: топік `glucose.events`, key = patientId, acks = all, заголовок traceparent.
6. Kafka → Projection (TimescaleDB), Gamification (PostgreSQL + Redis), Reminder (PostgreSQL). Наскрізний traceId з кроку 2 присутній у журналах усіх сервісів ([SRS-NFR-MNT-02](./srs.md#srs-nfr-mnt-02)).

**DF-02. Читання метрик (API-REQ-04).**

1. Mobile App: HTTPS `GET /v1/patients/{patientId}/metrics/glucose-summary?from=…&to=…&bucket=DAY`. Параметри запиту не містять персональних даних і токенів; patientId є UUIDv7 без семантики.
2. Kong: TLS, rate-limiting за IP, маршрут до BFF.
3. BFF: JwtAuthGuard (RS256) → ThrottlerGuard (100/хв на sub, Redis) → ValidationPipe (whitelist, forbidNonWhitelisted, transform; перевірка періоду 1…90 діб) → PatientAccessGuard: gRPC Authorize(sub, patientId, READ_METRICS); allowed = false → 403 без розкриття існування пацієнта.
4. BFF → TimescaleDB (роль `bff_ro`, лише SELECT): агрегування glucose_hourly з `time_bucket('1 day', bucket, timezone => patient_tz)`; обчислення TIR, Mean, CV.
5. BFF → Auth and Audit: WriteAuditRecord (outcome = ALLOWED); помилка запису аудиту → 503 (fail-closed).
6. Відповідь 200 application/json, Cache-Control: no-store (медичні дані не кешуються проміжними вузлами).

**DF-03. Перелік пацієнтів (API-REQ-02, пагінація).**

1. Mobile App: `GET /v1/patients?limit=20`.
2. Auth and Audit: вибірка з core.access_grant JOIN core.patient за grantee_id = sub і status = 'ACTIVE' плюс власний профіль; сортування (created_at, id); LIMIT limit + 1.
3. Якщо повернено limit + 1 рядків, nextCursor := base64url(created_at, id) останнього елемента. Курсор не містить персональних даних; підробка курсору лише зміщує вибірку в межах уже дозволених рядків; некоректний курсор → 422 (INVALID_CURSOR).
4. Поле displayName розшифровується (AES-256-GCM) лише для рядків, доступних користувачу.

**DF-04. Синхронізація CGM (CGM Adapter → API-REQ-01).**

1. CGM Adapter кожні 15 хв звертається лише до хоста Dexcom API з allowlist (захист від SSRF) з OAuth 2.0 access-токеном із core.cgm_connection.
2. Для кожного запису з часом пізніше last_record_at — `POST /v1/events` напряму до Ingestion (мережа backend) із service JWT (роль SERVICE_CGM), source = CGM, externalId = ідентифікатор запису Dexcom, Idempotency-Key = SHA-256(patientId, externalId) у hex (64 символи).
3. Дублікати відхиляються UNIQUE (patient_id, source, external_id) → 200 з eventId першої події; last_record_at оновлюється після успішної відповіді.

## <a id="section-2-6"></a>2.6. Моделювання логіки критичних вузлів

Алгоритмізація трьох критичних вузлів на мікрорівні. Вхід: компоненти [C4 L3](#diagram-level3), схема даних [2.4](#section-2-4), контракти [2.5](#section-2-5).

### Правила оформлення (нормоконтроль)

| Елемент | Правило |
| --- | --- |
| Присвоювання | Виключно `:=`; символ `=` — лише порівняння в блоці «рішення» |
| Логічні зв'язки | `AND`, `OR`, `NOT` великими літерами; логічні константи `TRUE`, `FALSE`, `NULL` |
| Відношення | `=`, `≠`, `≤`, `≥`, `>`; потужність множини — `Length(X)` |
| Індекси | `Cat[i]`, `Due[k]`, `T[j]`, `Sent[m]`; індексація з 0 |
| Блоки (ГОСТ 19.701-90 / ISO 5807:1985) | Термінатор `([ ])`; Процес `[ ]`; Рішення `{ }`; Дані (ввід/вивід) `[/ /]`; Наперед визначений процес `[[ ]]`; цикл — ромб із зворотним зв'язком |

| № | Алгоритм | Компонент | SRS |
| --- | --- | --- | --- |
| [2.6.1](#alg-ingest) | Ідемпотентний прийом події з атомарним записом outbox | Ingestion Service, IngestEventUseCase | [FUN-01…05](./srs.md#srs-fun-01), [FUN-19](./srs.md#srs-fun-19) |
| [2.6.2](#alg-gamification) | Ідемпотентна обробка події гейміфікації (XP, streak, Achievements) з DLQ | Gamification Service, Kafka consumer | [FUN-08…11](./srs.md#srs-fun-08), [NFR-REL-02](./srs.md#srs-nfr-rel-02) |
| [2.6.3](#alg-reminder) | Доставка нагадувань та ескалація опікуну | Reminder Service, планувальник | [FUN-14](./srs.md#srs-fun-14), [FUN-15](./srs.md#srs-fun-15) |

### <a id="alg-ingest"></a>2.6.1. Алгоритм ідемпотентного прийому події (IngestEvent)

**Вхід:** Body (JSON), Key (Idempotency-Key), UserId (sub з JWT), RequestId. **Вихід:** HTTP-статус і тіло відповіді за [openapi.yaml](./api/openapi.yaml).

1. Якщо Body = NULL OR Size(Body) > 1024 OR NOT IsJSON(Body), то вивід 413 (розмір) або 400 MALFORMED_REQUEST; кінець.
2. Якщо Key = NULL OR NOT (16 ≤ Length(Key) ≤ 64), то вивід 400 IDEMPOTENCY_KEY_MISSING; кінець.
3. Errors := ValidateSchemaAndRanges(Body). Якщо Length(Errors) > 0, то вивід 422 VALIDATION_FAILED, Errors; кінець.
4. Якщо Authorize(UserId, Body.PatientId, WRITE_EVENTS) = FALSE, то вивід 403 ACCESS_DENIED; кінець.
5. Hash := SHA256(Canonical(Body)); Attempt := 0.
6. Tx := BeginTx(lock_timeout := 2 с); Ins := InsertIdem(Tx, UserId, Key, Hash) ON CONFLICT DO NOTHING.
7. Якщо Ins.Rows = 0, то Old := SelectIdem(Tx, UserId, Key), Rollback(Tx); якщо Old.Hash ≠ Hash, то вивід 422 IDEMPOTENCY_KEY_REUSED, інакше вивід 200, Old.Response, Idempotent-Replayed := TRUE; кінець.
8. EventId := UUIDv7(); PatientTz := GetPatientTimezone(Body.PatientId); Ev := Map(Body, EventId, RequestId, PatientTz).
9. Err := InsertEvent(Tx, Ev); Err := InsertOutbox(Tx, EventId, PartitionKey := Ev.PatientId, Payload := Ev); Resp := Accepted(Ev); Err := UpdateIdem(Tx, UserId, Key, 201, Resp); Err := Commit(Tx).
10. Якщо Err = NULL, то вивід 201, Resp; кінець.
11. Rollback(Tx). Якщо Err = UniqueViolation(patient_id, source, external_id), то Ex := SelectEventByExternalId(Ev.PatientId, CGM, Ev.ExternalId), вивід 200, Accepted(Ex).
12. Якщо Err = LockTimeout, то вивід 409 IDEMPOTENCY_IN_PROGRESS, Retry-After := 1.
13. Якщо IsTransient(Err) = TRUE AND Attempt ≤ 2, то Attempt := Attempt + 1, затримка 50 · 2^Attempt мс, перехід до кроку 6; інакше вивід 503 DEPENDENCY_UNAVAILABLE.

Примітка: Err у кроці 10 — перша ненульова помилка операцій кроку 9 (наступні операції після помилки не виконуються). IsTransient(Err) = TRUE для SQLSTATE 40001, 40P01 та класу 08.

```mermaid
flowchart TD
  S(["Початок: IngestEvent"])
  IN[/"Ввід: Body, Key, UserId, RequestId"/]
  C0{"Body = NULL OR Size(Body) > 1024 OR NOT IsJSON(Body)"}
  E0[/"Вивід: 413, якщо Size(Body) > 1024, інакше 400 MALFORMED_REQUEST"/]
  C1{"Key = NULL OR NOT (16 ≤ Length(Key) ≤ 64)"}
  E1[/"Вивід: 400, code := IDEMPOTENCY_KEY_MISSING"/]
  V["Errors := ValidateSchemaAndRanges(Body)"]
  C2{"Length(Errors) > 0"}
  E2[/"Вивід: 422, code := VALIDATION_FAILED, Errors"/]
  AU{"Authorize(UserId, Body.PatientId, WRITE_EVENTS) = TRUE"}
  E3[/"Вивід: 403, code := ACCESS_DENIED"/]
  H["Hash := SHA256(Canonical(Body))"]
  A0["Attempt := 0"]
  TX["Tx := BeginTx(lock_timeout := 2 с)"]
  I1["Ins := InsertIdem(Tx, UserId, Key, Hash) ON CONFLICT DO NOTHING"]
  C3{"Ins.Rows = 0"}
  SEL["Old := SelectIdem(Tx, UserId, Key), Rollback(Tx)"]
  C4{"Old.Hash ≠ Hash"}
  E4[/"Вивід: 422, code := IDEMPOTENCY_KEY_REUSED"/]
  R1[/"Вивід: 200, Old.Response, Idempotent-Replayed := TRUE"/]
  EV["EventId := UUIDv7()"]
  TZ["PatientTz := GetPatientTimezone(Body.PatientId)"]
  MP["Ev := Map(Body, EventId, RequestId, PatientTz)"]
  W1["Err := InsertEvent(Tx, Ev)"]
  W2["Err := InsertOutbox(Tx, EventId, PartitionKey := Ev.PatientId, Payload := Ev)"]
  W3["Resp := Accepted(Ev)"]
  W4["Err := UpdateIdem(Tx, UserId, Key, 201, Resp)"]
  CM["Err := Commit(Tx)"]
  C5{"Err = NULL"}
  OK[/"Вивід: 201, Resp"/]
  RB["Rollback(Tx)"]
  C6{"Err = UniqueViolation(patient_id, source, external_id)"}
  DUP["Ex := SelectEventByExternalId(Ev.PatientId, CGM, Ev.ExternalId)"]
  R2[/"Вивід: 200, Accepted(Ex), Idempotent-Replayed := TRUE"/]
  C7{"Err = LockTimeout"}
  E5[/"Вивід: 409, code := IDEMPOTENCY_IN_PROGRESS, Retry-After := 1"/]
  C8{"IsTransient(Err) = TRUE AND Attempt ≤ 2"}
  BK["Attempt := Attempt + 1, Sleep(50 · 2^Attempt мс)"]
  E6[/"Вивід: 503, code := DEPENDENCY_UNAVAILABLE"/]
  F(["Кінець"])

  S --> IN --> C0
  C0 -->|"Так"| E0 --> F
  C0 -->|"Ні"| C1
  C1 -->|"Так"| E1 --> F
  C1 -->|"Ні"| V --> C2
  C2 -->|"Так"| E2 --> F
  C2 -->|"Ні"| AU
  AU -->|"Ні"| E3 --> F
  AU -->|"Так"| H --> A0 --> TX --> I1 --> C3
  C3 -->|"Так"| SEL --> C4
  C4 -->|"Так"| E4 --> F
  C4 -->|"Ні"| R1 --> F
  C3 -->|"Ні"| EV --> TZ --> MP --> W1 --> W2 --> W3 --> W4 --> CM --> C5
  C5 -->|"Так"| OK --> F
  C5 -->|"Ні"| RB --> C6
  C6 -->|"Так"| DUP --> R2 --> F
  C6 -->|"Ні"| C7
  C7 -->|"Так"| E5 --> F
  C7 -->|"Ні"| C8
  C8 -->|"Так"| BK --> TX
  C8 -->|"Ні"| E6 --> F
```

| Edge case | Обробка |
| --- | --- |
| Порожнє або невалідне тіло, тіло > 1 КБ | Крок 1: 400 / 413 до відкриття транзакції |
| Два однакові запити одночасно (повтор клієнта при тайм-ауті) | Другий INSERT чекає на унікальному індексі до фіксації першої транзакції, після чого отримує Rows = 0 і повертає збережену відповідь; очікування > 2 с → 409 |
| Той самий ключ із іншим тілом | Порівняння SHA-256 → 422 IDEMPOTENCY_KEY_REUSED |
| Клієнт не отримав відповідь після Commit | Повтор із тим самим ключем повертає 200 з тим самим eventId |
| Повторне опитування Dexcom повертає вже переданий запис | UNIQUE (patient_id, source, external_id) → 200 з eventId першої події ([FUN-19](./srs.md#srs-fun-19)) |
| Deadlock, serialization failure, розрив з'єднання з PostgreSQL | До 3 спроб із затримкою 100, 200, 400 мс у межах бюджету p99 ≤ 500 мс; далі 503 |
| Збій після InsertEvent, до InsertOutbox | Одна транзакція: Rollback видаляє обидва записи ([FUN-05](./srs.md#srs-fun-05)) |

### <a id="alg-gamification"></a>2.6.2. Алгоритм обробки події гейміфікації (HandleGamificationMessage)

**Вхід:** повідомлення Msg топіка `glucose.events` (ключ patientId). **Вихід:** оновлені xp_ledger, daily_activity, streak, patient_achievement; ключ Redis `companion:{patientId}`; зафіксований offset. **Константи:** RequiredPerDay := 4 ([FUN-09](./srs.md#srs-fun-09)); MaxAttempts := 5 ([NFR-REL-02](./srs.md#srs-nfr-rel-02)); XPRule[GLUCOSE] := 10, XPRule[CARBS] := 5, XPRule[INSULIN] := 5; StreakBonus := 10; XpPerLevel := 500.

1. Attempt := 0. Якщо Msg.Value = NULL OR Parse(Msg.Value) = ERROR, або Ev.SchemaVersion ≠ 1 OR Ev.PatientTz = NULL, то Publish(gamification.dlq, Msg, Reason := NON_RETRYABLE), CommitOffset(Msg); кінець.
2. Tx := BeginTx(); Inb := InsertInbox(Tx, gamification, Ev.EventId) ON CONFLICT DO NOTHING. Якщо Inb.Rows = 0 (повторна доставка), то Rollback(Tx) і перехід до кроку 7.
3. Xp := XPRule[Ev.EventType]; InsertXP(Tx, Ev.EventId, EVENT_LOGGED, RefId := '', Xp) ON CONFLICT DO NOTHING; St := SelectStreakForUpdate(Tx, Ev.PatientId).
4. Якщо Ev.EventType = GLUCOSE: LocalDate := ToLocalDate(Ev.OccurredAt, Ev.PatientTz); Cnt := UpsertDaily(Tx, Ev.PatientId, LocalDate).GlucoseCount. Якщо Cnt = RequiredPerDay:
   - якщо St.LastDate ≠ NULL AND LocalDate = St.LastDate + 1, то St.Current := St.Current + 1;
   - інакше, якщо St.LastDate = NULL OR LocalDate > St.LastDate + 1, то St.Current := 1;
   - інакше (запізніла подія, LocalDate ≤ St.LastDate) St.Current := RecomputeStreak(Tx, Ev.PatientId, Today(Ev.PatientTz));
   - St.Best := Max(St.Best, St.Current); St.LastDate := Max(St.LastDate, LocalDate); InsertXP(Tx, Ev.EventId, STREAK_BONUS, RefId := '', StreakBonus) ON CONFLICT DO NOTHING.
5. Cat := SelectActiveAchievements(); N := Length(Cat); i := 0. Поки NOT (i ≥ N): якщо Met(Cat[i], St) = TRUE AND Awarded(Ev.PatientId, Cat[i].Id) = FALSE, то InsertAward(Tx, Ev.PatientId, Cat[i].Id, Ev.EventId) і InsertXP(Tx, Ev.EventId, ACHIEVEMENT, RefId := Cat[i].Id, Cat[i].XpReward); i := i + 1.
6. St.XpTotal := SumXP(Tx, Ev.PatientId); St.Level := 1 + Floor(St.XpTotal / XpPerLevel); St.Version := St.Version + 1; Err := UpdateStreak(Tx, St); Err := Commit(Tx).
7. Snap := BuildSnapshot(Ev.PatientId); Err := RedisSetIfNewer(companion:Ev.PatientId, Snap, Snap.Version).
8. Якщо Err = NULL, то CommitOffset(Msg); кінець. Інакше Rollback(Tx); якщо Attempt ≥ MaxAttempts, то Publish(gamification.dlq, Msg, Reason := RETRIES_EXHAUSTED), CommitOffset(Msg); інакше Attempt := Attempt + 1, затримка 200 · 2^Attempt мс, перехід до кроку 2.

**Підпрограма RecomputeStreak(Tx, PatientId, Today):** Q := SelectQualifiedDatesDesc(Tx, PatientId); якщо Length(Q) = 0 OR (Q[0] ≠ Today AND Q[0] ≠ Today − 1), то повернути 0; Cur := 1; d := 1; поки d ≤ Length(Q) − 1 AND Q[d] = Q[d − 1] − 1: Cur := Cur + 1, d := d + 1; повернути Cur.

```mermaid
flowchart TD
  S(["Початок: HandleGamificationMessage"])
  IN[/"Ввід: Msg з топіка glucose.events"/]
  A0["Attempt := 0"]
  D1{"Msg.Value = NULL OR Parse(Msg.Value) = ERROR"}
  P["Ev := Parse(Msg.Value)"]
  D1b{"Ev.SchemaVersion ≠ 1 OR Ev.PatientTz = NULL"}
  DQ1["Publish(gamification.dlq, Msg, Reason := NON_RETRYABLE)"]
  TX["Tx := BeginTx()"]
  IB["Inb := InsertInbox(Tx, gamification, Ev.EventId) ON CONFLICT DO NOTHING"]
  D2{"Inb.Rows = 0"}
  RB0["Rollback(Tx)"]
  XP["Xp := XPRule[Ev.EventType]"]
  L1["InsertXP(Tx, Ev.EventId, EVENT_LOGGED, RefId := '', Xp) ON CONFLICT DO NOTHING"]
  St["St := SelectStreakForUpdate(Tx, Ev.PatientId)"]
  D3{"Ev.EventType = GLUCOSE"}
  LD["LocalDate := ToLocalDate(Ev.OccurredAt, Ev.PatientTz)"]
  CN["Cnt := UpsertDaily(Tx, Ev.PatientId, LocalDate).GlucoseCount"]
  D4{"Cnt = RequiredPerDay"}
  D5{"St.LastDate ≠ NULL AND LocalDate = St.LastDate + 1"}
  U1["St.Current := St.Current + 1"]
  D6{"St.LastDate = NULL OR LocalDate > St.LastDate + 1"}
  U2["St.Current := 1"]
  U3[["St.Current := RecomputeStreak(Tx, Ev.PatientId, Today(Ev.PatientTz))"]]
  U4["St.Best := Max(St.Best, St.Current)"]
  U5["St.LastDate := Max(St.LastDate, LocalDate)"]
  L2["InsertXP(Tx, Ev.EventId, STREAK_BONUS, RefId := '', 10) ON CONFLICT DO NOTHING"]
  C0["Cat := SelectActiveAchievements(), N := Length(Cat), i := 0"]
  D7{"i ≥ N"}
  D8{"Met(Cat[i], St) = TRUE AND Awarded(Ev.PatientId, Cat[i].Id) = FALSE"}
  AW["InsertAward(Tx, Ev.PatientId, Cat[i].Id, Ev.EventId) ON CONFLICT DO NOTHING"]
  L3["InsertXP(Tx, Ev.EventId, ACHIEVEMENT, RefId := Cat[i].Id, Cat[i].XpReward) ON CONFLICT DO NOTHING"]
  INC["i := i + 1"]
  TOT["St.XpTotal := SumXP(Tx, Ev.PatientId), St.Level := 1 + Floor(St.XpTotal / 500)"]
  VER["St.Version := St.Version + 1, Err := UpdateStreak(Tx, St)"]
  CM["Err := Commit(Tx)"]
  SN["Snap := BuildSnapshot(Ev.PatientId)"]
  RD["Err := RedisSetIfNewer(companion:Ev.PatientId, Snap, Snap.Version)"]
  D9{"Err = NULL"}
  CO["CommitOffset(Msg)"]
  D10{"Attempt ≥ 5"}
  BK["Attempt := Attempt + 1, Sleep(200 · 2^Attempt мс)"]
  DQ2["Publish(gamification.dlq, Msg, Reason := RETRIES_EXHAUSTED)"]
  F(["Кінець"])

  S --> IN --> A0 --> D1
  D1 -->|"Так"| DQ1
  D1 -->|"Ні"| P --> D1b
  D1b -->|"Так"| DQ1
  D1b -->|"Ні"| TX
  DQ1 --> CO
  TX --> IB --> D2
  D2 -->|"Так, дублікат"| RB0 --> SN
  D2 -->|"Ні"| XP --> L1 --> St --> D3
  D3 -->|"Ні"| C0
  D3 -->|"Так"| LD --> CN --> D4
  D4 -->|"Ні"| C0
  D4 -->|"Так"| D5
  D5 -->|"Так"| U1 --> U4
  D5 -->|"Ні"| D6
  D6 -->|"Так"| U2 --> U4
  D6 -->|"Ні, запізніла подія"| U3 --> U4
  U4 --> U5 --> L2 --> C0
  C0 --> D7
  D7 -->|"Ні"| D8
  D8 -->|"Так"| AW --> L3 --> INC
  D8 -->|"Ні"| INC
  INC --> D7
  D7 -->|"Так"| TOT --> VER --> CM --> SN --> RD --> D9
  D9 -->|"Так"| CO --> F
  D9 -->|"Ні"| D10
  D10 -->|"Ні"| BK --> TX
  D10 -->|"Так"| DQ2 --> CO
```

| Edge case | Обробка |
| --- | --- |
| Msg.Value = NULL, невалідний JSON, невідома schemaVersion (poison message) | Одразу в DLQ без повторів: повтор не змінить результат і блокуватиме партицію |
| Повторна доставка (at-least-once) | consumer_inbox + UNIQUE у xp_ledger та patient_achievement: XP і streak не змінюються; знімок Redis перезаписується |
| 5-та і наступні події глюкози за добу | Умова Cnt = RequiredPerDay (а не ≥) виключає повторне збільшення streak |
| Запізніла подія за минулу добу (офлайн-синхронізація) | RecomputeStreak за daily_activity |
| Перехід на літній час, зміна часового поясу | ToLocalDate з IANA-поясом зі знімка Ev.PatientTz |
| Паралельна обробка одного пацієнта під час rebalancing | SelectStreakForUpdate (блокування рядка) + streak.version |
| Одна подія виконує умови двох досягнень | RefId := Cat[i].Id у ключі UNIQUE (event_id, reason, ref_id) |
| Redis недоступний | Дані PostgreSQL зафіксовані; повтор до 5 разів іде через гілку «дублікат» і лише перезаписує знімок; після 5 — DLQ; BFF читає репліку PostgreSQL |
| Невдала публікація в DLQ | Offset не фіксується, повідомлення буде доставлене повторно |

### <a id="alg-reminder"></a>2.6.3. Алгоритм доставки нагадувань та ескалації (ReminderTick)

**Запуск:** планувальник кожні 30 с у кожному інстансі Reminder Service. **Вихід:** змінені статуси reminder_instance, push-повідомлення дитині або опікуну. **Підтвердження** виконує споживач reminder топіка `glucose.events`: для події Ev статус SENT змінюється на ACKNOWLEDGED, якщо Kind відповідає Ev.EventType AND Ev.OccurredAt ≥ DueAt − 15 хв. **ConsumerWatermark(reminder)** := Now, якщо lag = 0 у всіх партиціях; інакше мінімальний received_at необроблених записів.

1. Now := CurrentTime(); Due := SelectDue(status = SCHEDULED AND due_at ≤ Now, LIMIT 100, FOR UPDATE SKIP LOCKED); N := Length(Due); k := 0.
2. Поки NOT (k ≥ N):
   - якщо Now − Due[k].DueAt > 60 хв, то Due[k].Status := CANCELLED (нагадування застаріло після простою);
   - інакше T := ListNotificationTargets(Due[k].PatientId, IncludeCaregivers := FALSE) з timeout := 1 с; якщо T = ERROR, то перехід до обліку спроби;
   - якщо Length(T) = 0, то Due[k].Status := FAILED, Due[k].Reason := NO_DEVICE, Escalate(Due[k]);
   - інакше Delivered := FALSE; для j := 0 … Length(T) − 1: R := Push(T[j], Due[k]); якщо R = UNREGISTERED, то RevokeToken(T[j].InstallationId); якщо R = OK, то Delivered := TRUE;
   - якщо Delivered = TRUE, то Due[k].Status := SENT, Due[k].SentAt := Now; інакше Due[k].Attempts := Due[k].Attempts + 1; якщо Due[k].Attempts ≥ 3, то Due[k].Status := FAILED, Due[k].Reason := PUSH_FAILED, Escalate(Due[k]); інакше Due[k].DueAt := Now + 2^Due[k].Attempts хв;
   - Save(Due[k]) WHERE version = Due[k].Version; k := k + 1.
3. W := ConsumerWatermark(reminder); Sent := SelectSent(status = SENT AND sent_at + 15 хв ≤ Now, FOR UPDATE SKIP LOCKED); P := Length(Sent); m := 0.
4. Поки NOT (m ≥ P): Deadline := Sent[m].SentAt + 15 хв; якщо W ≥ Deadline OR Now − Deadline > 5 хв, то Escalate(Sent[m]); m := m + 1.

**Підпрограма Escalate(R):** C := ListNotificationTargets(R.PatientId, IncludeCaregivers := TRUE), відбір за Role = CAREGIVER; якщо Length(C) = 0, то метрика reminder_escalation_no_target := reminder_escalation_no_target + 1; інакше Push(C[n], R) для n := 0 … Length(C) − 1; R.Status := ESCALATED (якщо R.Status = SENT), R.EscalatedAt := Now; Save(R) WHERE version = R.Version.

```mermaid
flowchart TD
  S(["Початок: ReminderTick, період 30 с"])
  NW["Now := CurrentTime()"]
  SD["Due := SelectDue(status = SCHEDULED AND due_at ≤ Now, LIMIT 100, FOR UPDATE SKIP LOCKED)"]
  K0["N := Length(Due), k := 0"]
  D1{"k ≥ N"}
  D2{"Now − Due[k].DueAt > 60 хв"}
  CA["Due[k].Status := CANCELLED"]
  LT["T := ListNotificationTargets(Due[k].PatientId, IncludeCaregivers := FALSE), timeout := 1 с"]
  D3{"T = ERROR"}
  D4{"Length(T) = 0"}
  NF["Due[k].Status := FAILED, Due[k].Reason := NO_DEVICE"]
  E1[["Escalate(Due[k])"]]
  J0["Delivered := FALSE, M := Length(T), j := 0"]
  D5{"j ≥ M"}
  PS["R := Push(T[j], Due[k]), timeout := 5 с"]
  D6{"R = UNREGISTERED"}
  RV["RevokeToken(T[j].InstallationId)"]
  D7{"R = OK"}
  DL["Delivered := TRUE"]
  JI["j := j + 1"]
  D8{"Delivered = TRUE"}
  SN["Due[k].Status := SENT, Due[k].SentAt := Now"]
  AT["Due[k].Attempts := Due[k].Attempts + 1"]
  D9{"Due[k].Attempts ≥ 3"}
  FL["Due[k].Status := FAILED, Due[k].Reason := PUSH_FAILED"]
  E2[["Escalate(Due[k])"]]
  RS["Due[k].DueAt := Now + 2^Due[k].Attempts хв"]
  SV["Save(Due[k]) WHERE version = Due[k].Version"]
  KI["k := k + 1"]
  WM["W := ConsumerWatermark(reminder)"]
  SS["Sent := SelectSent(status = SENT AND sent_at + 15 хв ≤ Now, FOR UPDATE SKIP LOCKED)"]
  M0["P := Length(Sent), m := 0"]
  D10{"m ≥ P"}
  DD["Deadline := Sent[m].SentAt + 15 хв"]
  D11{"W ≥ Deadline OR Now − Deadline > 5 хв"}
  E3[["Escalate(Sent[m])"]]
  MI["m := m + 1"]
  F(["Кінець"])

  S --> NW --> SD --> K0 --> D1
  D1 -->|"Ні"| D2
  D2 -->|"Так"| CA --> SV
  D2 -->|"Ні"| LT --> D3
  D3 -->|"Так"| AT
  D3 -->|"Ні"| D4
  D4 -->|"Так"| NF --> E1 --> SV
  D4 -->|"Ні"| J0 --> D5
  D5 -->|"Ні"| PS --> D6
  D6 -->|"Так"| RV --> JI
  D6 -->|"Ні"| D7
  D7 -->|"Так"| DL --> JI
  D7 -->|"Ні"| JI
  JI --> D5
  D5 -->|"Так"| D8
  D8 -->|"Так"| SN --> SV
  D8 -->|"Ні"| AT --> D9
  D9 -->|"Так"| FL --> E2 --> SV
  D9 -->|"Ні"| RS --> SV
  SV --> KI --> D1
  D1 -->|"Так"| WM --> SS --> M0 --> D10
  D10 -->|"Ні"| DD --> D11
  D11 -->|"Так"| E3 --> MI
  D11 -->|"Ні, очікування споживача"| MI
  MI --> D10
  D10 -->|"Так"| F
```

| Edge case | Обробка |
| --- | --- |
| Простій сервісу більше години | Застарілі нагадування → CANCELLED; дитина не отримує пакет повідомлень |
| У дитини немає зареєстрованого пристрою | FAILED NO_DEVICE і негайна ескалація опікуну |
| FCM/APNs повертає UNREGISTERED (404 / 410) | Токен відкликається, доставка триває на інші пристрої |
| Тимчасова недоступність FCM/APNs або Auth and Audit | До 3 спроб із затримкою 2, 4 хв; після цього FAILED і ескалація |
| Два інстанси Reminder Service одночасно | FOR UPDATE SKIP LOCKED + version: кожне нагадування обробляє один інстанс, подвійна ескалація виключена |
| Подію зареєстровано, але споживач ще не обробив її (consumer lag) | Ескалація відкладається до W ≥ Deadline; через 5 хв спрацьовує fail-safe: для безпеки дитини хибна ескалація пріоритетніша за пропущену |
| Опікунів з активним AccessGrant немає | Метрика reminder_escalation_no_target і алерт Grafana |
| Підтвердження надійшло після ескалації | Статус ESCALATED є кінцевим; ack_event_id записується для аналітики |

## <a id="section-2-7"></a>2.7. Інтеграційний аудит та верифікація цілісності доменів

Наскрізна верифікація узгодженості трьох артефактів — схеми даних ([2.4](#section-2-4)), міжсервісних контрактів ([2.5](#section-2-5)) та алгоритмів ([2.6](#section-2-6)) — а також їх відповідності [SRS](./srs.md) та [C4 L2](#diagram-level2).

### 2.7.1. Виявлені розбіжності та внесені виправлення

| ID | Тип | Розбіжність | Виправлення | Файл |
| --- | --- | --- | --- | --- |
| M1 | API ↔ Архітектура | Маршрути Gateway у C4 L2 (`GET /v1/companion`, `/v1/metrics`) не збігаються зі шляхами контракту | Підписи ребер замінено на `/v1/patients/{id}/companion`, `/v1/patients/{id}/metrics/glucose-summary` | 2_design.md (2.1, C4 L2) |
| M2 | Logic ↔ Архітектура | [NFR-PERF-05](./srs.md#srs-nfr-perf-05) (hit ratio ≥ 90 %) передбачає промахи кешу, але BFF не мав джерела істини при відсутності ключа Redis | Додано зв'язок BFF → PostgreSQL Replica (схема gamification, лише читання); опис у GET companion | 2_design.md (2.1), [openapi.yaml](./api/openapi.yaml) |
| M3 | Logic ↔ API | Алгоритм 2.6.3 потребує пристроїв дитини та опікунів, але Reminder Service не має доступу до core.access_grant і core.device_token; ендпоінт реєстрації push-токена відсутній | gRPC `ListNotificationTargets` в authz.proto; `PUT /v1/devices/{installationId}`; зв'язок Reminder → Auth and Audit у C4 L2 | [authz.proto](./api/authz.proto), [openapi.yaml](./api/openapi.yaml), 2_design.md (2.1) |
| M4 | Logic ↔ Data | Алгоритм 2.6.2 обчислює локальну дату за часовим поясом пацієнта ([FUN-09](./srs.md#srs-fun-09)), але Gamification не читає core.patient, а payload Kafka не містив поясу | Стовпець event.patient_tz (знімок), поле `patientTimezone` у контракті повідомлення (2.7.3); Ingestion читає core.patient.timezone (роль лише на читання) | 2_design.md (2.4, 2.6.1, 2.6.2) |
| M5 | API ↔ Data | Значення ENUM: `CARBS` у контракті, `CARB` у першій версії типу event_type | Уніфіковано `GLUCOSE, CARBS, INSULIN` в event_type, treatment_event.kind, reminder_kind, Kafka | 2_design.md (2.4) |
| M6 | API ↔ SRS | Порушення схеми в проміжній версії контракту повертало 400, [FUN-02](./srs.md#srs-fun-02) вимагає 422 | 400 — лише синтаксис JSON та заголовки; 422 — схема, діапазони, період | [openapi.yaml](./api/openapi.yaml) |
| M7 | Data ↔ SRS | [NFR-SEC-02](./srs.md#srs-nfr-sec-02) вимагав AES-256-GCM для «полів PHI»; значення глюкози мають бути відкритими для CHECK, continuous aggregates та TIR | SRS уточнено (версія 1.1): шифрування на рівні застосунку — для ідентифікаторів і секретів (`*_enc`); показники — псевдонімізація, LUKS, ролі на схему | [srs.md](./srs.md#srs-nfr-sec-02) |
| M8 | Logic ↔ SRS | [FUN-18](./srs.md#srs-fun-18) (100 % аудит) суперечить TTL-кешу Authorize у шляху запису (2.2): не кожен POST викликає Auth and Audit | Для запису аудитом є незмінний рядок event (created_by, request_id, received_at); читання — синхронний WriteAuditRecord у BFF з відмовою 503 при недоступності Auth (fail-closed) | [srs.md](./srs.md#srs-fun-18), 2_design.md (2.4) |
| M9 | Logic ↔ Data | Алгоритм 2.6.2 нараховує кілька досягнень однією подією, UNIQUE (event_id, reason) це блокував; алгоритм 2.6.3 записує Reason, стовпець був відсутній | xp_ledger.ref_id і UNIQUE (event_id, reason, ref_id); reminder_instance.fail_reason | 2_design.md (2.4) |

### 2.7.2. Матриця узгодженості типів (API ↔ Kafka ↔ PostgreSQL / TimescaleDB ↔ алгоритми)

| Сутність / поле | OpenAPI / proto | База даних | Алгоритм | Статус |
| --- | --- | --- | --- | --- |
| patientId | string, format uuid | uuid (patient.id, event.patient_id, glucose_reading.patient_id) | Ev.PatientId, Due[k].PatientId | Узгоджено |
| eventId | string, format uuid (UUIDv7) | uuid PK event.id; consumer_inbox.event_id; xp_ledger.event_id | EventId := UUIDv7() | Узгоджено |
| occurredAt | string, date-time (RFC 3339 зі зсувом) | timestamptz (UTC) | ToLocalDate(Ev.OccurredAt, Ev.PatientTz) | Узгоджено після M4 |
| glucoseMmolL | number, 0.6…33.3 | numeric(4,1), CHECK 0.6…33.3 | ValidateSchemaAndRanges | Узгоджено (округлення до 0,1 задокументовано) |
| carbsXe | number, 0…30 | numeric(4,1), CHECK 0…30 | — | Узгоджено |
| insulinUnits, insulinType | number 0.05…30; enum BOLUS, BASAL | numeric(5,2); insulin_type | — | Узгоджено |
| eventType | enum GLUCOSE, CARBS, INSULIN | event_type | XPRule[Ev.EventType] | Узгоджено після M5 |
| externalId | string ≤ 64, pattern | varchar(64), UNIQUE (patient_id, source, external_id) | UniqueViolation → 200 | Узгоджено |
| Idempotency-Key | string 16…64 | idempotency_key PK (user_id, idem_key varchar(64)) | NOT (16 ≤ Length(Key) ≤ 64) | Узгоджено |
| xpTotal, level | int64 ≥ 0; integer ≥ 1 | streak.xp_total bigint; streak.level integer | St.XpTotal := SumXP; St.Level := 1 + Floor(St.XpTotal / 500) | Узгоджено |
| streak.current / best / requiredPerDay | integer | streak.current_length, best_length; RequiredPerDay = 4 (конфігурація) | Cnt = RequiredPerDay | Узгоджено |
| version / ETag | int64 / string | streak.version integer | St.Version := St.Version + 1 | Узгоджено (integer ⊆ int64) |
| timezone | string ≤ 64 | patient.timezone, event.patient_tz varchar(64) | Ev.PatientTz | Узгоджено після M4 |
| TIR / TBR / TAR / CV | number 0…100, cvPercent nullable | glucose_hourly: n, n_in_range, n_below, n_above, sum_v, sum_v2 | Формули 2.4.3; CV лише при N ≥ 2 | Узгоджено |
| pushToken, platform | string 32…4096; FCM, APNS; proto PushPlatform | device_token.token_enc bytea; push_platform | T[j], RevokeToken(T[j].InstallationId) | Узгоджено після M3 |
| статус нагадування | — (внутрішній) | reminder_status: SCHEDULED, SENT, ACKNOWLEDGED, ESCALATED, FAILED, CANCELLED | усі 6 станів використано в 2.6.3 | Узгоджено |
| requestId | header X-Request-Id; Problem.requestId; proto request_id | audit_log.request_id, event.request_id uuid | RequestId | Узгоджено |
| mood | enum HAPPY, CALM, SLEEPY | похідне поле Redis (з daily_activity.glucose_count) | BuildSnapshot | Узгоджено (не зберігається в PostgreSQL) |

### 2.7.3. Контракт повідомлення Kafka `glucose.events` (schemaVersion 1)

| Поле | Тип JSON | Джерело (ingestion.event) |
| --- | --- | --- |
| eventId, patientId | string (uuid) | id, patient_id; ключ повідомлення = patientId |
| eventType, source, externalId | string | event_type, source, external_id |
| occurredAt, receivedAt | string (RFC 3339, UTC) | occurred_at, received_at |
| patientTimezone | string (IANA) | patient_tz |
| glucoseMmolL, carbsXe, insulinUnits, insulinType | number / string або null | відповідні стовпці |
| createdBy, requestId | string (uuid) | created_by, request_id |
| schemaVersion | integer (1) | schema_version |

Заголовки: `traceparent` (W3C), `schemaVersion`. Споживачі Projection, Gamification, Reminder відхиляють невідому schemaVersion у DLQ (алгоритм 2.6.2, крок 1).

### 2.7.4. Production Readiness Report

| Критерій | Результат |
| --- | --- |
| Кожне поле запитів та відповідей API має стовпець-джерело або формулу обчислення | ✅ (2.7.2) |
| Типи та діапазони API збігаються з CHECK та розмірністю стовпців | ✅ (усі ідентифікатори — UUID; час — timestamptz; показники — numeric) |
| Кожна сутність і атрибут алгоритмів 2.6.1–2.6.3 присутні в схемі даних або контракті | ✅ після M3, M4, M9 |
| Кожен міжсервісний виклик алгоритмів має ребро C4 L2 та контракт | ✅ після M1–M3 |
| Негативні сценарії: кожен edge case алгоритму має код відповіді API або стан у БД | ✅ (409, 413, 422, 503; DLQ; FAILED, CANCELLED) |
| Ідемпотентність на всіх рівнях: HTTP, запис, Kafka-споживачі, read-модель | ✅ (idempotency_key, outbox UNIQUE event_id, consumer_inbox, UNIQUE (event_id, ts) у TimescaleDB) |
| Безпека: JWT, RBAC/ABAC, аудит, шифрування узгоджені з SRS | ✅ після M7, M8 (SRS 1.1) |
| GDPR: видалення ≤ 30 діб у всіх сховищах | ✅ (erasure_request; retention Kafka 7 діб < 30 діб; consumer_inbox 30 діб; DEL ключа Redis) |
| Синтаксична валідність артефактів | ✅ діаграми Mermaid рендеряться; openapi.yaml розібрано парсером, усі `$ref` розв'язано |

**Критичні блокери (Showstoppers):** відсутні.

**Залишкові ризики (не блокують розробку, перевіряються в Розділі 3):**

- Один брокер Kafka без реплікації ([ADR-001](./adr/0001-choice-of-technology.md)); компенсується outbox.
- Спільний інстанс PostgreSQL для 5 схем: конкуренція за ресурси під час k6-тесту [NFR-PERF-01](./srs.md#srs-nfr-perf-01).
- Додатковий запит часового поясу в Ingestion (крок 8 алгоритму 2.6.1): кеш у пам'яті з TTL 5 хв.
- Fail-safe ескалація при consumer lag > 5 хв може дати хибне сповіщення опікуну (свідомий компроміс на користь безпеки дитини).

**Висновок:** специфікації шару даних (2.4), міжсервісних контрактів (2.5) та алгоритмів (2.6) узгоджені між собою, зі SRS 1.1 та C4 L2; 9 виявлених розбіжностей усунуто точковими змінами. Архітектурне ядро готове до передачі в розробку (Розділ 3).

### 2.7.5. Матриця трасування «вимога → дані → API → алгоритм»

| SRS | Дані (2.4) | API (2.5) | Алгоритм (2.6) |
| --- | --- | --- | --- |
| [FUN-01…05](./srs.md#srs-fun-01) | event, outbox, idempotency_key | [POST /v1/events](./api/openapi.yaml) | [2.6.1](#alg-ingest) |
| [FUN-06](./srs.md#srs-fun-06) | outbox | контракт повідомлення Kafka (2.7.3) | — (Outbox Relay) |
| [FUN-08…11](./srs.md#srs-fun-08) | consumer_inbox, xp_ledger, daily_activity, streak, patient_achievement, Redis | [GET …/companion](./api/openapi.yaml) | [2.6.2](#alg-gamification) |
| [FUN-13](./srs.md#srs-fun-13) | glucose_reading, glucose_hourly | [GET …/metrics/glucose-summary](./api/openapi.yaml) | формули 2.4.3 |
| [FUN-14](./srs.md#srs-fun-14), [FUN-15](./srs.md#srs-fun-15) | reminder_schedule, reminder_instance, device_token | [PUT /v1/devices](./api/openapi.yaml); [ListNotificationTargets](./api/authz.proto) | [2.6.3](#alg-reminder) |
| [FUN-17](./srs.md#srs-fun-17), [FUN-18](./srs.md#srs-fun-18) | access_grant, audit_log, event.created_by | [Authorize, WriteAuditRecord](./api/authz.proto); 403 | [2.6.1](#alg-ingest) (крок 4) |
| [FUN-19](./srs.md#srs-fun-19) | event.external_id, cgm_connection | [POST /v1/events](./api/openapi.yaml) (source = CGM) | [2.6.1](#alg-ingest) (крок 11) |
| [FUN-21](./srs.md#srs-fun-21) | erasure_request | 404 після видалення | — |

## <a id="section-2-8"></a>2.8. Моделювання користувацького досвіду та транзакційних сценаріїв (Use Cases)

Вхід: [SRS 1.2](./srs.md), [openapi.yaml](./api/openapi.yaml) 1.1.0, алгоритми [2.6.1](#alg-ingest) та [2.6.3](#alg-reminder).

### <a id="use-case-diagram"></a>2.8.1. Діаграма прецедентів (StarUML)

Діаграму прецедентів побудовано в StarUML (UML 2.5). Вихідна модель: `docs/uml/glucobuddy-usecases.mdj`; експорт: `docs/uml/use-case-glucobuddy.png`.

![Діаграма прецедентів GlucoBuddy (StarUML)](./uml/use-case-glucobuddy.png)

_Рисунок 2.8.1 — Діаграма прецедентів системи GlucoBuddy (Subject «GlucoBuddy», 7 акторів, 14 прецедентів)._

| Актор | Тип | Розташування | Опис |
| --- | --- | --- | --- |
| Авторизований користувач | Первинний, абстрактний (isAbstract) | Ліворуч, вгорі | Узагальнення ролей; асоціація з UC-00 |
| Дитина (Patient) | Первинний | Ліворуч | Generalization → «Авторизований користувач» |
| Опікун (Caregiver) | Первинний | Ліворуч | Generalization → «Авторизований користувач» |
| Лікар (Clinician) | Первинний | Ліворуч | Generalization → «Авторизований користувач» |
| Планувальник (Timer) | Первинний | Ліворуч, внизу | Ініціює прецеденти за часом (стереотип «timer») |
| Dexcom API | Вторинний (стереотип «system») | Праворуч | Постачальник CGM-даних |
| FCM / APNs | Вторинний (стереотип «system») | Праворуч | Доставка push-повідомлень |

| ID | Прецедент (у межах Subject «GlucoBuddy») | Направлені асоціації | include / extend |
| --- | --- | --- | --- |
| UC-00 | Автентифікуватися (OIDC) | Авторизований користувач → UC-00 | Ціль «include» від UC-01, UC-03, UC-04, UC-07, UC-08, UC-09 |
| UC-01 | Зареєструвати показник | Дитина → UC-01; Опікун → UC-01 | «include» UC-00, UC-10, UC-11; UC-12 «extend» UC-01 |
| UC-02 | Синхронізувати дані CGM | Планувальник → UC-02; UC-02 → Dexcom API | «include» UC-01 |
| UC-03 | Переглянути стан компаньйона | Дитина → UC-03 | «include» UC-00, UC-10 |
| UC-04 | Переглянути метрики глюкози | Опікун → UC-04; Лікар → UC-04 | «include» UC-00, UC-10; UC-13 «extend» UC-04 |
| UC-05 | Надіслати нагадування | Планувальник → UC-05; UC-05 → FCM / APNs | Extension point «подію не зареєстровано за 15 хв» |
| UC-06 | Ескалювати пропуск опікуну | UC-06 → Опікун; UC-06 → FCM / APNs | UC-06 «extend» UC-05 |
| UC-07 | Зареєструвати пристрій для push | Дитина, Опікун → UC-07 | «include» UC-00 |
| UC-08 | Надати доступ лікарю | Опікун → UC-08 | «include» UC-00 |
| UC-09 | Запросити видалення даних | Опікун → UC-09 | «include» UC-00 |
| UC-10 | Перевірити право доступу до пацієнта | — | Внутрішній (DRY) |
| UC-11 | Оновити прогрес гейміфікації | — | Включений у UC-01 |
| UC-12 | Повернути збережену відповідь на повтор | — | Extension point UC-01 «повторний Idempotency-Key» |
| UC-13 | Відмовити без активного AccessGrant | — | Extension point UC-04 «grant відсутній» |

### <a id="uc-01"></a>2.8.2. UC-01. Зареєструвати показник глюкози

| Атрибут | Значення |
| --- | --- |
| ID та назва | UC-01: Зареєструвати показник глюкози |
| Первинний актор | Дитина (альтернативно Опікун, AF-01C) |
| Вторинні актори | Відсутні (обробка виконується внутрішніми контейнерами) |
| Короткий опис | Фіксація виміру глюкози з гарантією «рівно один запис» при повторах мережі та оновлення ігрового прогресу |
| Вимоги SRS | [FUN-01…05](./srs.md#srs-fun-01), [FUN-08…11](./srs.md#srs-fun-08); [NFR-PERF-01](./srs.md#srs-nfr-perf-01), [NFR-PERF-03](./srs.md#srs-nfr-perf-03) |

**Preconditions (продуктові):**

- P1. Сесія дитини автентифікована: access-токен RS256 дійсний (TTL 15 хв) або дійсний refresh-токен у Keychain/Keystore; claim roles містить PATIENT.
- P2. Профіль пацієнта існує, guardian_consent має запис із revoked_at IS NULL ([FUN-20](./srs.md#srs-fun-20)); patient.timezone заповнено.
- P3. Відкрито екран «Новий вимір»; клієнт згенерував Idempotency-Key (UUID, 36 символів) для цього введення.

**Preconditions (інфраструктурні):**

- P4. Kong приймає TLS 1.2+; JWKS Keycloak доступний або закешований сервісом (10 хв).
- P5. Ingestion Service у стані healthy (`GET /healthz` = 200); пул pgx має вільні з'єднання.
- P6. PostgreSQL primary приймає запис: `pg_is_in_recovery()` = false; таблиці ingestion.event, ingestion.outbox, ingestion.idempotency_key доступні ролі `ingestion_rw`.
- P7. Доступність Kafka, Redis і TimescaleDB не є передумовою кроків 1–5 (потрібна лише для кроків 6–8; Redis для rate limit має локальний резервний лічильник).

**Main Success Scenario (Happy Path):**

| Крок | Дія актора | Реакція та відповідь системи |
| --- | --- | --- |
| 1 | Дитина вводить 6,4 ммоль/л і час виміру | Mobile App перевіряє формат числа, формує тіло EventCreateRequest (eventType = GLUCOSE, source = MANUAL, schemaVersion = 1) |
| 2 | Дитина підтверджує збереження | Mobile App надсилає `POST /v1/events` з Authorization: Bearer та Idempotency-Key. Kong: термінація TLS, перевірка розміру тіла ≤ 1 КБ, rate limit за IP (fixed window 600/хв), маршрутизація до Ingestion |
| 3 | — | Ingestion middleware: JWTAuthMiddleware перевіряє підпис RS256, iss, aud = glucobuddy-api, exp; RateLimitMiddleware (sliding window 100/хв на sub, Redis); AccessPolicyGuard викликає Authorize(sub, patientId, WRITE_EVENTS) або бере рішення з TTL-кешу 30 с; ValidationMiddleware перевіряє JSON Schema і діапазон 0,6…33,3 |
| 4 | — | IngestEventUseCase: BEGIN; INSERT INTO ingestion.idempotency_key … ON CONFLICT DO NOTHING (1 рядок); SELECT timezone FROM core.patient; INSERT INTO ingestion.event; INSERT INTO ingestion.outbox; UPDATE idempotency_key SET response_status = 201, response_body; COMMIT |
| 5 | Дитина бачить підтвердження | Відповідь 201 {eventId, receivedAt, status: ACCEPTED}, заголовок X-Request-Id; клієнт додає подію до локальної стрічки |
| 6 | — | Outbox Relay (polling 100 мс): SELECT … FROM outbox WHERE published_at IS NULL ORDER BY id LIMIT 500 FOR UPDATE SKIP LOCKED; публікація в `glucose.events` (key = patientId, acks = all); UPDATE outbox SET published_at = now() |
| 7 | — | Projection: INSERT INTO glucose_reading … ON CONFLICT (event_id, ts) DO NOTHING. Gamification: алгоритм 2.6.2 (consumer_inbox, xp_ledger, daily_activity, streak), запис `companion:{patientId}` у Redis з новою version. Reminder: UPDATE reminder_instance SET status = 'ACKNOWLEDGED' для відповідного SENT-нагадування |
| 8 | Дитина відкриває екран компаньйона | `GET /v1/patients/{patientId}/companion` з If-None-Match; BFF: Authorize, HGETALL `companion:{patientId}`, WriteAuditRecord; відповідь 200 з новим ETag і оновленими XP та streak |

**Postconditions:**

- Q1. ingestion.event містить рівно один рядок для пари (user_id, Idempotency-Key); idempotency_key зберігає відповідь 201 до expires_at = created_at + 24 год.
- Q2. outbox.published_at заповнено; повідомлення має offset у партиції, визначеній patientId.
- Q3. glucose_reading містить рядок; continuous aggregate glucose_hourly враховує вимір після найближчого refresh (≤ 5 хв).
- Q4. consumer_inbox містить пари (gamification, eventId) і (reminder, eventId); xp_ledger — EVENT_LOGGED (+10 XP); daily_activity.glucose_count збільшено на 1.
- Q5. Ключ `companion:{patientId}` має version, більшу за попередню; audit_log містить запис READ_COMPANION для кроку 8.
- Q6. Час від кроку 5 до кроку 7 не перевищує 2 с для p95 ([NFR-PERF-03](./srs.md#srs-nfr-perf-03)).

**Alternative Flows:**

| ID | Старт із кроку | Умова-тригер | Алгоритм обробки | Повернення на крок |
| --- | --- | --- | --- | --- |
| AF-01A | 3 | Значення поза діапазоном 0,6…33,3 ммоль/л (поріг конфігурується сервером і не відомий клієнту) | Система: 422, code = VALIDATION_FAILED, errors[0].pointer = /glucoseMmolL. Актор: виправляє значення; клієнт генерує новий Idempotency-Key | 1 |
| AF-01B | 3 | occurredAt поза інтервалом [now − 30 діб; now + 5 хв] (неправильний годинник пристрою) | Система: 422, code = OUT_OF_RANGE, pointer = /occurredAt. Актор: підтверджує фактичний час | 1 |
| AF-01C | 2 | Показник вносить Опікун за дитину | Система: Authorize перевіряє core.access_grant (status = ACTIVE, scopes містить WRITE_EVENTS); event.created_by = id опікуна | 4 |
| AF-01D | 5 | Відповідь втрачена (тайм-аут мережі після COMMIT), клієнт повторює запит із тим самим Idempotency-Key | Система: INSERT idempotency_key повертає 0 рядків, SHA-256 тіла збігається → 200, Idempotent-Replayed: true, той самий eventId; новий рядок event не створюється | 5 |
| AF-01E | 3 | Access-токен прострочений | Система: 401, WWW-Authenticate: error = invalid_token. Клієнт: refresh_token grant у Keycloak, повтор запиту з тим самим Idempotency-Key | 2 |
| AF-01F | 4 | Той самий Idempotency-Key надіслано з іншим тілом (помилка клієнта при редагуванні) | Система: 422, code = IDEMPOTENCY_KEY_REUSED. Клієнт генерує новий ключ | 2 |

**Exception Flows:**

| ID | Назва збою | Умова тригеру | Дії для UI / користувача | Технічні дії сервера та БД |
| --- | --- | --- | --- | --- |
| EF-01A | Недоступність PostgreSQL | Помилки SQLSTATE класу 08 або 40001/40P01 після 3 повторів (100, 200, 400 мс) | Повідомлення «Вимір збережено на пристрої, синхронізація відбудеться автоматично»; запис у локальній черзі з тим самим Idempotency-Key | ROLLBACK: жодного рядка в event/outbox/idempotency_key; відповідь 503, Retry-After = 5; метрика ingestion_db_errors_total; клієнт повторює з експоненційною затримкою до 24 год (строк дії ключа) |
| EF-01B | Відмова брокера Kafka | Outbox Relay не отримує підтвердження acks = all | Користувач отримав 201; компаньйон оновлюється із затримкою | outbox.attempts += 1, повтор з експоненційною затримкою до 30 с; алерт Grafana, якщо найстаріший неопублікований запис старший за 60 с; втрати даних немає ([ADR-001](./adr/0001-choice-of-technology.md)) |
| EF-01C | Помилка обробки в Gamification | Poison message або Redis недоступний 5 спроб поспіль | Компаньйон показує попередній стан | Повідомлення в gamification.dlq з Reason; offset зафіксовано; BFF читає знімок із репліки PostgreSQL; алерт на ненульовий розмір DLQ |
| EF-01D | Недоступність Auth and Audit при порожньому кеші | Authorize перевищує дедлайн 200 мс або Circuit Breaker відкритий | Повідомлення про тимчасову недоступність; запис у локальній черзі | Відповідь 503, code = DEPENDENCY_UNAVAILABLE; транзакція не відкривається (fail-closed) |

### <a id="uc-05"></a>2.8.3. UC-05 / UC-06. Надіслати нагадування та ескалювати пропуск

| Атрибут | Значення |
| --- | --- |
| ID та назва | UC-05: Надіслати нагадування (з розширенням UC-06: Ескалювати пропуск опікуну) |
| Первинний актор | Планувальник (Timer) |
| Вторинні актори | FCM / APNs; Опікун (отримувач ескалації) |
| Короткий опис | Нагадування дитині про вимір і повідомлення опікуна, якщо вимір не зареєстровано протягом 15 хв |
| Вимоги SRS | [FUN-14](./srs.md#srs-fun-14), [FUN-15](./srs.md#srs-fun-15) |

**Preconditions (продуктові):**

- P1. reminder_schedule активний (is_active = true) для пацієнта; на поточну дату створено reminder_instance зі status = SCHEDULED і due_at, обчисленим у patient.timezone.
- P2. Дитина має щонайменше один core.device_token з revoked_at IS NULL.
- P3. Щонайменше один опікун має access_grant зі status = ACTIVE (потрібно для UC-06).

**Preconditions (інфраструктурні):**

- P4. Reminder Service виконує ReminderTick кожні 30 с; consumer group reminder має lag менше 1000 повідомлень.
- P5. Auth and Audit Service відповідає на ListNotificationTargets за ≤ 1 с.
- P6. Облікові дані FCM (service account, OAuth 2.0) та APNs (ключ .p8, JWT ES256) дійсні; Docker secrets змонтовано.

**Main Success Scenario (Happy Path):**

| Крок | Дія актора | Реакція та відповідь системи |
| --- | --- | --- |
| 1 | Планувальник: настає due_at | ReminderTick: SELECT … FROM reminder.reminder_instance WHERE status = 'SCHEDULED' AND due_at ≤ now() LIMIT 100 FOR UPDATE SKIP LOCKED |
| 2 | — | gRPC ListNotificationTargets(patientId, include_caregivers = false) → список NotificationTarget дитини |
| 3 | — | Для кожного T[j]: `POST https://fcm.googleapis.com/v1/projects/{id}/messages:send` або HTTP/2 POST до APNs `/3/device/{token}`; тайм-аут 5 с |
| 4 | — | Хоча б одна відповідь OK → UPDATE reminder_instance SET status = 'SENT', sent_at = now(), version = version + 1 WHERE id = $1 AND version = $2 |
| 5 | Дитина отримує push і відкриває застосунок | Deep link `glucobuddy://events/new` відкриває екран «Новий вимір» |
| 6 | Дитина реєструє показник | Виконується [UC-01](#uc-01) (кроки 1–6) |
| 7 | — | Споживач reminder: подія GLUCOSE з occurredAt ≥ due_at − 15 хв → UPDATE reminder_instance SET status = 'ACKNOWLEDGED', ack_event_id = $eventId WHERE status = 'SENT'; INSERT INTO reminder.consumer_inbox |

**Postconditions:**

- Q1. reminder_instance.status = ACKNOWLEDGED, ack_event_id заповнено, escalated_at IS NULL.
- Q2. Опікун не отримував повідомлень; метрика reminder_ack_latency_seconds зареєстрована.
- Q3. Токени з відповіддю UNREGISTERED мають revoked_at.

**Alternative Flows:**

| ID | Старт із кроку | Умова-тригер | Алгоритм обробки | Повернення на крок |
| --- | --- | --- | --- | --- |
| AF-05A (UC-06) | 5 | Подію не зареєстровано: status = SENT і sent_at + 15 хв ≤ now(), watermark споживача ≥ дедлайну | Система: ListNotificationTargets(include_caregivers = true), відбір role = CAREGIVER, push опікуну; status = ESCALATED, escalated_at = now(). Актор Опікун: нагадує дитині або вносить показник сам (AF-01C) | 6 |
| AF-05B | 3 | Один із токенів повертає UNREGISTERED (FCM 404 / APNs 410), інший — OK | Система: UPDATE core.device_token SET revoked_at = now() через Auth and Audit; доставка вважається успішною | 4 |
| AF-05C | 7 | Подію зареєстровано після ескалації | Система: ack_event_id заповнюється, статус ESCALATED не змінюється (кінцевий) | — (сценарій завершено, мета досягнута) |

**Exception Flows:**

| ID | Назва збою | Умова тригеру | Дії для UI / користувача | Технічні дії сервера та БД |
| --- | --- | --- | --- | --- |
| EF-05A | Відмова push-провайдера | FCM/APNs повертає 429/5xx або тайм-аут у 3 спробах | Дитина не отримує нагадування; опікун отримує ескалацію | attempts += 1, due_at := now + 2^attempts хв; після 3-ї спроби status = FAILED, fail_reason = PUSH_FAILED, виклик Escalate |
| EF-05B | Відсутній пристрій | ListNotificationTargets повертає 0 цілей | Опікун отримує повідомлення «Нагадування не доставлено: пристрій дитини не зареєстровано» | status = FAILED, fail_reason = NO_DEVICE, негайний Escalate |
| EF-05C | Простій сервісу понад 60 хв | now − due_at > 60 хв при обробці | Застарілі нагадування не надсилаються | status = CANCELLED; лічильник reminder_cancelled_total; запобігання пакету повідомлень після відновлення |
| EF-05D | Відставання споживача | watermark менший за sent_at + 15 хв | Ескалація відкладається | Повторна перевірка в наступному ReminderTick; через 5 хв після дедлайну ескалація виконується примусово (fail-safe) |
| EF-05E | Недоступність Auth and Audit | ListNotificationTargets повертає UNAVAILABLE або DEADLINE_EXCEEDED | Нагадування затримується | Обробляється як невдала спроба (EF-05A); Circuit Breaker відкривається після 5 помилок поспіль |
| EF-05F | Немає опікуна з активним grant | Escalate знаходить 0 цілей ролі CAREGIVER | Повідомлення не надсилається | Метрика reminder_escalation_no_target_total += 1; алерт Grafana адміністратору клініки |
