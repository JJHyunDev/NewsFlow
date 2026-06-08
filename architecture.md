# 실시간 뉴스·콘텐츠 큐레이션 + AI 요약 플랫폼 — 아키텍처 설계 문서

> 코드네임: **NewsFlow** (가칭)
> 한 줄 설명: 여러 소스에서 실시간으로 뉴스/콘텐츠를 수집해 중복 제거·요약·태깅하고, RAG 기반 "맥락 검색/질의응답"과 개인화 피드를 제공하는 MSA 플랫폼.

이 문서는 포트폴리오용 설계 산출물입니다. RAG·Kafka·MSA·Full Stack·Infra를 **각각이 왜 필요한지** 설명되도록 구성했습니다.

---

## 1. 설계 목표와 핵심 가치 제안

| 항목 | 내용 |
|------|------|
| 문제 | 뉴스는 양이 많고 중복·편향이 심함. 사용자는 "지금 이 이슈가 뭔지, 과거 맥락은 어땠는지"를 빠르게 알고 싶어함 |
| 해결 | 실시간 수집 → AI 요약/태깅 → 개인화 피드 + "이 이슈 관련 과거 기사 찾아 요약해줘"(RAG) |
| 기술 정당성 | 끊임없이 유입되는 데이터 = Kafka 필연 / 처리 단계 분리 = MSA / 맥락 질의 = RAG / 운영 증명 = Infra·부하테스트 |

**왜 이 주제가 포트폴리오로 좋은가**: Kafka가 억지로 끼워진 게 아니라, "초당 수백~수천 건 유입되는 스트림"이라는 본질 때문에 자연스럽게 필요합니다. 면접에서 "왜 Kafka?"에 답하기 쉽습니다.

---

## 2. 기술 스택 (확정)

| 레이어 | 선택 | 비고 |
|--------|------|------|
| 프론트엔드 | React + Next.js (TypeScript) | SSR로 피드 초기 렌더, SEO 유리 |
| API/도메인 백엔드 | **Java / Spring Boot 3** (Spring Cloud) | 게이트웨이, 인증, 콘텐츠, 알림, 수집 |
| AI/RAG 백엔드 | **Python / FastAPI** | 요약, 임베딩, 검색(RAG) |
| 메시징 | Apache Kafka (+ Schema Registry) | 이벤트 스트림 백본 |
| 관계형 DB | PostgreSQL | 기사 메타데이터, 유저, 구독 |
| 벡터 DB | Qdrant | RAG 임베딩 저장/검색 (pgvector도 대안) |
| 검색(키워드) | OpenSearch / Elasticsearch | 풀텍스트 검색 (선택) |
| 캐시/중복판정 | Redis | 캐시, dedup 셋, rate limit |
| 오브젝트 스토리지 | MinIO (S3 호환) | 원문 본문, 이미지 |
| LLM 서빙 | **vLLM** (운영) / Ollama (개발) | 로컬 오픈소스 모델 |
| 추천 학습 | **LightGBM**(랭커), **implicit ALS**(협업필터) | 오프라인 배치 학습 |
| 피처 스토어 | Feast (또는 Redis 기반 경량) | 온/오프라인 피처 일관성 |
| ML 라이프사이클 | MLflow (실험·모델 레지스트리) | 버전·재현성·롤백 |
| 워크플로 오케스트레이션 | Airflow (또는 cron/Argo Workflows) | 주기적 재학습 파이프라인 |
| 컨테이너/오케스트레이션 | Docker, Kubernetes (k3s/kind) | |
| 관찰성 | Prometheus, Grafana, Loki, Tempo, OpenTelemetry | |
| 부하테스트 | k6, 커스텀 Kafka producer | |

### 폴리글랏 경계 (중요)
- **Spring**: 사용자 요청을 받는 동기 API, 트랜잭션이 중요한 도메인(인증/구독), 수집 오케스트레이션, 알림 fan-out.
- **Python**: GPU/모델과 붙는 무거운 작업(요약, 임베딩, RAG 검색). 파이썬 ML 생태계 활용.
- 두 진영은 **REST(동기 질의)** 와 **Kafka(비동기 파이프라인)** 로만 통신 → 언어 결합도 최소화.

---

## 3. 서비스 분리 (MSA)

```mermaid
flowchart TB
    subgraph Client
        FE[Next.js Frontend]
    end

    subgraph Edge
        GW[API Gateway<br/>Spring Cloud Gateway]
    end

    subgraph SpringServices[Spring 도메인 서비스]
        AUTH[Auth/User Service]
        COLL[Collector Service<br/>수집·스케줄러]
        CONT[Content Service<br/>기사 메타 CRUD]
        NOTI[Notification Service]
        REC[Curation/Feed Service]
    end

    subgraph PyServices[Python AI 서비스]
        SUM[Summarizer Service]
        EMB[Embedding/Indexer Service]
        RAG[Search/RAG Service]
    end

    subgraph Data
        PG[(PostgreSQL)]
        QD[(Qdrant 벡터DB)]
        RD[(Redis)]
        OS[(MinIO)]
    end

    KAFKA{{Apache Kafka}}
    LLM[[vLLM<br/>로컬 LLM 서버]]

    FE --> GW
    GW --> AUTH & CONT & RAG & REC
    COLL --> KAFKA
    KAFKA --> SUM & EMB & CONT & NOTI
    SUM --> LLM
    RAG --> LLM
    EMB --> QD
    RAG --> QD
    CONT --> PG
    AUTH --> PG
    COLL --> OS
    REC --> RD
```

### 서비스별 책임

| 서비스 | 언어 | 책임 | 주요 저장소 |
|--------|------|------|-------------|
| **API Gateway** | Spring | 라우팅, 인증 토큰 검증, rate limit, CORS | — |
| **Auth/User** | Spring | 회원가입/로그인(JWT), 관심사·구독 관리 | PostgreSQL |
| **Collector** | Spring | RSS/뉴스 API 폴링, 원문 저장, `raw.articles` 발행 | MinIO, Redis |
| **Normalizer(worker)** | Spring | 정제·중복제거·언어판별 → `articles.normalized` | Redis(dedup) |
| **Summarizer** | Python | LLM으로 요약/키워드 추출 → `articles.enriched` | vLLM |
| **Embedding/Indexer** | Python | 임베딩 생성, 벡터 upsert → `articles.indexed` | Qdrant |
| **Content** | Spring | 최종 기사 메타 저장, 피드 조회 API | PostgreSQL |
| **Search/RAG** | Python | 시맨틱 검색 + RAG 질의응답 | Qdrant, vLLM |
| **Curation/Feed** | Spring | 피드 조립·서빙 API, 후보를 Recommender에 요청해 정렬 | Redis, PostgreSQL |
| **Recommender(추천)** | Python | 후보생성+ML 랭킹 추론, 모델 로드/서빙 | Qdrant, Redis, Feast |
| **ML Trainer(배치)** | Python | 오프라인 학습(ALS/LightGBM), MLflow 등록 | Feast, MLflow, MinIO |
| **Notification** | Spring | 키워드 알림 fan-out (웹소켓/푸시/메일) | — |

> 포트폴리오 팁: 처음부터 10개를 다 만들 필요는 없습니다. **MVP 경계**를 따로 표시해 두고(아래 10장 로드맵 참고) 단계적으로 확장하는 스토리가 오히려 좋게 보입니다.

### 3.1 서비스 간 통신 프로토콜

통신은 한 가지로 통일하지 않고 **성격(동기/비동기/푸시)에 따라** 나눠 씁니다.

| 통신 성격 | 프로토콜 | 사용 구간(예) | 비고 |
|-----------|----------|---------------|------|
| 동기 요청/응답 (외부 경계) | **REST (HTTP/JSON)** | Frontend → Gateway → Auth/Content/RAG/Feed | 디버깅·관찰성 쉬움, 표준 |
| 동기 요청/응답 (내부 핫패스) | **gRPC (HTTP/2 + protobuf)** | Feed → Recommender, Spring ↔ Python | 타입 안전·저지연, p95<100ms 목표에 유리 |
| 추론 호출 | REST/gRPC | RAG·Summarizer → vLLM | vLLM은 OpenAI 호환 REST 제공 |
| 비동기 이벤트 (파이프라인) | **Kafka** | 수집→정제→요약→인덱싱, user.events | fire-and-forget, 백본 |
| 실시간 푸시 | **WebSocket / SSE** | Notification → Frontend | 서버→클라이언트 단방향/양방향 |

설계 원칙:
- **외부/게이트웨이 경계 = REST**, **내부 동기 핫패스 = gRPC**, **파이프라인 = Kafka**, **푸시 = WebSocket/SSE**.
- 폴리글랏(Java↔Python) 내부 호출에 gRPC를 쓰면 **proto 스키마로 양 언어 타입 계약 일치** → 언어가 달라도 안전.
- 포트폴리오 스토리: "전부 REST로 시작 → Feed→Recommender 핫패스만 gRPC로 전환해 지연 개선"이 자연스러운 개선 서사.

**서비스 디스커버리 / 라우팅**
- K8s 환경: 별도 레지스트리 없이 **K8s Service + DNS** (`http://recommender.app.svc.cluster.local`).
- 로컬 docker-compose: 컨테이너 서비스명으로 호출.
- 외부 진입은 모두 **API Gateway**(Spring Cloud Gateway) 단일 관문 — 인증·rate limit·라우팅 집중.

**복원력(resilience) 패턴** (동기 호출에 필수)
- 타임아웃 + 재시도(지수 백오프) + **회로차단기(Resilience4j)**.
- 핵심: vLLM/Recommender 지연·장애 시 graceful degradation(캐시 답변·인기순 폴백) → 9장 안정성 전략과 연결.

---

## 4. Kafka 토픽 설계와 데이터 흐름

### 4.1 토픽 목록

| 토픽 | 발행자 | 구독자 | 파티션(예) | 보존 | 메시지 키 |
|------|--------|--------|-----------|------|-----------|
| `raw.articles` | Collector | Normalizer | 12 | 7d | source_id |
| `articles.normalized` | Normalizer | Summarizer, Embedder | 12 | 7d | article_id |
| `articles.enriched` | Summarizer | Content, Indexer | 12 | 7d | article_id |
| `articles.indexed` | Indexer | Content, Notification | 6 | 3d | article_id |
| `user.events` | Gateway/FE | Curation | 24 | 30d | user_id |
| `notifications` | Notification | (내부 fan-out) | 6 | 1d | user_id |
| `*.DLQ` | 각 consumer | 운영/재처리 | 3 | 14d | — |

설계 포인트:
- **메시지 키 = article_id** 로 두면 같은 기사의 이벤트가 같은 파티션 → 순서 보장.
- **Schema Registry + Avro**로 스키마 진화 관리 (포트폴리오에서 "스키마 호환성" 언급은 가산점).
- **DLQ(Dead Letter Queue)** 와 재처리 전략을 반드시 포함 — 안정성 설계의 핵심 어필 포인트.
- 멱등 소비(idempotent consumer): `article_id` 기준 upsert로 중복 처리 무해화.

### 4.2 엔드투엔드 데이터 흐름

```mermaid
sequenceDiagram
    participant C as Collector(Spring)
    participant K as Kafka
    participant N as Normalizer(Spring)
    participant S as Summarizer(Py)
    participant E as Embedder(Py)
    participant CT as Content(Spring)
    participant Q as Qdrant
    participant NT as Notification

    C->>K: raw.articles (원문)
    K->>N: consume
    N->>N: 중복제거/정제/언어판별
    N->>K: articles.normalized
    par 병렬 처리
        K->>S: consume
        S->>S: LLM 요약·태깅
        S->>K: articles.enriched
    and
        K->>E: consume
        E->>Q: 임베딩 upsert
        E->>K: articles.indexed
    end
    K->>CT: enriched/indexed 소비 → DB 반영
    K->>NT: indexed → 키워드 매칭 알림
```

핵심: 요약(LLM)과 임베딩(벡터)을 **별도 컨슈머 그룹으로 병렬화**. 느린 LLM이 빠른 인덱싱을 막지 않음. 이게 Kafka를 쓰는 진짜 이유를 보여주는 지점입니다.

---

## 5. RAG 파이프라인 설계 (로컬 오픈소스 모델)

### 5.1 인덱싱(쓰기) 경로
1. 정제된 기사 본문을 **청킹**(예: 512~1024 토큰, 오버랩 100).
2. 임베딩 모델로 벡터화.
3. Qdrant에 `(vector, payload={article_id, title, url, published_at, source, tags})` upsert.

### 5.2 검색/질의(읽기) 경로

```mermaid
flowchart LR
    U[사용자 질문] --> R[RAG Service]
    R --> EMB[질문 임베딩]
    EMB --> Q[(Qdrant<br/>벡터 검색)]
    Q --> RR[리랭킹<br/>cross-encoder]
    RR --> CTX[컨텍스트 조립<br/>+ 출처 메타]
    CTX --> LLM[[vLLM 로컬 LLM]]
    LLM --> ANS[답변 + 인용 출처]
    ANS --> U
```

- **하이브리드 검색**: 벡터(시맨틱) + 키워드(BM25/OpenSearch) 결합 후 리랭킹 → 한국어 고유명사 검색 정확도 ↑.
- **출처 인용 강제**: 답변에 article_id/URL을 함께 반환 → 환각(hallucination) 방어 + 신뢰도.
- 시간 필터(payload의 `published_at`)로 "최근 7일 이슈만" 같은 질의 지원.

### 5.3 로컬 모델 선택 가이드

> 모델 생태계는 빠르게 바뀌므로, 구현 시점에 **한국어 벤치마크 상위 모델**을 다시 확인해 최신 버전을 고르세요. 아래는 카테고리별 후보입니다.

| 용도 | 후보 | 비고 |
|------|------|------|
| 임베딩(한국어) | BGE-M3, multilingual-e5-large, KURE 계열 | 다국어·한국어 강함, 청크 임베딩에 적합 |
| 리랭커 | bge-reranker-v2-m3 | cross-encoder, 정확도 향상 |
| 생성 LLM | Qwen 계열, Llama 계열, 한국어 특화(EEVE/Solar 등) | 7B~ 급이면 단일 GPU에서 vLLM 서빙 가능 |

- **서빙**: 운영은 **vLLM**(연속 배칭으로 높은 throughput → 부하테스트와 궁합), 로컬 개발은 **Ollama**(편의성).
- GPU가 없다면: 양자화(GGUF/Q4) + CPU 추론으로도 데모 가능하나 지연이 큼 → 부하테스트 시 LLM 구간은 별도로 측정/분리 권장.

---

## 6. ML 기반 추천 시스템

추천을 "인기순 정렬" 같은 룰이 아니라 **2단계 ML 파이프라인(후보생성 → 랭킹)** 으로 설계합니다. 산업 표준(YouTube/넷플릭스류) 구조라 면접 설명력이 좋고, 무엇보다 **RAG용 기사 임베딩을 그대로 재활용**하므로 시스템이 유기적으로 맞물립니다.

### 6.1 전체 구조

```mermaid
flowchart LR
    subgraph Online[온라인 - 요청 시]
        FEED[Feed Service] -->|user_id| REC[Recommender]
        REC --> CG{후보 생성}
        CG -->|콘텐츠기반| QD[(Qdrant<br/>유저벡터 ANN)]
        CG -->|협업필터| ALSV[(ALS 임베딩<br/>Redis)]
        CG -->|인기/신선도| POP[(Trending<br/>Redis)]
        QD & ALSV & POP --> RANK[랭킹 모델<br/>LightGBM]
        FS[(Feature Store<br/>Feast/Redis)] --> RANK
        RANK --> TOPN[정렬된 Top-N]
    end
    subgraph Offline[오프라인 - 배치 학습]
        EV[user.events<br/>Kafka] --> DW[(학습 데이터셋)]
        DW --> TRAIN[ML Trainer<br/>ALS + LightGBM]
        TRAIN --> MLF[(MLflow<br/>모델 레지스트리)]
        MLF -->|승격된 모델| REC
        TRAIN --> FS
    end
```

### 6.2 1단계 — 후보 생성 (Candidate Generation)
수만 개 기사에서 수백 개로 빠르게 좁히는 단계. 세 소스를 합칩니다.

- **콘텐츠 기반 (임베딩 재활용)**: 유저가 최근 소비한 기사 벡터들의 가중 평균 = **유저 프로파일 벡터**. 이걸로 Qdrant ANN 검색 → 취향과 비슷한 기사. *콜드스타트와 신규 기사에 강함.*
- **협업 필터 (ALS)**: user-article 상호작용 행렬을 `implicit` ALS로 분해해 유저/아이템 잠재벡터 학습. "나와 비슷한 사람들이 본 기사"를 포착.
- **인기/신선도**: 시간 감쇠(decay) 적용한 트렌딩 기사 (Redis sorted set). 폴백 및 다양성 확보.

### 6.3 2단계 — 랭킹 (Learning to Rank)
후보 수백 개를 **LightGBM**(LambdaRank/binary)로 정밀 스코어링. 학습 라벨은 암묵 피드백(클릭=1, 노출후 무클릭=0, 체류시간 가중).

피처 예시:

| 범주 | 피처 |
|------|------|
| 유저 | 관심 키워드, 활동시간대, 최근 N개 카테고리 분포, 디바이스 |
| 아이템 | 태그, 출처, 기사 나이(신선도), 길이, 전역 인기도 |
| 교차 | 유저-태그 친화도, 유저-출처 친화도, 임베딩 코사인 유사도, ALS 내적 |
| 컨텍스트 | 요청 시각, 요일, 세션 길이 |

> 콜드스타트 처리: 상호작용이 없는 신규 유저/기사는 ALS가 무력 → **콘텐츠 기반 + 인기**로 폴백하고, 데이터가 쌓이면 협업필터 비중 자동 증가.

### 6.4 업데이트 메커니즘 — 2개의 루프 (중요)

추천이 "좋아지는" 과정은 **서로 다른 속도로 도는 두 루프**로 나뉩니다. 이 둘을 구분하는 게 설계 이해의 핵심입니다.

```mermaid
flowchart TB
    CLICK[유저 클릭/체류] --> L1
    CLICK --> EV[user.events 적재]
    subgraph L1[루프 1 · 실시간 개인화 · 재학습 없음]
        direction LR
        UV[유저 프로파일 벡터<br/>= 최근 소비 기사 벡터 가중평균]
        UV --> ANN[Qdrant ANN 검색]
    end
    subgraph L2[루프 2 · 배치 재학습 · 주기적]
        direction LR
        EV --> RT[ALS·LightGBM 재학습<br/>전체 유저 패턴]
        RT --> MR[MLflow 등록 → 서빙 갱신]
    end
    ANN --> FEED[추천 결과]
    MR --> FEED
```

| | 루프 1 (유저 프로파일) | 루프 2 (모델 재학습) |
|---|---|---|
| 무엇이 바뀌나 | 유저 벡터값(데이터) | 모델 가중치(ALS/LightGBM) |
| 범위 | 그 유저 1명 | 전체 유저 패턴 |
| 속도 | 클릭 즉시 (초 단위) | 배치 (시간/일 단위) |
| 재학습 | **불필요** (벡터 갱신만) | 필요 (오프라인 학습) |
| 담당 | Recommender(온라인) | ML Trainer(배치) |
| 효과 | 즉각적 취향 반영, 콜드스타트 대응 | "비슷한 사람"·피처 가중치 정교화 |

> **유의**: 이 구조는 엄밀한 강화학습(RL)이 아니라 **암묵 피드백(클릭/체류) + 지도학습 주기 재학습**입니다. 매 클릭마다 모델 가중치를 실시간 갱신하려면 컨텍스트 밴딧(contextual bandit)/온라인 러닝을 얹는 확장이 가능하나, 1차 구현은 위 2-루프가 난이도 대비 설명력이 가장 좋습니다.

### 6.5 피드백 루프 (Kafka와 연결)
`user.events`(클릭·체류·스크롤)가 이미 Kafka에 흐르고 있음 → 이걸 학습 데이터로 적재. **이 닫힌 루프가 핵심 어필 포인트**: "사용자 행동 → 이벤트 스트림 → 재학습 → 더 나은 추천"이 자동 순환.

```mermaid
flowchart LR
    U[사용자 상호작용] --> EV[user.events Kafka]
    EV --> S3[(이벤트 레이크<br/>MinIO/Parquet)]
    S3 -->|일/시간 배치| TR[재학습]
    TR --> REG[MLflow 등록]
    REG -->|A/B 통과| SRV[추천 서빙 갱신]
    SRV --> U
```

### 6.6 MLOps & 평가
- **모델 레지스트리**: MLflow로 실험 추적·버전·스테이징(Staging→Production)·원클릭 롤백.
- **재학습 트리거**: Airflow 스케줄(예: 매일 새벽) 또는 데이터 드리프트 감지 시.
- **오프라인 평가**: Recall@K, NDCG@K, AUC — 홀드아웃셋으로 배포 전 게이트.
- **온라인 평가**: A/B 테스트로 CTR·평균 체류시간·피드 이탈률 비교. 신모델은 트래픽 일부에만 노출 후 승격.
- **서빙 SLA**: 추천 응답 p95 < 100ms 목표(후보생성·랭킹 합산). 무거우면 후보 캐싱 + 비동기 사전계산.

### 6.7 부하/안정성 관점 (9장과 연계)
- Recommender는 stateless 추론 서비스 → HPA로 수평 확장 용이.
- LightGBM 추론은 CPU로 충분(밀리초) → LLM과 달리 부하테스트에서 병목 적음.
- 모델 로딩 실패/타임아웃 시 **인기순 폴백**으로 graceful degradation.

---

## 7. 데이터 모델 (요약)

PostgreSQL 주요 테이블:
- `users(id, email, password_hash, created_at)`
- `interests(user_id, keyword)` — 구독 키워드
- `articles(id, source, url, title, summary, published_at, lang, status)`
- `article_tags(article_id, tag)`
- `user_events(id, user_id, article_id, type, ts)` — 행동 로그(피드 랭킹용, Kafka에도 발행)

Qdrant payload: `{article_id, title, url, source, published_at, tags[]}`
Redis: `dedup:{hash}` (중복 판정), `feed:{user_id}` (캐시), `rl:{ip}` (rate limit)

---

## 8. 인프라 & 배포

### 7.1 환경 구성

```mermaid
flowchart TB
    subgraph K8s[Kubernetes Cluster]
        subgraph ns_app[namespace: app]
            gw[Gateway] --- svcs[도메인/AI 서비스 Deployments]
        end
        subgraph ns_data[namespace: data]
            kafka[Kafka - Strimzi]
            pg[(PostgreSQL)]
            qd[(Qdrant)]
            redis[(Redis)]
        end
        subgraph ns_obs[namespace: observability]
            prom[Prometheus]
            graf[Grafana]
            loki[Loki]
            tempo[Tempo]
        end
        subgraph ns_ml[namespace: ml]
            vllm[[vLLM]]
        end
    end
    CI[GitHub Actions] -->|build·test·push| REG[(Container Registry)]
    REG -->|deploy| K8s
```

- **로컬**: docker-compose 로 전체 스택 1커맨드 기동(개발 편의). 
- **클러스터**: kind / k3s + **Helm 차트**로 배포. Kafka는 **Strimzi 오퍼레이터**.
- **CI/CD**: GitHub Actions → lint·test → 이미지 빌드/푸시 → (ArgoCD 또는 helm upgrade) 배포. GitOps(ArgoCD)까지 하면 강한 인상.
- **IaC**: 클라우드로 올린다면 Terraform으로 클러스터/네트워크 프로비저닝(선택).

### 7.2 관찰성 (Observability) — 안정성 증명의 토대
- **메트릭**: Prometheus(서비스 RPS, p95/p99 지연, 에러율, JVM/Py 메모리, Kafka consumer lag).
- **로그**: Loki + 구조화 로그(trace_id 포함).
- **트레이싱**: OpenTelemetry → Tempo/Jaeger. MSA 구간별 병목 추적(게이트웨이→RAG→vLLM).
- **대시보드**: Grafana에 "서비스 헬스 / Kafka lag / RAG 지연 / LLM throughput" 패널.

---

## 9. 부하테스트 & 서버 안정성 전략 (실 사용자 없이)

포트폴리오에서 가장 차별화되는 부분. **"구현했다"가 아니라 "측정하고 개선했다"** 스토리를 만듭니다.

### 8.1 테스트 유형
| 유형 | 목적 | 도구 |
|------|------|------|
| Load | 목표 트래픽에서 SLA(p95<300ms 등) 충족 확인 | k6 |
| Stress | 한계점(breaking point) 탐색 | k6 (ramp-up) |
| Spike | 급증 시 자동확장·복구 검증 | k6 |
| Soak | 장시간(2~6h) 메모리 누수·자원 고갈 확인 | k6 |
| Pipeline | Kafka 처리량·consumer lag 한계 | 커스텀 producer |

### 8.2 현실적인 합성 트래픽
단순 반복 호출이 아니라 **실제 사용자 여정**을 시나리오화:
- 로그인 → 피드 조회 → 기사 열람 → RAG 질문 → 알림 구독
- 요청 사이 **think time**(랜덤 1~5초)으로 실제 패턴 모사.
- 사용자 비율 가중치(피드 조회 70% / RAG 질의 20% / 쓰기 10%).

k6 예시 스켈레톤:
```javascript
import http from 'k6/http';
import { sleep, check } from 'k6';

export const options = {
  scenarios: {
    browse: { executor: 'ramping-vus', exec: 'browse',
      stages: [{duration:'2m',target:200},{duration:'5m',target:200},{duration:'2m',target:0}] },
    rag:    { executor: 'constant-arrival-rate', exec: 'ask',
      rate: 20, timeUnit: '1s', duration: '9m', preAllocatedVUs: 50 },
  },
  thresholds: { http_req_duration: ['p(95)<300'], http_req_failed: ['rate<0.01'] },
};

export function browse() {
  const r = http.get(`${__ENV.BASE}/api/feed`);
  check(r, { 'feed 200': (x) => x.status === 200 });
  sleep(Math.random() * 4 + 1);
}
export function ask() {
  const r = http.post(`${__ENV.BASE}/api/rag/query`,
    JSON.stringify({ q: '최근 금리 이슈 요약' }), { headers: {'Content-Type':'application/json'} });
  check(r, { 'rag 200': (x) => x.status === 200 });
}
```

### 8.3 파이프라인(스트림) 부하
- 별도 **producer 스크립트**(Python/Java)로 `raw.articles`에 초당 수천 건 합성 기사 주입.
- 관찰: **consumer lag**(밀리는가?), end-to-end 지연(수집→인덱싱 완료까지), 파티션별 처리 균형.
- LLM 구간이 병목이면 Summarizer 컨슈머를 수평 확장(파티션 수 = 최대 병렬 컨슈머).

### 8.4 능동적 안정성 증명
- **HPA(오토스케일링)**: 부하 증가 시 파드가 실제로 늘어나는 그래프 캡처.
- **카오스 엔지니어링**: `kubectl delete pod`로 무중단 검증, Chaos Mesh로 네트워크 지연/장애 주입.
- **Kafka 내결함성**: 브로커 1대 다운 시 메시지 무손실 확인(복제 계수 ≥ 3).
- **회로차단기/타임아웃**: vLLM 지연·장애 시 RAG 서비스가 graceful degradation(캐시 답변/부분 결과).

### 8.5 포트폴리오 결과물 (Before/After 스토리)
> "k6로 점진 부하 → Grafana에서 p99 급증 지점 발견 → 원인 분석(예: DB 커넥션 풀 부족, Summarizer 파티션 부족) → 개선 → 재측정으로 p99 X→Y ms 감소"

이 한 편의 보고서(스크린샷 + 수치 + 원인/조치)가 면접에서 가장 강력합니다.

---

## 10. 단계별 구현 로드맵 (MVP → 확장)

| 단계 | 범위 | 산출물 |
|------|------|--------|
| **M1 (뼈대)** | Spring 모놀리식 분리 시작: Gateway + Auth + Content, Postgres, Next.js 피드 | 동작하는 풀스택 |
| **M2 (스트림)** | Collector + Kafka + Normalizer, 실시간 수집 파이프라인 | Kafka 데이터 흐름 |
| **M3 (AI)** | Python Summarizer + Embedder + Qdrant + vLLM, RAG 검색 | RAG 데모 |
| **M4 (개인화/알림)** | Curation Feed + Notification + user.events, 룰기반(인기+콘텐츠) 추천 | 개인화 피드 v1 |
| **M5 (ML 추천)** | Recommender + ML Trainer, ALS+LightGBM, MLflow, 피드백 루프, A/B | **ML 추천 v2** |
| **M6 (인프라)** | K8s 배포, Helm, CI/CD, 관찰성 스택 | 운영 가능한 클러스터 |
| **M7 (안정성)** | k6 부하테스트, HPA, 카오스, Before/After 보고서 | **차별화 포인트** |

각 단계가 독립적으로 데모 가능하도록 설계 → 중간에 멈춰도 포트폴리오로 성립.

---

## 11. 리스크 & 대응

| 리스크 | 영향 | 대응 |
|--------|------|------|
| LLM 추론 지연이 병목 | 전체 처리량 저하 | vLLM 연속배칭, Summarizer 수평확장, 비동기 분리 |
| GPU 자원 부족 | 로컬 LLM 구동 난이도 | 소형 양자화 모델, 요약은 배치, 데모는 캐시 활용 |
| 중복/스팸 기사 | 데이터 품질 저하 | Redis 해시 dedup, 본문 유사도(simhash) |
| 한국어 검색 정확도 | RAG 답변 품질 | 하이브리드 검색 + 리랭커 |
| 과도한 서비스 분리 | 개발 부담 | M1은 적게 시작, 점진 분리 |
| 추천 콜드스타트(데이터 부족) | 신규 유저/기사 추천 품질 | 콘텐츠기반(임베딩)+인기 폴백, 데이터 축적 시 협업필터 비중 ↑ |
| 추천 모델 드리프트 | 시간 경과로 정확도 저하 | 주기적 재학습, 오프라인 지표 게이트 + 온라인 A/B 모니터링 |

---

## 부록 A. 면접에서 받을 질문 대비 체크리스트
- "왜 Kafka인가?" → 스트림 유입 본질 + 요약/인덱싱 병렬화 + 백프레셔/재처리.
- "왜 폴리글랏인가?" → 도메인 트랜잭션은 Spring, ML은 Python 생태계.
- "서비스 간 통신 프로토콜은?" → 동기 REST(경계)/gRPC(내부 핫패스), 비동기 Kafka, 푸시 WebSocket/SSE. 회로차단기·타임아웃으로 복원력 확보.
- "RAG 환각은 어떻게 막았나?" → 출처 인용 강제 + 하이브리드 검색 + 리랭킹.
- "안정성은 어떻게 보장했나?" → k6 측정 + HPA + 카오스 + Kafka 복제 + 회로차단기.
- "추천은 어떻게 동작하나?" → 2단계(후보생성: 콘텐츠+협업필터+인기 / 랭킹: LightGBM), 콜드스타트 폴백, user.events 피드백 루프 재학습.
- "추천 성능은 어떻게 검증했나?" → 오프라인 NDCG/Recall@K 게이트 + 온라인 A/B(CTR·체류시간), MLflow 버전·롤백.
- "확장 병목은?" → consumer lag 모니터링, 파티션/컨슈머 수평 확장.
