# NewsFlow

실시간 뉴스 큐레이션 + RAG + 개인화 추천 플랫폼 (포트폴리오 프로젝트).

## 현재 상태
- **설계 단계** — 코드 없음. `architecture.md` + `mockup.html`만 존재.
- 다음 단계: M1 (Spring Gateway + Auth + Content + Next.js + Postgres). `architecture.md:471-483` 로드맵 참고.

## 참고 문서 (단일 진실원)
- `architecture.md` — 전체 아키텍처, 기술 선택 근거, MSA 분리, Kafka 토픽, RAG 파이프라인, ML 추천, 부하테스트, M1~M7 로드맵
- `mockup.html` — 반응형 UI 목업 6화면 (단일 HTML + Tailwind CDN + Lucide). 브라우저에서 `open mockup.html`

## 기술 스택 요약
| 영역 | 선택 |
|------|------|
| 도메인 백엔드 | Java / Spring Boot 3 + Spring Cloud Gateway + Resilience4j |
| AI/RAG 백엔드 | Python / FastAPI |
| 프론트엔드 | Next.js (TypeScript), Tailwind |
| 메시징 | Kafka + Schema Registry (Avro) |
| DB | PostgreSQL · Qdrant(벡터) · Redis(캐시/dedup/rate limit) · MinIO |
| LLM 서빙 | vLLM (운영) / Ollama (개발) |
| ML | LightGBM(랭커) + implicit ALS(협업필터), MLflow, Feast |
| 인프라 | Docker · k3s/kind · Helm · Strimzi(Kafka 오퍼레이터) |
| 관찰성 | Prometheus · Grafana · Loki · Tempo · OpenTelemetry |
| 부하테스트 | k6 |

## 디렉터리 규약 (예정)
```
NewsFlow/
├── architecture.md       # 설계 문서 — 항상 최신 유지
├── mockup.html           # UI 목업 (단일 파일 유지)
├── CLAUDE.md             # 이 파일
├── .claude/              # 하네스 설정 (settings.json, hooks)
├── services/             # 마이크로서비스
│   ├── gateway/          # Spring Cloud Gateway
│   ├── auth/             # Spring Boot
│   ├── content/          # Spring Boot
│   ├── collector/        # Spring Boot
│   ├── notification/     # Spring Boot
│   ├── summarizer/       # Python FastAPI
│   ├── embedder/         # Python FastAPI
│   ├── rag/              # Python FastAPI
│   └── recommender/      # Python FastAPI
├── web/                  # Next.js 프론트엔드
├── infra/                # Helm 차트, k8s 매니페스트, docker-compose
└── load/                 # k6 부하테스트 스크립트
```

## 작업 원칙
- **설계 우선**: 코드와 `architecture.md`가 어긋나면 먼저 문서를 업데이트하고 합의 후 코드 변경.
- **폴리글랏 경계**: Java↔Python 내부 통신은 **Kafka(비동기 파이프라인)** 또는 **gRPC(동기 핫패스)**. REST는 외부/게이트웨이 경계에만.
- **목업 변경**: `mockup.html`은 단일 파일 유지. 본격 UI 구현은 `web/` (Next.js)로 분리해서 진행 — 목업에 SPA 빌드 도구 섞지 말 것.
- **MVP 우선**: 한 번에 모든 서비스 만들지 않음. M1→M7 단계대로 진행.
- **AI 콘텐츠 시각 구분**: UI에서 AI 생성물은 항상 `ai-box` 스타일(옅은 보라 + `sparkles` 아이콘)로 표시 — 환각 방지 시그널.

## 가드레일 (`.claude/settings.json` + hooks)
다음은 하네스가 자동 차단:
- `.env`, `.env.*`, `*.pem`, `*.key`, `secrets/**` 파일 편집/생성 — `block-secrets.sh` 훅
- `git push --force` / `-f`, `git reset --hard`, `git clean -fd`, `sudo`, `rm -rf /|~|$HOME`
- 일반 dev 명령(ls, git status/diff/log, npm, mvn, gradle, docker compose, kubectl 읽기, python3, pytest)은 사전 허용

차단 우회가 필요하면 사용자 승인 프롬프트가 뜨므로, 정당한 사유가 있을 때만 진행.

## 자주 쓰는 명령
- 목업 열기: `open mockup.html`
- (예정) 로컬 스택: `docker compose -f infra/docker-compose.yml up -d`
- (예정) 부하테스트: `k6 run load/feed-browse.js`
- (예정) Spring 서비스: `./gradlew :services:gateway:bootRun`
- (예정) Python 서비스: `cd services/rag && uvicorn main:app --reload`
