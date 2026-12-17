# ChannelCast (한국어 가이드)

**크리에이터와 AI 에이전트를 위한 초경량·로컬 퍼스트·멱등 글로벌 멀티채널 배포 CLI & MCP 서버**

Docker·Postgres·Redis·Temporal 없이 **Python + SQLite WAL 단일 파일**만으로 YouTube Shorts, Instagram(Reels·Carousel), Facebook(Reels·Album), Threads(단건·타래 체인)를 다국어 채널에 안전하게 배포합니다.

---

## 핵심 강점

- **단계별 멱등성 & Lease 점유**: 업로드 중간에 장애가 나도 `retry` 시 이미 완료된 영상 업로드를 건너뛰고 실패한 스텝(댓글·자막·후속 타래)부터 안전하게 재개합니다.
- **다국어 채널 언어 오염 사전 차단**: 외국어 채널에 원어 텍스트/파일이 섞여 들어가는 사고를 외부 API 호출 전에 `HARD_FAIL`로 차단합니다.
- **플랫폼 정책·쿼터·토큰 거버넌스**: YouTube PT 자정 기준 일일 쿼터 예약/환불/자막 익일 이연, Meta `X-App-Usage`/`X-Business-Use-Case-Usage` 스로틀링, Threads 60일 토큰 자동 갱신, 수동 서킷 브레이커(`circuit open/close`).
- **AI 에이전트 네이티브**: 전 명령 `--json` 출력, Pydantic JSON Schema 추출(`schema`), 내장 stdio MCP 서버(`channelcast mcp`, `dry_run=true` 기본값).
- **플러그인 확장성**: Python `entry_points`(`channelcast.adapters`, `channelcast.gates`)로 코어 수정 없이 TikTok·X·Bluesky 등 확장 가능.

---

## 빠른 시작

```bash
# 1. 설치
uv tool install "git+https://github.com/replex-me/channelcast.git"

# 2. 30초 즉시 데모 (계획 + 드라이런)
channelcast init --dir ./my-channels --demo
cd ./my-channels
channelcast doctor
channelcast plan --episode episodes/sample-ep01
channelcast dispatch --dry-run --include-future

# 3. 실제 운영 시 인증
channelcast auth login --channel en --platform youtube
channelcast auth login --channel en --platform instagram --token-type system_user
```

전체 영문 문서와 아키텍처·플러그인 가이드는 [README.md](README.md) 및 [CONTRIBUTING.md](CONTRIBUTING.md)를 참고하세요.
