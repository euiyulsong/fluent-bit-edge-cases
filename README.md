# Fluent Bit 운영 Edge Case 검증

Fluent Bit 운영에서 자주 맞닥뜨리는 edge case를 리서치하고, 각 항목을 **실제로 재현**한 뒤 **대응 설정**을 검증한 하네스입니다.
모든 측정은 목적지(sink)가 순번(`seq`)을 하나씩 세므로 **유실 수와 중복 수를 정확한 숫자로** 얻습니다.

- 리서치 정리: [docs/research.md](docs/research.md)
- 전체 edge case 측정 결과: `results/edge-cases.json` (+ 변형별 Fluent Bit 로그 `results/fb-logs/`)
- 20분 스트레스 결과: [results/stress-20min/](results/stress-20min/)

## 아키텍처

```mermaid
flowchart LR
    subgraph HOST["호스트 (WSL2)"]
        W["writer.py<br/>순번 라인 생성<br/>rate 스케줄 · 로테이션 · 초장문 주입"]
        LOG[("/logs/app.log<br/>(+ app.log.1 회전본)")]
        ORCH["오케스트레이터<br/>edge_cases.py / stress.py<br/>타임라인 이벤트 · 샘플링"]
        SINK["Sink 127.0.0.1:18080<br/>seq별 수신 횟수 집계<br/>유실 · 중복 · 지연 계산<br/>503 응답 토글"]
    end

    subgraph FB["Fluent Bit 컨테이너 (fluent/fluent-bit:4.2, --network host)"]
        TAIL["INPUT tail<br/>DB 오프셋 · read_from_head<br/>skip_long_lines · multiline.parser"]
        FILT["FILTER parser (선택)<br/>json · Reserve_Data"]
        BUF[("storage.type filesystem<br/>/data/storage<br/>total_limit_size")]
        OUT["OUTPUT http<br/>retry_limit · scheduler.cap<br/>workers"]
        MET["HTTP :2020<br/>/api/v2/metrics/prometheus"]
    end

    W -- "append" --> LOG
    LOG -- "tail 읽기" --> TAIL
    TAIL --> FILT --> BUF
    BUF -- "chunk 전송 (재시도)" --> OUT
    OUT -- "JSON POST /ingest" --> SINK
    ORCH -- "docker run/kill/stop" --> FB
    ORCH -- "503 토글 / 상태" --> SINK
    ORCH -- "지표 샘플링" --> MET
    ORCH -. "시작/종료" .-> W
```

- **데이터 경로**: writer → 로그 파일 → tail → (parser) → 버퍼 → http output → sink. 유실/중복은 sink가 순번으로 판정합니다.
- **제어 경로**: 오케스트레이터가 Fluent Bit 컨테이너를 죽이거나 재시작하고, sink의 응답 상태를 바꿔 목적지 장애를 만듭니다.
- **관측 경로**: Fluent Bit 지표(재시도, 드롭, chunk 수)와 sink 집계를 같은 시점에 샘플링해 비교합니다.

## 환경

| 항목 | 값 |
|------|-----|
| Fluent Bit | `fluent/fluent-bit:4.2` (v4.2.8), Docker 컨테이너, `--network host` |
| 호스트 | WSL2 (Linux 6.18), 32 vCPU, 30 GiB RAM, Docker 29.1.3 |
| 목적지 | 루프백 HTTP sink (Python, 표준 라이브러리) — 순번별 수신 횟수 집계, 503 응답 가능 |
| 입력 | 순번이 붙은 JSON 라인을 쓰는 writer (rate 스케줄, rename/copytruncate 로테이션, 초장문 라인 주입) |

> 주의: 단일 노드, 단일 Fluent Bit, 목적지도 로컬 Python 프로세스입니다. 실제 운영 네트워크 지연, 여러 노드, 실제 백엔드(Elasticsearch/Loki/S3 등)의 처리량 한계는 포함되지 않습니다.

## 요약: 무엇이 유실/중복되는가

| # | 시나리오 | 변형 | 기록된 유실 | 기록된 중복 | 판정 |
|---|----------|------|------------:|------------:|------|
| C1 | 목적지 30초 장애 (1,000 lines/s, 60s) | A. `retry_limit 3` + memory | **7,001** | 0 | 재시도 소진 후 폐기 → 유실 |
| | | B. `no_limits` + filesystem | **0** | 0 | 장애 후 전량 복구 |
| C2 | 목적지 장애 중 백프레셔 | A. `mem_buf_limit 2M`, 20초 장애 (5k/s) | **0** | 0 | 입력 일시정지(paused/overlimit), 유실 없음 |
| | | B. `storage.total_limit_size 10M`, 60초 장애 (5k/s) | **276,366** (92%) | 0 | 디스크 상한 초과 시 **가장 오래된 chunk 삭제** |
| C3 | SIGKILL 후 재시작 (1k/s, 10~20초 다운) | A. memory + DB | **103** | 0 | 메모리 chunk 유실 |
| | | B. filesystem + DB | **0** | 0 | **권장 구성** |
| | | C. filesystem, DB 없음, `read_from_head off` | **10,193** | 0 | 다운타임 동안 쓴 로그 누락 |
| | | D. filesystem, DB 없음, `read_from_head on` | 0 | **10,005** | 파일 전체 재읽기로 중복 |
| C4 | 10초마다 로테이션 (1k/s) | A. rename, 정확한 경로 | 0 | 0 | 정상 |
| | | B. rename, `/logs/app*` 와일드카드 | 0 | **30,001** | 회전본(`app.log.1`)을 새 파일로 재수집 |
| | | C. copytruncate | 0 | 0 | 이번 부하에서는 문제 없음 |
| C5 | Java 스택트레이스 (200 이벤트 × 5줄) | A. multiline 없음 | — | — | **1,000 레코드** (쪼개짐) |
| | | B. `multiline.parser` | — | — | **200 레코드** (정확히 묶임) |
| C6 | 비정상 JSON 10% 섞임 | A. 파서 없음 | — | — | 1,000건 모두 전달 (100건은 seq 없음) |
| | | B. parser 필터 + `Reserve_Data on` | — | — | 1,000건 모두 전달 (A와 동일) |
| C7 | 200KB 라인 1개 (`Buffer_Max_Size 16k`) | A. `Skip_Long_Lines off` | 1 | 0 | 라인 조각(잘린 레코드 1개) 전달, 이후 라인은 정상 |
| | | B. `Skip_Long_Lines on` | 1 | 0 | 긴 라인만 버림 (잘린 조각 없음) |

유실은 `(기록한 순번 수) − (sink가 받은 고유 순번 수)`, 중복은 같은 순번이 두 번 이상 도착한 횟수입니다.
C5/C6은 순번 대조가 아니라 **수신 레코드 수**로 판정했습니다.

### 핵심 발견 (운영 관점)

1. **`retry_limit`은 기본적으로 유실 설정입니다.** 장애가 재시도 한도보다 길면 chunk가 버려집니다. 7,001건 유실은 Fluent Bit의 `fluentbit_output_dropped_records_total` 지표가 **정확히 7,001**로 노출했습니다 → 이 지표로 알림을 걸 수 있습니다.
2. **장애를 견디려면 `no_limits` + filesystem 버퍼가 필요하고, 디스크 상한(`storage.total_limit_size`)은 "상한 초과 시 오래된 데이터부터 버린다"는 뜻입니다.** C2-B에서 60초 장애 시 입력의 92%가 사라졌습니다. 상한은 디스크 크기가 아니라 **허용 가능한 장애 시간 × 입력량**으로 잡아야 합니다.
3. **백프레셔(`mem_buf_limit`)는 이 구성에서 유실이 아니라 지연으로 나타났습니다.** tail은 파일에 데이터가 남아 있어서 입력이 일시정지된 뒤 재개되었습니다(로그에 `paused`/`overlimit`).
4. **DB 파일 없이 재시작하면 `read_from_head` 설정에 따라 유실 또는 중복이 납니다.** 둘 다 실측됐습니다(C3-C, C3-D). **DB + filesystem 버퍼**가 유일하게 0/0이었습니다.
5. **와일드카드 경로는 회전본을 다시 읽습니다.** 실측 중복 30,001건 (C4-B). 정확한 경로를 쓰거나 `exclude_path`로 회전본을 제외해야 합니다.
6. **Multiline은 명시적 `multiline.parser`가 필요합니다.** 없으면 한 이벤트가 5레코드로 쪼개졌습니다 (1,000 vs 200).
7. **파서 실패 레코드는 삭제되지 않았습니다(C6).** 다만 이 테스트는 "전달 여부"만 확인했고, 파싱된 필드 구조 차이는 측정하지 않았습니다.
8. **초장문 라인 (C7)** — 공식 문서는 `Skip_Long_Lines off`일 때 파일 수집이 **중단(stall)** 된다고 설명하지만, **4.2.8에서는 중단이 재현되지 않았습니다.** 대신 로그에 `lines are too long. Skipping file.`이 반복되고, 잘린 조각 1개가 레코드로 나갔습니다. 즉 **두 설정 모두 긴 라인 1개 유실**이고, off는 **깨진 레코드를 추가로 내보냅니다.** 버전별 동작이 다를 수 있으니 `Skip_Long_Lines on`을 명시하고, 위 로그 메시지를 알림으로 잡으세요. (stall이 나는 조건, 예: 줄바꿈 없이 오래 머무는 경우는 이번에 테스트하지 않았습니다.)

## 20분 스트레스 테스트 (peak 포함)

[`harness/stress.py`](harness/stress.py)가 writer 스케줄을 **합계 1,200초(20분)** 로 고정해 실행했습니다. 드레인(writer 종료 후 남은 데이터 전송)은 예산 밖이며 별도로 기록했습니다.

| 구간 | 입력 | 길이 | 목적지 상태 |
|------|------|------|-------------|
| baseline | 5,000 lines/s | 4분 | 정상 |
| **peak** | **40,000 lines/s** (약 9 MB/s) | 5분 | 정상 |
| sink-outage | 5,000 lines/s | 3분 | 503 응답 |
| recovery | 5,000 lines/s | 4분 | 정상 복귀 |
| **peak-2** | **40,000 lines/s** | 4분 | 정상 |

설정은 운영형으로 맞췄습니다: filesystem 버퍼, DB, `retry_limit no_limits`, `storage.total_limit_size 2G`, `scheduler.cap 30`, output `workers 2`, `skip_long_lines on`. 실제 설정은 [results/stress-20min/fluent-bit.conf](results/stress-20min/fluent-bit.conf).

| 지표 | 결과 |
|------|------|
| 기록한 라인 | 24,899,914 |
| 유실 / 중복 | **0 / 0** |
| 목적지 503 응답 → Fluent Bit 재시도 | 1,123 → 재시도 1,123, 최종 실패 0 |
| `fluentbit_output_dropped_records_total` | 0 |
| writer 실측 시간 | 1,200.1초 |
| 드레인 (예산 밖) | 1초 |
| peak 구간 처리 | 40k/s를 밀리지 않고 처리 (peak 구간 샘플 기준 지연 p99 약 0.9초) |
| 장애 구간 | 장애 동안 filesystem 버퍼에 chunk 181개 적재 (약 0.9M 라인 밀림), 복구 후 약 20k/s로 따라잡아 약 1분 내 정상화 |
| Fluent Bit 리소스 | CPU 1~15%, 메모리 16~30 MiB |
| 경고 로그 | 2,427줄 (재시도 경고 위주) |

**해석 주의**: sink의 지연 백분위수(`lag_p99`, `lag_max`)는 **누적값**이라 장애 구간 레코드가 계속 포함됩니다. 그래서 종료 시점 p99 147초, 최대 199초는 "180초 장애 + 따라잡기" 시간을 반영한 값이고, 실제 정상화는 복구 후 약 1분이었습니다. 샘플별 `received` 증가율로 구간 처리량을 보는 편이 정확합니다.

## 권장 구성 (테스트로 검증된 패턴)

```ini
[SERVICE]
    storage.path              /data/storage
    storage.sync              normal
    storage.backlog.mem_limit 5M
    scheduler.cap             30          # 장애 허용 시간에 맞춰 조정

[INPUT]
    name             tail
    path             /var/log/app/app.log   # 정확한 경로 (와일드카드 금지, 또는 exclude_path)
    db               /data/tail.db          # 입력마다 고유 DB 경로
    db.sync          normal
    read_from_head   off
    rotate_wait      5
    storage.type     filesystem             # 메모리 chunk 유실 방지
    skip_long_lines  on                     # 긴 라인이 파일 수집을 망가뜨리지 않게
    buffer_max_size  64k

[OUTPUT]
    name             http                   # 실제 백엔드로 교체
    match            app
    retry_limit      no_limits              # 장애 중 데이터 폐기 방지
    storage.total_limit_size 2G             # 디스크 상한 = 허용 장애 시간 × 입력량 기준으로 산정
    workers          2
```

알림 권장 지표 (실측에서 값이 변하는 것을 확인함):
- `fluentbit_output_dropped_records_total` 증가 → 즉시 알림 (C1-A에서 유실량과 정확히 일치)
- `fluentbit_output_retries_failed_total` 증가
- `fluentbit_output_retries_total` 급증 (목적지 장애 신호)
- 로그의 `lines are too long`, `paused`/`overlimit`

## 테스트 한계 (정직하게)

- C6은 "전달 여부"만 확인했습니다. 파싱 결과 필드 차이는 측정하지 않았습니다.
- C7은 공식 문서의 stall 동작을 재현하지 못했습니다. 버전/조건 의존일 수 있습니다.
- C1~C4의 로그는 저장하지 않았습니다(저장 기능은 C7 재실행 때 추가). 지표는 `results/edge-cases.json`의 `final_metrics`/`snapshots`에 있습니다.
- C1~C4 테스트에서는 `scheduler.cap`을 10으로 낮췄습니다 (복구를 빠르게 보기 위해). 운영값과 다릅니다.
- 디스크를 실제로 가득 채우는 테스트(E9), 종료 시 backlog flush(E10), 목적지 throttling은 **리서치만** 했고 측정하지 않았습니다.
- 목적지는 Python sink입니다. 40k/s를 밀리지 않은 결과는 **이 sink의 성능과 Fluent Bit 성능이 섞인** 값입니다. 실제 백엔드에서는 다를 수 있습니다.
- 단일 실행입니다. 반복 실험이나 통계적 신뢰구간은 없습니다.

## 재현 방법

```bash
# 사전 조건: docker, python3 (표준 라이브러리만 사용)
docker pull fluent/fluent-bit:4.2

# edge case 전체 (약 13분)
python3 harness/edge_cases.py --out results/edge-cases.json

# 특정 케이스만 (결과는 기존 파일에 병합)
python3 harness/edge_cases.py --only C7 --out results/edge-cases.json

# 20분 스트레스 (writer 합계 1200초, 드레인은 예산 밖)
python3 harness/stress.py --out-dir results/stress-20min
```

실행 중 임시 데이터는 `FB_RUNS_DIR`(기본: 시스템 temp 아래 `fb-edge-runs`)에 쌓입니다. 스트레스 실행은 최대 약 5 GB를 씁니다.

## 구조

```
README.md                  이 문서
docs/research.md           edge case 리서치 (증상/원인/대응, 출처)
harness/common.py          sink, writer, Fluent Bit 컨테이너 제어, 설정 생성기
harness/writer.py          순번 라인 writer CLI
harness/edge_cases.py      C1~C7 매트릭스 (naive vs 대응 설정)
harness/stress.py          20분 스트레스 (phase 스케줄, 샘플링)
results/edge-cases.json    edge case 측정 결과
results/fb-logs/           C7 Fluent Bit 로그
results/stress-20min/      스트레스 요약, 샘플(10초 간격), 사용한 설정, 경고 로그
```

## 참고 자료

- [Backpressure](https://docs.fluentbit.io/manual/administration/backpressure)
- [Buffering and storage](https://docs.fluentbit.io/manual/administration/buffering-and-storage)
- [Scheduling and retries](https://docs.fluentbit.io/manual/administration/scheduling-and-retries)
- [Tail input](https://docs.fluentbit.io/manual/data-pipeline/inputs/tail)
- [Fluent Bit blog: a practical guide for avoiding data loss and backpressure problems](https://fluentbit.io/blog/2024/01/29/a-practical-guide-for-avoiding-data-loss-and-backpressure-problems-with-fluent-bit)
- [oneuptime: diagnosing Fluent Bit re-reading rotated files with saved offsets](https://oneuptime.com/blog/post/2026-11-15-how-to-diagnose-fluent-bit-re-reading-rotated-files-with-saved-offsets/view)
- [AWS: FireLens docker buffer limit](https://docs.amazonaws.cn/en_us/AmazonECS/latest/developerguide/firelens-docker-buffer-limit.md)
