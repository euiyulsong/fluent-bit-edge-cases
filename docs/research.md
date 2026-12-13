# Fluent Bit 운영 Edge Case 리서치

조사일: 2026-12 · 테스트 대상 이미지: `fluent/fluent-bit:4.2` (v4.2.8)

각 항목은 **증상 → 원인 → 대응** 순서로 정리했다. "테스트" 열이 `✅`인 항목은 이 저장소의 하네스로
재현/검증한 것이고, `📖`는 공식 문서·문서 기반으로만 정리한 것이다 (결과는 [README](../README.md) 참조).

| # | Edge case | 증상 | 테스트 |
|---|-----------|------|--------|
| E1 | Output 장애 + 재시도 한도 | 장애 복구 후에도 chunk가 사라짐 | ✅ C1 |
| E2 | 백프레셔 (`mem_buf_limit`, `total_limit_size`) | 입력 일시정지 또는 가장 오래된 데이터 삭제 | ✅ C2 |
| E3 | 프로세스 강제 종료 (OOM, SIGKILL, 노드 장애) | 메모리 버퍼 유실, 재시작 시 중복/누락 | ✅ C3 |
| E4 | 로그 로테이션 (rename / copytruncate / 와일드카드) | 로테이션 파일 중복 수집 | ✅ C4 |
| E5 | Multiline (Java 스택트레이스) | 한 이벤트가 여러 레코드로 쪼개짐 | ✅ C5 |
| E6 | 파싱 실패 (비정상 JSON) | 파싱 실패 레코드 유실 여부 | ✅ C6 |
| E7 | 초장문 라인 (`Buffer_Max_Size` 초과) | 파일 수집이 멈춤 (stall) | ✅ C7 |
| E8 | 장기 장애 후 재시도 간격 (`scheduler.cap`) | 복구가 수 분 지연 | 📖 (테스트에서는 cap=10으로 축소) |
| E9 | 디스크 가득 참 | 신규 chunk 쓰기 실패 → 유실 | 📖 |
| E10 | 정상 종료 시 backlog 처리 | 종료 중 미전송 데이터 | 📖 |
| E11 | 처리량 한계 (worker 수, sink 병목) | 입력 대비 처리 지연 증가 | ✅ stress |
| E12 | 모니터링 지표 | retry/drop을 알 수 없음 | ✅ (metrics 수집) |

## E1. Output 장애와 재시도 한도

- 재시도 한도(`retry_limit`)를 넘기면 해당 chunk는 **기본적으로 폐기**된다. 장애가 한도 시간보다 길면 유실.
- `retry_limit no_limits`(또는 `False`)로 무제한 재시도가 가능하다.
- 재시도는 지수 백오프 + jitter. 기본 `scheduler.cap`(최대 대기)이 크면 장애 복구 후에도 다음 재시도까지 오래 기다린다.
- 대응: 장기 장애를 견뎌야 하면 `retry_limit no_limits` + filesystem 버퍼 + 적절한 `scheduler.cap`.
- 출처: [Scheduling and retries](https://docs.fluentbit.io/manual/administration/scheduling-and-retries)

## E2. 백프레셔

- `Mem_Buf_Limit`을 넘기면 해당 input이 **일시 정지**된다. 데이터는 버려지지 않지만(tail은 파일에 남아 있음) 지연이 생긴다.
  - 단, 공식 문서는 이 방식을 "메모리 보호를 위해 데이터 유실을 감수하는 설정"으로 설명한다. push형 input(예: syslog, forward)에서는 실제 유실이 된다.
- `storage.type filesystem`이면 `Mem_Buf_Limit`은 무시되고 `storage.max_chunks_up`을 넘는 chunk가 디스크로 간다.
- `storage.total_limit_size`(output 단위)에 도달하면 **가장 오래된 chunk부터 삭제**된다 (AWS 가이드 및 문서 기반). 디스크 상한의 대가다.
- `storage.pause_on_chunks_overlimit on`이면 filesystem도 mem_buf_limit처럼 input을 정지시킨다.
- 출처: [Backpressure](https://docs.fluentbit.io/manual/administration/backpressure), [Buffering and storage](https://docs.fluentbit.io/manual/administration/buffering-and-storage), [Fluent Bit blog: avoiding data loss and backpressure](https://fluentbit.io/blog/2024/01/29/a-practical-guide-for-avoiding-data-loss-and-backpressure-problems-with-fluent-bit)

## E3. 강제 종료와 재시작

- 메모리 버퍼에만 있던 chunk는 SIGKILL/OOM kill 시 사라진다. `storage.type filesystem` + `storage.sync normal`로 chunk가 디스크에 남는다.
- tail의 read offset은 DB 파일(`db`)에 저장된다. DB가 없으면 재시작 시
  - `Read_from_Head off`(기본): 다운타임 동안 쓰인 로그가 **누락**
  - `Read_from_Head on`: 파일 전체를 다시 읽어 **중복**
- 대응: `db` 지정 + filesystem 버퍼. DB 파일은 input마다 고유 경로여야 한다.
- 출처: [Tail input](https://docs.fluentbit.io/manual/data-pipeline/inputs/tail)

## E4. 로그 로테이션

- `Rotate_Wait`(기본 5초)은 로테이션 이후에도 옛 파일 fd를 유지하는 시간이다. 이 시간 안에 못 읽은 데이터는 누락될 수 있다.
- **와일드카드 함정**: `Path /var/log/app*`이 `app.log.1`(회전본)까지 잡으면 회전본을 새 파일로 보고 **처음부터 다시 읽어 중복**이 난다.
  - 대응: 정확한 경로 지정, 또는 `Exclude_Path`로 회전본 제외.
- `copytruncate`는 복사와 truncate 사이에 쓰인 데이터가 경합으로 누락/중복될 수 있다. 가능하면 `rename-and-create`를 쓴다.
- `DB.compare_filename`: `on`이면 inode와 파일명을 모두 확인. inode는 삭제 후 재사용될 수 있어 inode만으로는 약하다.
- 출처: [Tail input](https://docs.fluentbit.io/manual/data-pipeline/inputs/tail), [oneuptime: diagnosing re-reading rotated files](https://oneuptime.com/blog/post/2026-11-15-how-to-diagnose-fluent-bit-re-reading-rotated-files-with-saved-offsets/view)

## E5. Multiline

- 구 방식(`Parser`, `Parser_Firstline`, `Parser_N`)과 신 방식(`multiline.parser`)을 **동시에 쓰면 안 된다**. 신 방식 사용 시 tail의 구 옵션을 모두 제거한다.
- 시작 라인 패턴이 모호하면 여러 이벤트가 한 레코드로 합쳐지거나 반대로 쪼개진다. `flush_timeout`이 짧으면 긴 스택이 잘린다.
- 테스트 결과: 1000 물리 라인(200 이벤트 × 5줄)이 multiline 없이는 1000 레코드, `multiline.parser`로는 200 레코드로 정확히 묶였다.

## E6. 파싱 실패

- `parser` 필터는 파싱에 실패한 레코드를 **원본 그대로 통과**시킨다(삭제하지 않음). 대신 필드 구조가 달라지므로 downstream 인덱싱 스키마가 깨질 수 있다.
- `Reserve_Data on`은 파싱 성공 시에도 원본 필드를 남긴다.
- 시간 필드 파싱 실패 시 `Time_Key`가 fallback되는지 downstream에서 확인해야 한다 (이 저장소에서는 미테스트).

## E7. 초장문 라인

- `Buffer_Max_Size`(기본 32k)를 넘는 라인이 오면 **기본 동작은 해당 파일 수집 중단(stall)** 이다. 이후 라인은 모두 읽히지 않는다.
- `Skip_Long_Lines on`이면 그 라인만 버리고 계속 읽는다.
- 테스트 결과: 아래 README의 C7 표 참조.

## E8. 장기 장애 후 복구 지연

- 재시도 대기 시간은 지수 증가하며 `scheduler.cap`으로 상한을 둔다. 장애가 길면 복구 후에도 대기가 길어진다.
- 테스트에서는 `scheduler.cap 10`으로 낮춰 복구를 빠르게 관찰했다. 운영에서는 기본값을 그대로 두지 말고 장애 허용 시간에 맞춰 값을 명시적으로 정한다 (기본값과 복구 지연의 정확한 수치는 버전별 문서 확인 필요, 이 저장소에서는 측정하지 않았다).

## E9. 디스크 가득 참

- `storage.total_limit_size`를 두지 않으면 디스크가 가득 찰 때까지 chunk가 쌓이고, 이후 쓰기 실패 시 신규 데이터가 유실된다.
- 대응: 상한을 두고(`storage.total_limit_size`), 디스크 사용량과 `storage.path` 여유를 알림으로 감시.
- 이 저장소에서는 디스크를 실제로 가득 채우는 테스트는 하지 않았다(WSL 디스크 보호). 📖

## E10. 정상 종료 시 backlog

- `storage.backlog.flush_on_shutdown on`이면 종료 시 디스크에 남은 chunk를 전송 시도한다. 종료 유예 시간(`docker stop -t`, `terminationGracePeriodSeconds`)이 짧으면 끝나지 않는다. 📖

## E11. 처리량

- output `workers`를 늘려 전송 병렬성을 올린다. 단 sink(목적지)가 병목이면 backlog만 커진다. stress 결과의 `lag` 지표로 판단한다.

## E12. 모니터링

- Fluent Bit는 `http_server on`일 때 `/api/v2/metrics/prometheus`를 제공한다. 알림 후보:
  - `fluentbit_output_retries_total`, `fluentbit_output_retries_failed_total`, `fluentbit_output_dropped_records_total` (drop 발생 즉시 알림)
  - storage 관련 지표(디스크 chunk 수/크기)
- 테스트에서 실제로 노출되는 지표 이름은 [results](../results/) 아래 JSON의 `snapshots`/`final_metrics`에 기록됐다.
