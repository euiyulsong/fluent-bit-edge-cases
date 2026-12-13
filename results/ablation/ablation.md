# Ablation 결과 (트래픽 합계 300.0s, 조합 8개)

| 순위 | 조합 | 유실 | 중복 | lag p99(s) | lag max(s) | paused/overlimit 로그 | dropped 지표 | 피크 중 storage 지표 |
|---|---|---:|---:|---:|---:|---:|---:|---|
| 1 | memory\|retry=no_limits\|guard=on | 0 | 0 | 26.9 | 30.4 | 24 | 0 | mem 50.0MB, fs chunks 0 |
| 2 | memory\|retry=no_limits\|guard=off | 0 | 0 | 27.2 | 28.0 | 0 | 0 | mem 142.3MB, fs chunks 0 |
| 3 | memory\|retry=3\|guard=on | 0 | 0 | 27.9 | 29.8 | 30 | 0 | mem 50.0MB, fs chunks 0 |
| 4 | filesystem\|retry=no_limits\|guard=off | 0 | 0 | 28.2 | 28.4 | 0 | 0 | mem 9.7MB, fs chunks 89 |
| 5 | memory\|retry=3\|guard=off | 0 | 0 | 28.5 | 28.8 | 0 | 0 | mem 142.4MB, fs chunks 0 |
| 6 | filesystem\|retry=3\|guard=off | 8,437 | 0 | 27.3 | 29.6 | 0 | 8,437 | mem 9.9MB, fs chunks 88 |
| 7 | filesystem\|retry=no_limits\|guard=on | 398,238 | 0 | 19.2 | 19.4 | 0 | 398,238 | mem 9.8MB, fs chunks 52 |
| 8 | filesystem\|retry=3\|guard=on | 399,993 | 0 | 17.8 | 18.0 | 0 | 399,993 | mem 9.7MB, fs chunks 51 |
