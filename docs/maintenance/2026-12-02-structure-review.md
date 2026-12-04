# 프로젝트 구조 및 유지보수 검토

기준: `d45ed5e` (2026-12-02). 아래 수치는 이 커밋의 소스와 GitHub Actions 이력에서 확인했다. 운영 사용량이나 실행 성능 개선을 측정한 보고서는 아니다.

## 현재 구조와 설계 판단

| 계층 | 역할 | 판단 |
| --- | --- | --- |
| 루트 `latticedb` | 공개 API, 엔진 타입과 오류 변환 | 외부 계약을 유지하는 얇은 진입점으로 유지 |
| `internal/engine` | 트랜잭션, 쿼리, 그룹 커밋, 복구 조정 | 기능별 파일을 나누되 커밋과 복구의 소유권은 유지 |
| `internal/store` | 그래프 자료구조, 인덱스, 저장 델타 | 엔진을 역으로 참조하지 않는 경계 유지 |
| `internal/pagestore` | bbolt 트랜잭션, 페이지, savepoint | 저장 원자성과 예산을 담당하는 독립 계층 유지 |
| `internal/search` | 검색 계산 | 저장 계층과 독립된 계산 유지 |
| `internal/exporter` | 내보내기와 파일 게시 | 엔진과 분리된 파일 수명주기 유지 |

`go list`로 확인한 내부 의존 방향은 루트 → engine/exporter, engine → store/search/pagestore, store → search/pagestore다. 패키지를 더 늘려야 할 의존 순환은 확인되지 않았다.

운영 Go 파일은 engine 57개/31,402줄, store 43개/18,986줄이다. 특히 `query.go` 8,988줄, `db.go` 5,091줄에 책임이 집중되어 있다. 파일 크기는 변경 위험의 지표일 뿐 결함이나 분할의 충분한 근거는 아니다. 전체 패키지 재구성보다 변경하는 기능 단위로 파서·실행기·체크포인트 책임을 분리하는 편이 검증 범위를 좁힐 수 있다.

## 이번 정리의 범위

순서형 갱신의 `commitOrderedPages`는 기존 테스트에서만 호출하므로 `_test.go`로 옮기고, 단일 호출부뿐인 중간 래퍼 `commitOrderedPagesWithRejectionPolicy`는 합쳤다. 실제 운영 진입점은 `commitOrderedPageItems`를 직접 사용한다. 복구 예산 도입(`dcfc558`) 이후 사용되지 않는 `loadLatestLegacyWAL`과 `loadLatestLegacyWALContext`도 제거했다. 호출되는 예산 기반 구현과 legacy WAL 읽기는 유지한다. 공개 API, 그룹 커밋 순서, 오류 분류, ID 예약 복구, 저장 형식은 유지한다. 동작 검증은 기존 순서형 커밋·복구·실패 테스트로 수행한다.

체크포인트 테스트는 자동 작업자를 중지한 뒤 실제 `runBackgroundCheckpoint`를 한 번 직접 시작하도록 바꿨다. 발행 잠금 아래에서 작성자가 대기하는 기존 검증과 시간 제한은 유지했다. 실패 경로에서도 발행 차단을 해제하고 작업을 회수한다. 수정 후 로컬 반복 200회가 통과했다. Windows 실패의 정확한 지연 원인은 로그만으로 확정되지 않는다. 이 변경은 작업자 큐와 스케줄러에 대한 의존을 줄이며, 발행 전 준비 및 파일 I/O가 1초를 넘는 경우까지 해결했다고 주장하지 않는다.

## 후속 후보 적용

| 항목 | 적용 결과 | 보존하는 계약 |
| --- | --- | --- |
| 체크포인트 테스트 동기화 | 자동 작업자 대신 실제 백그라운드 작업을 직접 한 번 실행하고 실패 경로 정리 | 발행 중 작성자 대기, 기존 시간 제한 |
| push/PR 중복 CI | 열린 PR의 저장소·브랜치·head SHA가 모두 같은 경우에만 feature push 행렬 생략 | PR merge-ref, PR 이전 브랜치, 포크 PR, main, 태그, 수동 실행 전체 검사 |
| `query.go` 기능별 분리 | 파싱·계획 검증 함수를 `query_parser.go`로 이동 | 동일 패키지·심볼·함수 본문 |
| `db.go` 체크포인트 분리 | `checkpoint.go`와 `background_maintenance.go`로 이동 | DB 상태 소유권, 락·defer 순서, Close와 작성자 동기화 |

CI 선택은 `scripts/ci-test-gate.sh`가 수행한다. API 오류·응답 파싱 실패·선택 job 실패에서는 전체 테스트를 실행한다. 조회 시점에 PR이 아직 없으면 중복 실행이 남을 수 있으나 검사 누락보다 보수적인 결과다. 이벤트와 ref별 concurrency로 오래된 동일 계열 실행만 취소하며, PR merge-ref와 push, 릴리즈 태그는 서로 취소하지 않는다. 태그 실행은 자동 취소하지 않는다. `workflow_dispatch`로 수동 재검증도 가능하다.

API 호출 인자, 페이지 응답, 같은 SHA와 다른 SHA, 다른 저장소·브랜치, 닫힌 PR, 조회 실패·잘못된 JSON을 로컬 정책 테스트로 검증한다. 워크플로의 실패 fallback과 concurrency 설정은 구성 검증으로 확인하며, 실제 GitHub 실행 상태 전이는 아직 검증하지 않았다.

GitHub의 [이벤트 계약](https://docs.github.com/en/actions/reference/workflows-and-actions/events-that-trigger-workflows)과 [동시 실행 제어](https://docs.github.com/en/actions/how-tos/write-workflows/choose-when-workflows-run/control-workflow-concurrency)를 기준으로 PR merge-ref와 브랜치 실행을 분리했다.

CI 사례 `46820007779`(push, 약 6.9분)와 `46820055112`(PR, 약 6.1분)는 같은 SHA를 검사했다. 이는 실행 시작부터 갱신 시각까지의 경과 시간이며 과금 runner-minutes가 아니다. 최근 이력만으로 일일 실행 빈도나 실현 가능한 일일 절감량을 산정하지 않았다. 이번 선택 규칙은 PR이 이미 열린 상태에서 중복 push 행렬을 생략한다. 아직 원격의 비교 실행으로 검증하지 않았으므로 절감 추정치를 실측 성과로 보고하지 않는다.

최신 main CI `46833897312`와 v0.16.0 태그 CI `46833918804`는 Linux/Windows 성공, macOS 실행 전 취소였다. PR Windows 실패와는 별개다. 취소 원인은 확인되지 않았으므로 flaky test나 제품 결함으로 분류하지 않는다.

## 검증 범위와 제한

검색 인덱스가 없어 정확 검색과 `go list`, 호출부 및 Git 이력으로 확인했다. 사용자 수준 Yeoul 경로에는 DB가 없고 lock 파일만 있어 기억 조회를 수행할 수 없었다. 저장소 밖의 공개 API 사용자는 전수 확인하지 않았으므로 공개 심볼 제거와 저장 방식 변경은 이번 정리의 범위에 포함하지 않는다.

최종 로컬 검증은 모두 통과했다.

- `go test ./...`
- `go vet ./...`
- `go test ./...` (`conformance/go`)
- `go test ./internal/store ./internal/engine -run 'Test.*(Ordered|Recovery|LegacyWAL)' -count=1`
- `go test -race ./internal/engine -run 'TestForegroundUpdateWaitsForCheckpointPublication|TestOrdered' -count=1`
- 체크포인트 대상 시험 `-count=200`, `git diff --check`, gofmt 확인

실측 결과는 검증 성공과 운영 코드 24줄 제거다. 테스트 어댑터 이동과 문서 추가분은 별도이며, 바이너리 크기·CPU·메모리·CI 비용 절감은 측정하지 않았다. Windows CI는 이번 변경으로 재실행하지 않았다.


## 후속 작업 검증

분리 후 `query.go`는 6,526줄, `query_parser.go`는 2,473줄이다. `db.go`는 4,587줄, `checkpoint.go`는 400줄, `background_maintenance.go`는 114줄이다. 이는 코드 이동에 따른 책임 분리이며 코드 총량이나 실행 속도 감소를 의미하지 않는다.

Go AST에서 import와 앞서 제거한 테스트 전용 래퍼를 제외한 운영 선언 1,231개를 정규화해 기존 HEAD와 비교했고 일치했다. 즉 함수·타입·상수·변수 선언의 내용은 유지했다. 패키지 경계와 저장 형식은 변경하지 않았다.

CI 정책의 로컬 6개 테스트 그룹, `bash -n`, `actionlint`가 통과했다. 실제 원격 실행 시간 절감은 측정하지 않았다.


후속 변경의 정적 검사(`go vet ./...`), 적합성 테스트(`conformance/go`), 관련 경쟁 상태 검사(`Test.*(Checkpoint|Foreground|Close|Query|Ordered)`), Windows amd64 엔진 테스트 교차 컴파일이 통과했다. Windows 교차 컴파일은 Windows 런타임 시험을 대체하지 않는다.


문법 감사 해시는 도달 가능한 파서 함수들을 파일명과 소스 위치 순으로 결합하므로 파일 이동에도 변한다. 최초 전체 테스트에서는 이 감사 해시 검사 하나가 실패했다. 운영 선언 동일성, 기존 문법 행렬·AST 형태·런타임 테스트를 확인한 후 해시를 `8da13458a83d144039ee0a4429893af560729a3ebcbe926590a2ff4e048f6ec1`로 재감사했다. 문법 EBNF와 허용/거부 행렬은 변경하지 않았다.

문법 감사 해시 갱신 후 최종 `go test ./...` 전체가 통과했다. `go vet`, CI 정책 6개 테스트 그룹, `actionlint`, `git diff --check`도 다시 통과했다. 원격 CI·Windows 런타임·비교 CI 비용 측정은 미실행이며, 변경은 로컬 브랜치에 있다.

## 릴리즈 전 CI 선택 보완

동일 head의 열린 PR만으로 브랜치 검사를 생략하지 않는다. 충돌로 PR 워크플로가 시작되지 않을 수 있으므로, PR 상세에서 충돌 없음과 최신 head를 확인하고, 같은 저장소·브랜치·head SHA·base SHA·PR 번호에 연결된 `test.yml` 실행도 확인한다. 대기·실행 중이거나 성공한 실행만 중복 검사를 대체한다. 조회 오류, 비어 있는 실행, 실패·취소·승인 대기에서는 브랜치 전체 행렬을 유지한다. 이 추가 조건은 Actions 읽기 권한을 사용한다.

[GitHub의 충돌 시 PR 워크플로 제한](https://docs.github.com/en/actions/how-tos/troubleshoot-workflows)을 확인하고, 실행 유무·상태·식별자 및 API 실패를 회귀 테스트로 검증했다. 이전 6개 그룹 검증에 이 조건을 추가해 최종 정책은 9개 그룹이다.

## 원격 릴리즈 검사에서 확인한 테스트 수정

PR #279의 첫 macOS 실행은 `TestDumpUsesSingleGenerationDuringConcurrentWrites`에서 mmap 확장 보호 오류로 실패했다. 반복 dump와 50회 쓰기를 스케줄러에 맡겨 진행하던 시험을, 첫 노드 출력 뒤 dump를 정지하고 한 번의 쓰기를 커밋하는 시험으로 바꿨다. 재개한 출력은 이전 버전, 새 dump는 새 버전이어야 하며 속성의 존재도 확인한다. 일반·race 100회 반복이 통과했다. 운영 저장 코드와 mmap 보호 조건은 유지한다.

첫 Windows 실행은 `TestDeleteCheckedSavepointAndBudget`의 두 번째 트랜잭션이 열려 있어 파일 정리가 실패했다. 첫 트랜잭션의 defer는 재할당한 변수의 새 트랜잭션을 닫지 않으므로 두 번째 Begin 직후에도 Rollback을 등록했다. 관련 race 20회 반복과 Windows 테스트 교차 컴파일을 검증했다. 실제 Windows 재검증은 PR CI가 담당한다.
