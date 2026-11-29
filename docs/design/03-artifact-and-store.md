# 03 — Artifact, 서명, 내구 저장소

## 1. 결정

Protrus의 이식 가능한 배포 단위는 **content-addressed artifact**다. artifact는 작성자가 제공한
선언과 파일만 담고, 서버가 배포 중 관찰한 상태는 별도 deployment record에 둔다. 이 분리는
Protean의 `ModuleDescriptor`에서 `usedSharedLibs`를 서명 대상에서 제외한 원칙을 일반화한 것이다.

```text
artifact (.ptm 또는 directory)
├── manifest.json          # canonical manifest
├── component.wasm         # P2 in-process payload, 또는 worker payload reference
├── resources/**           # 불투명 bytes
├── tests/**               # artifact test payload (지원될 때)
└── signature.ed25519      # 선택, manifest의 signer field와 짝

deployment record
├── artifact_digest
├── desired_state
├── deployment_revision
├── resolved_dependencies  # 서버가 실제 해석한 digest/generation
├── requested_runtime / actual_runtime
└── audit/event references
```

directory upload은 편의 입력일 뿐 저장 형식이 아니다. 수신 시 경로를 검증하고 canonical bundle을
만들어 digest를 계산한다. export는 그 bundle을 반환한다. 이 방식이면 파일 순서, mtime, 압축기
차이로 같은 artifact가 달라지는 문제를 피한다.

## 2. Manifest v1

Manifest는 UTF-8 JSON object다. JSON은 control plane과 MCP에서 다루기 쉽기 때문에 선택하되,
서명은 임의 JSON 직렬화에 의존하지 않는다. canonical JSON bytes의 정확한 규칙은 아래와 같다.

```json
{
  "apiVersion": "protrus.io/v1alpha1",
  "kind": "Module",
  "metadata": {
    "id": "hello",
    "version": "1.2.0"
  },
  "spec": {
    "entry": { "kind": "wasm-component", "path": "component.wasm", "world": "protrus:module@0.1.0" },
    "routes": [{ "method": "GET", "path": "/hello" }],
    "runtime": { "preferred": "in-process" },
    "capabilities": ["config.read", "trace.write"],
    "dependencies": [{ "name": "acme.types" }],
    "verification": { "live": [{ "method": "GET", "path": "/hello", "expectStatus": 200 }] }
  },
  "signer": { "keyId": "dev-1", "algorithm": "ed25519" }
}
```

`dependencies`는 shared lib 이름만 서명한다(2026-10-30 변경, 원안은 `{name, digest}`). 서버가 배포 때 store의
현재 bytes digest로 고정해 `dependency_generations`에 기록한다(설계 17 §4.4 「링크」). digest를 서명하면 lib 교체마다
module을 다시 서명해야 하고 Protean처럼 현재 lib에 다시 묶일 수 없기 때문이다. Protrus `ManifestV1`에서는 최상위
`dependencies` 필드다.

`metadata.id`는 ASCII lowercase, digit, `-`로 제한하고 빈 문자열·경로 구분자·`..`을 거부한다.
`version`은 opaque display string이 아니라 SemVer v2로 파싱한다. route path는 `/`로 시작하는
정규화된 절대 path여야 하며 `.`·`..` segment, percent-encoded separator, control character를
받지 않는다. bundle 내부 path는 상대 POSIX path만 허용하며 absolute path, backslash, 빈 segment,
`.`/`..`, symlink를 거부한다.

`spec.runtime.preferred`는 요청일 뿐이다. 최종 backend는 `RuntimeBackend::supports`와 host 정책이
결정하고 `actual_runtime`으로 기록한다. capability 선언 역시 권한 부여가 아니다. host policy와
backend가 모두 허용해야 invocation context에 handle이 생긴다.

## 3. Digest와 canonical signing bytes

Artifact digest 및 서명 대상은 같은 정규화 입력을 사용한다. `signer.signature` (혹은
`signature.ed25519`)와 서버 관측 필드는 이 입력에 포함하지 않는다.

1. manifest에서 `signer.signature`를 제거한다.
2. object key는 UTF-8 byte lexicographic order로 재귀 정렬한다. array 순서는 보존한다.
3. 문자열은 JSON escaping의 단일 규칙(UTF-8, NFC normalization 금지)을 사용한다. 숫자는
   manifest에서 허용하지 않고 integer/boolean/string만 쓴다.
4. `component.wasm`, resources, tests는 normalized path 순서로 `(path length, path bytes, content length,
   content bytes)` framing에 넣는다.
5. 이 framed byte stream의 SHA-256을 `artifact_digest`로 쓴다. Ed25519도 같은 bytes에 서명한다.

이 규칙으로 JSON pretty-print, ZIP metadata, map insertion order는 identity에 영향을 주지 않는다.
의존성 resolution 결과, 승인자, desired state, runtime id, trace와 audit metadata는 서버 관측값이므로
서명 및 artifact digest에서 제외한다. 반대로 route, scope, capability, dependency pin, verification
plan은 작성자가 의도한 실행·권한 표면이므로 반드시 포함한다. 배포 서비스는 배포 요청의 route 집합이 서명된 manifest의
`routes`와 정확히 같을 때만 받는다(`deployment routes must match the signed manifest routes`). 요청 envelope에
route를 따로 적어 서명되지 않은 경로로 module을 노출할 수 없다.

## 4. 서명과 trust policy

- 알고리즘은 Ed25519만 v1에서 지원한다.
- trust store는 `key_id -> public key + policy`이며 host가 공급한다.
- `signature.required=false`이면 unsigned artifact를 허용할 수 있으나, signer가 존재하면 형식과
  서명 검증은 항상 수행한다. 서명 실패를 unsigned로 downgrade하지 않는다. unsigned artifact는 envelope의
  `signer_key_id`와 `signature`가 둘 다 빈 것이다. 값은 설정 key `gate.signature.required`다(설계 30 D1).
- policy는 key별 허용 module-id prefix, capability, runtime mode, maximum artifact size를 둘 수 있다.
- key rotation은 새 key를 trust store에 추가한 뒤 새 artifact를 재서명하는 방식이다. 과거 audit는
  당시 key id와 digest를 보존한다.

## 5. 파일 저장소 v1

filesystem backend는 기본 구현이며 concurrent writer와 crash를 정확하게 다뤄야 한다.

```text
store/
  artifacts/sha256/ab/<digest>/          # immutable, complete marker가 있을 때만 visible
  modules/<module-id>/current.json       # 현재 deployment revision pointer
  modules/<module-id>/history/<seq>.json # append-only revision snapshot
  audit/<UTC-date>/<event-id>.json       # append-only
  locks/<module-id>.lock                 # advisory process lock
```

### write protocol

1. 수신 bundle을 private staging directory에 쓰고 모든 path/digest/signature를 검증한다.
2. fsync(file) → fsync(staging dir) 후 immutable artifact destination으로 atomic rename 한다.
   이미 같은 digest가 complete이면 idempotent success다.
3. module lock을 잡고 history snapshot을 temp file에 쓴다. fsync 후 `history/<seq>.json`으로 rename 한다.
4. `current.json` temp write → fsync → atomic replace → parent directory fsync 순서로 pointer를 교체한다.
5. lock을 해제한 다음 runtime prepare/activate를 진행한다. runtime 결과는 별도 audit event와
   deployment revision status에 append한다.

`current.json`은 desired state의 write-ahead record다. crash 후 reconcile은 complete artifact와 유효한
current pointer만 읽는다. staging, `.tmp`, complete marker가 없는 artifact는 garbage collection 후보이며
실행 대상이 아니다.

### 동시성과 회수

- module id 단위 serializable write를 보장한다. 서로 다른 module id는 병렬로 prepare할 수 있다.
- `history` sequence는 wall clock이 아니라 lock 안에서 증가하는 revision이다.
- uninstall은 artifact blob을 즉시 삭제하지 않는다. history/audit retention과 active generation refcount가
  모두 0인 경우에만 별도 GC가 제거한다.
- multi-process filesystem semantics와 atomic rename 보장은 P0에서 지원 filesystem 목록으로 제한하고,
  NFS/SMB는 명시적으로 unsupported로 시작한다.

### SQL 저장소 (Protean `JdbcModuleStore`, 2026-11-24)

`module-store.backend=jdbc`면 host는 파일 저장소 대신 `protrus-store-sql::SqlModuleStore`를 연다. 연결 URL은 부트스트랩
`module_store_url`(`sqlite:`, `postgres:`, `mysql:`)이다. Java는 앱 datasource(`spring.datasource`)를 쓰지만 Protrus에는
그것이 없다. 세 key는 기동 때 한 번 읽는다(`protrus_host::module_store`).

- **테이블.** Java와 같은 이름: `module(id PK, revision, desired_state, record_json)`,
  `module_version(seq 자동 증가, module_id, revision, saved_at, desired_state, record_json)`. 매 기동 `CREATE TABLE IF NOT
  EXISTS`이고 migration 도구는 없다(Java와 같다). 각 행은 `ModuleRecord` 전체의 JSON이다(Java는 descriptor 전체).
  Java의 `version`(문자열) 자리에 revision을 둔다.
- **dialect.** sqlite(Java H2 자리), postgresql, mysql. `module-store.dialect`가 있으면 그것(`postgres` 별칭), 없으면 URL
  scheme으로 찾는다. 모르는 vendor는 기동 오류다. `h2`는 JVM 데이터베이스라 sqlite를 쓰라는 오류다. 기동 때 Java
  `verifyDialect`처럼 128 KiB probe 두 행을 넣어 잘림과 `seq` 증가를 확인하고 rollback한다.
- **save.** history 행(같은 revision이면 교체) → current 행 update, 없으면 insert. Java와 달리 **한 transaction**이다. 그래서
  crash가 history 없는 current를 남기지 않는다. list는 `desired_state`로 거르고 id 순, history는 revision 내림차순이다.
- **호출.** `ModuleStore`는 동기이고 async runtime 안에서도 불리므로, 저장소가 자기 thread·runtime·connection pool을 갖고
  호출을 넘겨받는다.
- **파일 저장소 위치.** `module-store.dir`가 있으면 그 절대경로, 비어 있으면 `state_root`다. jdbc일 때는 쓰지 않는다.

| Java | Protrus | 사용자 영향 | 검증 |
| --- | --- | --- | --- |
| datasource는 `spring.datasource` | 부트스트랩 `module_store_url` | 설정 위치가 다르다. jdbc인데 URL이 없거나, URL이 있는데 jdbc가 아니면 기동 오류 | `the_keys_pick_the_store_like_protean_backend_and_dir` |
| H2 | SQLite | `h2`를 고르면 기동 오류 | `dialects_resolve_like_protean` |
| history·current 저장이 각각 autocommit | 한 transaction | 중간 crash에도 둘이 어긋나지 않는다(강화) | contract 테스트 3종 |
| scope 저장소도 backend를 따름(`JdbcScopeStore`) | scope 기록은 계속 `<state_root>/scopes` 파일 | jdbc여도 `state_root`가 필요하다 | — |
| MySQL은 드라이버 기본 인증 | RSA 비밀번호 교환을 끔(`rsa` crate RUSTSEC-2023-0071) | TLS를 쓰거나 계정을 `mysql_native_password`로 둔다 | `mysql_store_keeps_the_module_store_contract` |

검증: `protrus-store-sql`의 계약 테스트(SQLite 항상, PostgreSQL 16·MySQL 8.0은 Docker가 있으면 실제 컨테이너), host
`module_store` 단위 테스트, 시나리오 `module-store-mcp.json`(Java C32: jdbc로 배포 → 재배포 없이 재기동 → 같은 store에서
reconcile로 되살아나고 history·rollback도 유지).

## 6. P0 acceptance tests

1. canonical bytes는 map key 순서·pretty formatting이 달라도 같고, array/route 순서 변경에는 달라진다.
2. resource path traversal, symlink, duplicate normalized path 및 digest mismatch를 거부한다.
3. signature 적용 뒤의 manifest 수정, untrusted key, malformed signature을 거부한다.
4. save의 각 fsync/rename 지점에 crash injection을 넣어 restart가 이전 complete revision 또는 다음
   complete revision 중 하나만 관찰함을 검증한다.
5. 동시 install/update/uninstall이 서로 다른 revision을 섞거나 active artifact를 조기 GC하지 않는다.
