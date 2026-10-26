# 18 — Artifact Delta와 Canary Update 계약

## 1. canonical update는 full artifact

Protrus의 최종 배포 단위는 항상 complete canonical artifact다. REST/MCP patch는 별도 배포 경로가 아니라
현재 revision의 artifact tree에 overlay를 적용해 complete candidate를 만드는 convenience input이다. 그 뒤
signature, policy, prepare, verification, atomic activation은 일반 update와 동일하다.

## 2. patch 규칙

- patch input은 `add_or_replace[]`, `remove[]`, optional new version이다.
- source/test key는 manifest logical name, resource key는 normalized POSIX path다.
- add/replace가 같은 key를 덮고 remove는 마지막에 적용한다. non-patch manifest fields(backend request,
  capabilities, scope, signature policy)는 current value를 암묵 상속하지 않는다. v1 patch는 file tree만
  바꾸며 security-sensitive field 변경은 full artifact update를 요구한다.
- merge 결과가 canonicalized/digested/signed artifact가 된다. 기존 signature를 patch 결과에 재사용하지 않는다.
- unknown/remove traversal/duplicate normalized path는 validation error다.

## 3. resource update

Protean은 request-time resource의 in-place classloader swap fast path를 제공한다. Protrus WASM/worker는
그 메커니즘을 복제하지 않는다. resource-only patch도 새 component/target을 prepare하고 atomic swap한다.
이는 init-time resource와 request-time resource의 의미 차이를 숨기지 않고, 모든 backend가 같은 cleanup
계약을 지키게 한다. compile cache reuse는 허용하지만 public behavior는 일반 update와 같다.

text/binary resource bytes와 normalized path는 artifact digest/signature에 포함한다. path traversal과 leading
slash normalization은 artifact validation에서 거부/정규화한다.

## 4. canary verification

candidate target은 public route swap 전 private verification probe를 실행한다. probe는 method/path,
expected status, optional exact body/assertion을 가진다. probe 실패면 candidate를 stop하고 old target과
stored active revision을 보존한다. 성공 뒤에만 route pointer와 desired/observed revision을 commit한다.

traffic-splitting percentage canary는 v1 범위 밖이다. 여기서 canary는 "비가시 candidate를 live probe로
검증"한다는 Protean의 의미다. 점진 traffic routing을 도입할 때에는 session affinity, error budget,
rollback threshold, metric delay를 별도 명세한다.

## 5. acceptance tests

1. resource-only/source-only patch가 unpatched files를 보존하며 remove가 정확한 normalized key만 삭제한다.
2. patch 후 signature/digest가 새 content를 반영하고 구 signature 재사용이 거부된다.
3. candidate probe failure는 old route/revision을 계속 제공한다.
4. resource update/uninstall 반복 뒤 target/instance/task/resource handle이 누적되지 않는다.
5. worker/container도 resource patch의 public route semantics가 in-process와 같고 backend-specific fast path를
   correctness 조건으로 삼지 않는다.
