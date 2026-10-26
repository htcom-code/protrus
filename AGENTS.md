# Protrus 작업 전제 조건

Protrus는 형제 저장소 `../protean`의 동적 모듈 플랫폼을 Rust로 이식하는 프로젝트다.

기능, HTTP REST 경로/요청/응답, SSE 이벤트, MCP 도구·resource·transport, 설정 키, 오류 계약,
운영 Console 계약을 새로 추가하거나 변경하기 전에는 반드시 다음을 수행한다.

1. `../protean`에서 대응 Java production source를 찾고, 실제 controller mapping·입력·출력·부작용을 확인한다.
2. 대응 Java test와 필요하면 `protean-console`, `java_mcp`의 소비자 fixture를 확인한다.
3. Protrus 설계 문서의 parity/non-parity 결정을 대조한다.
4. 확인 근거가 없는 표면은 임의의 URL, JSON shape, query parameter, 이벤트 이름, 또는 호환 별칭으로 공개하지 않는다.
5. Rust에서 의도적으로 다른 계약을 채택할 때에는 구현 전에 설계 문서에 `non-parity` 사유와 사용자 영향,
   migration note, 검증 조건을 기록한다.

`/platform`은 고정된 control-plane namespace다. `/v1` 등의 대체 namespace를 임의로 도입하지 않는다.
