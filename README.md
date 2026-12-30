# 오피스텔 데이터 파이프라인 포트폴리오

이 저장소는 오피스텔 자료를 정규화·검수하는 기존 Python 모듈 21개와 Jupyter 노트북 2개의 공개용 정적 묶음이다. 공개본에는 DB 주석의 host·계정·비밀번호·DB명과 API literal 1건, 개인 절대경로 18건만 명시적 위치 allowlist로 마스킹했으며, 일반 HTTP(S) endpoint는 보존했다. 노트북 출력·실행 횟수·첨부와 메타데이터는 제거했다.

이 결과물은 구현 포트폴리오와 정적 검토 자료다. 턴키 파이프라인, 실행 가능성, 정확도·성능, DB 반영 완료, 무인 운영을 보증하지 않는다. 업무 코드는 이 작업에서 실행하지 않았다.

검증 범위는 21개 Python 모듈과 2개 notebook의 원본 baseline hash, exact-span replay, 모든 notebook cell type, AST 구문 분석, `public/README.md 및 public/docs/*`의 정적 내용이다. `오피스텔최종_전국9.ipynb` cell 11의 exec 3곳(9·12·89행)은 각각 compile을 중첩해 호출 노드 6개이며, 7행은 동일 notebook을 읽는다. 정적으로 확인된 대상은 cell 루프 (1,2,3)과 (7,9), 그리고 cell 5에서 추출한 함수다. 실행하지는 않았다. subprocess pip 설치 호출 2건도 실행하지 않았다. 따라서 동적 실행·설치 side effect·DB/API 접속 결과나 runtime 호환성은 검증되지 않았다.

참조된 `오피스텔대체최종_인천6.ipynb` 의존성은 원본 SHA-256 pin을 확인한 뒤, span replay와 metadata/output 정리를 거친 사본을 공개 묶음에 포함했다(2개 notebook 34 cell 중 code cell 18개 exact replay). 의존성의 동적 실행·설치·DB/API 접속은 수행하지 않았다. 이 의존성은 helper 함수가 dependency notebook source cell 3의 connection argument 주석을 regex로 파싱하기 때문에 포함했으며, helper는 재작성하지 않았다. DB 주석의 DB 이름은 마스킹했으나, 동일 DB 이름은 SQL·스키마·테이블 식별자 37곳에 사용자 승인에 따라 그대로 남아 있다.

## 구성

- 21개 Python 모듈, `오피스텔최종_전국9.ipynb`, `오피스텔대체최종_인천6.ipynb`: 공개 루트에 둔 원본 파일명
- [입력과 출력](docs/INPUT_OUTPUT.md): 관찰된 입력·출력 역할, 외부 입력, 필요한 설정
- [공개 범위](docs/PUBLICATION_SCOPE.md): 파일 목록, 마스킹·검증 결과와 제한

마스킹된 `**`는 사용자가 실제 환경에 맞게 설정해야 하는 자리표시자다. 원본 데이터와 비공개 검토 기록은 포함하지 않는다. 라이선스를 별도로 부여하지 않았다. 마스킹은 데이터·제3자 자료에 대한 권리를 부여하지 않으며, 자격증명 회전을 대신하지 않는다. 노트북을 실행하면 subprocess pip 설치 호출 2건이 현재 인터프리터에 패키지를 설치해 로컬 환경을 변경할 수 있으나, 이 작업에서는 실행하지 않았다.
