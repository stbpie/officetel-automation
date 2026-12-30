# 공개 범위

## 실제 배송 파일

공개 루트에는 23개 source와 문서 3개가 있다. 파일명과 셀 순서는 유지했다.

- `오피스텔_DB인입파일_전국9.py`
- `오피스텔_POTELSUB_DB면적자릿수_전국9.py`
- `오피스텔_POTEL_건축구조_표준화_전국9.py`
- `오피스텔_POTEL_초과표기_전국9.py`
- `오피스텔_POTEL_층표기_표준화_전국9.py`
- `오피스텔_건설회사브랜드_전국8.py`
- `오피스텔_교통소요시간_전국8.py`
- `오피스텔_기존단지_동구분_전국9.py`
- `오피스텔_별개단지_검수후보_전국9.py`
- `오피스텔_선도_이력_전국9.py`
- `오피스텔_선도_좌표_전국9.py`
- `오피스텔_시세조사구분_전국9.py`
- `오피스텔_신규원천지번_전국9.py`
- `오피스텔_신규인입_동명표기_전국9.py`
- `오피스텔_신규중복_추가보류_전국9.py`
- `오피스텔_신규후보간_대장중복_전국9.py`
- `오피스텔_이력_차이검수_전국9.py`
- `오피스텔_지도좌표_생성_전국8.py`
- `오피스텔_지도좌표_생성_전국9.py`
- `오피스텔_평형보존_전국9.py`
- `오피스텔코드_부여_전국8.py`
- `오피스텔최종_전국9.ipynb`
- `오피스텔대체최종_인천6.ipynb`

23개 source, 문서 3개(`README.md`, `docs/INPUT_OUTPUT.md`, `docs/PUBLICATION_SCOPE.md`), `.gitignore` 1개 — 총 27개다.

## 검증 결과

- manager가 검증한 exact span 23건: 개인 절대경로 content 18, DB 주석 host·account·password·database 각 1, API literal 1.
- 21개 Python 모듈과 2개 notebook의 원본 hash pin, 양 notebook의 독립 replay, 모든 cell type·source 순서, Python AST와 notebook code-cell parse를 확인한다.
- notebook cell source/order/type 보존 및 code-cell metadata/output/execution_count/attachments 정리: PASS
- 독립 탐지 결과 원본 finding 50건을 개별 판정했다. numeric credential·f-string credential·DB URI component는 verified zero다.
- DB 주석의 host·계정·비밀번호·DB명과 API literal 1건, 개인 경로 18건만 치환했다. loopback IP 8곳과 공개 endpoint 10건은 의도적으로 보존했다.
- DB 주석의 DB 이름은 마스킹했으나, 동일 DB 이름은 SQL·스키마·테이블 식별자 37곳에 사용자 승인에 따라 그대로 남아 있다.
- public allowlist: PASS; 실제 파일 수 27개이며 문서는 `public/README.md`, `public/docs/INPUT_OUTPUT.md`, `public/docs/PUBLICATION_SCOPE.md`를 기준으로 검사한다.

검증은 정적 분석만 사용했다. 업무 코드 실행, 원격 접근, DB/API 호출, 동적 `exec`·`compile`, subprocess 패키지 설치는 하지 않았다. `오피스텔최종_전국9.ipynb` cell 11의 exec 3곳(9·12·89행)은 각각 compile을 중첩해 호출 노드 6개이며, 7행은 동일 notebook을 읽는다. 정적으로 확인된 대상은 cell 루프 (1,2,3)과 (7,9), 그리고 cell 5에서 추출한 함수다. 실행하지는 않았다. subprocess pip 설치 호출 2건은 노트북 실행 시 현재 인터프리터에 패키지를 설치해 로컬 환경을 변경할 수 있다. 외부 의존성의 설치·버전·runtime 호환성도 검증하지 않았다.

`오피스텔대체최종_인천6.ipynb`는 원본 SHA-256 pin 확인 후, span replay와 metadata/output 정리를 거친 사본을 포함했다(2개 notebook 34 cell 중 code cell 18개 exact replay). helper 함수가 dependency notebook source cell 3의 connection argument 주석을 regex로 파싱하기 때문에 해당 의존성을 포함했으며, helper는 재작성하지 않았다. pip 설치 side effect와 dependency closure의 runtime 결과는 미검증이다.

이 묶음은 포트폴리오용 구현 공개본이며, 원본 데이터·권한·성능·정확도·사업 결과·무인 운영을 주장하지 않는다.
