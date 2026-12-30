"""P_OTEL의 긴 쉼표 목록을 칼럼 길이 안에서 앞부분과 '등'으로 표시한다.

한 항목은 자르지 않는다. 빈 항목이나 첫 항목조차 들어가지 않는 경우에는
원래 값을 유지해 인입 형식 검수에서 보류한다. 원문은 별도로 기록한다.
"""
import pandas as pd

LIMITS={'관련지번':40,'오피스텔':15,'근생':15,'주차장기계실':15}

def shorten(value,limit):
 if value is None or pd.isna(value):return '',0,'빈값'
 text=str(value).strip()
 if not text or text.lower() in {'nan','none','null','<na>'}:return '',0,'빈값'
 if len(text)<=limit:return text,0,'변경없음'
 parts=[part.strip() for part in text.split(',')]
 if len(parts)<2 or any(not part for part in parts):return text,0,'안전하게 구분 불가'
 compact=','.join(parts)
 if len(compact)<=limit:return compact,0,'구분자 공백 제거'
 selected=[]
 for part in parts:
  proposed=','.join(selected+[part])+'등'
  if len(proposed)>limit:break
  selected.append(part)
 if not selected:return text,0,'첫 항목 길이 초과'
 result=','.join(selected)+'등';omitted=len(parts)-len(selected)
 if omitted<=0 or len(result)>limit:raise AssertionError('축약 길이 또는 생략 항목 오류')
 return result,omitted,'일부 생략·등 표시'

def apply(basic):
 missing=set(LIMITS)-set(basic.columns)
 if missing:raise ValueError('길이 축약 필수 칼럼 누락: '+str(sorted(missing)))
 out=basic.copy();keys=[c for c in ['관리_건축물대장_pk','대장_종류_코드_명','오피스텔코드','오피스텔명'] if c in basic]
 audit=basic[keys].copy()
 for col,limit in LIMITS.items():
  results=[shorten(value,limit) for value in basic[col]]
  out[col]=[r[0] for r in results]
  audit[col+'_축약전']=basic[col];audit[col+'_축약후']=out[col]
  audit[col+'_생략항목수']=[r[1] for r in results];audit[col+'_처리']=[r[2] for r in results]
 pd.testing.assert_frame_equal(basic.drop(columns=list(LIMITS)),out.drop(columns=list(LIMITS)))
 return out,audit
