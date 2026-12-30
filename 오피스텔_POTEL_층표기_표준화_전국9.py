"""P_OTEL 용도층을 회사 DB의 범위 표기에 맞춘다.

오피스텔·근생은 명시적으로 선택한 연속층 묶기 또는 최저~최고 범위를
사용하고 원문과 범위 내 미확인층을 보존한다. 주차장기계실은 기존 층
집합을 유지하면서 F와 구분자 공백만 뺀다.
"""
import re
import pandas as pd

COLUMNS=('근생','오피스텔','주차장기계실')

def parse_floors(value):
 if value is None or pd.isna(value):return set()
 s=str(value).strip().upper()
 if not s or s in {'NAN','NONE','NULL','<NA>'}:return set()
 s=s.replace(' ','').replace('지하','B').replace('지상','').replace('지','B').replace('층','').replace('～','~').replace('∼','~').replace('－','-').replace('–','-')
 s=re.sub(r'(\d+)B',r'B\1',s)
 if not re.fullmatch(r'(?:B?\d+F?)(?:[~,\-](?:B?\d+F?))*',s):return None
 def number(token):
  token=token.removesuffix('F');return -int(token[1:]) if token.startswith('B') else int(token)
 result=set()
 for part in s.split(','):
  pieces=re.split(r'[~\-]',part)
  if len(pieces)>2:return None
  values=list(map(number,pieces))
  if any(x==0 or abs(x)>100 for x in values):return None
  result.update({values[0]} if len(values)==1 else set(range(min(values),max(values)+1))-{0})
 return result

def format_floor(value):return 'B'+str(-value) if value<0 else str(value)

def format_span(value):
 floors=parse_floors(value)
 if floors is None:raise ValueError('층 표기를 해석할 수 없습니다: '+str(value))
 if not floors:return '',[]
 low,high=min(floors),max(floors)
 formatted=format_floor(low) if low==high else format_floor(low)+'-'+format_floor(high)
 missing=sorted(set(range(low,high+1))-{0}-floors)
 return formatted,missing

def format_consecutive(value):
 floors=parse_floors(value)
 if floors is None:raise ValueError('층 표기를 해석할 수 없습니다: '+str(value))
 if not floors:return '',[]
 groups=[];start=last=None
 for v in sorted(floors):
  if start is None:start=last=v
  elif v==last+1 or (last==-1 and v==1):last=v
  else:groups.append((start,last));start=last=v
 groups.append((start,last))
 value=','.join(format_floor(a) if a==b else format_floor(a)+'-'+format_floor(b) for a,b in groups)
 if parse_floors(value)!=floors:raise ValueError('연속층 표기 후 원래 층 집합이 달라졌습니다')
 return value,[]

def format_parking(value):
 floors=parse_floors(value)
 if floors is None:raise ValueError('주차장기계실 층 표기를 해석할 수 없습니다: '+str(value))
 if not floors:return ''
 text=re.sub(r'(?<=\d)[Ff]','',str(value).strip())
 text=re.sub(r'\s*([,/~\-])\s*',r'\1',text)
 if parse_floors(text)!=floors:raise ValueError('주차장기계실 층 집합이 변경됐습니다: '+str(value))
 return text

def apply(basic,mode):
 if mode not in {'연속층','전체범위'}:raise ValueError('층 범위 처리 방식을 지정해야 합니다')
 missing=set(COLUMNS)-set(basic.columns)
 if missing:raise ValueError('층 표기 필수 칼럼 누락: '+str(sorted(missing)))
 out=basic.copy();keys=[c for c in ['관리_건축물대장_pk','대장_종류_코드_명','오피스텔코드','오피스텔명'] if c in basic]
 audit=basic[keys].copy()
 for col in COLUMNS:
  values=[];gaps=[]
  for value in basic[col]:
   try:
    if col=='주차장기계실':formatted=format_parking(value);gap=[]
    else:formatted,gap=(format_consecutive(value) if mode=='연속층' else format_span(value))
   except ValueError as e:raise ValueError(col+' 변환 실패: '+str(e)) from e
   values.append(formatted);gaps.append(','.join(format_floor(v) for v in gap))
  out[col]=values;audit[col+'_표준화전']=basic[col];audit[col+'_표준화후']=values
  if col!='주차장기계실':audit[col+'_범위내_미확인층']=gaps
 pd.testing.assert_frame_equal(basic.drop(columns=list(COLUMNS)),out.drop(columns=list(COLUMNS)))
 return out,audit
