"""전국8 기본정보에서 회사·브랜드 DB 형식의 검수용 결과를 생성한다.

기존 연결의 원본 행은 값 그대로 보존한다. 신규 행의 등록 관련 값은 비운다.
DB에는 쓰지 않으며 파일만으로 DB 적재 가능 여부를 보증하지 않는다.
"""
from pathlib import Path
from collections import Counter
from datetime import datetime
from zoneinfo import ZoneInfo
import json,re
import pandas as pd

K=['관리_건축물대장_pk','대장_종류_코드_명']
CO_COLUMNS=['기본코드','INFO_건설회사_순번','공통코드_코드','EMP_사원_사번','등록일시','공급물량']
BR_COLUMNS=['순번','기본코드','공통코드_코드','INFO_건설회사브랜드_순번','작업자','작업일시','작업구분']
# 단지별 공개 근거로 시공 법인을 확인한 경우만 적용한다. 회사명 전체에 대한 일괄 별칭이 아니다.
# 230은 법인번호가 확인된 현대건설(주)이며, 동명 11130은 다른 순번으로 보존한다.
SCOPED_COMPANY_OVERRIDES={
 ('1004126228','표제부'):('한남동 하이페리온Ⅱ','한남하이페리온II','현대건설','230','https://www.hankyung.com/article/2002052322701'),
 ('1000000000000004274876','표제부'):('힐스테이트 만촌 엘퍼스트','힐스테이트만촌엘퍼스트','현대건설','230','https://www.hyundaielevator.co.kr/upload/copData/2024%EA%B3%B5%EC%82%AC%EC%A7%80%EB%AA%85%EC%9B%90_%EC%B5%9C%EC%A2%85.pdf#page=50'),
 ('1000000000000006578555','표제부'):('힐스테이트 유성','힐스테이트유성','현대건설','230','https://image.ebunyang.co.kr/files/bunyang/pdf/uploadfile_20220624458519.pdf#page=1'),
}
DEFAULT_PATHS={'회사기준':'moduintra.`info_건설회사`.csv','브랜드기준':'moduintra.info_건설회사브랜드.csv',
 '기존회사연결':'moduintra.`info_기본정보_건설회사`.csv','기존브랜드연결':'moduintra.`info_기본정보_건설회사브랜드_매핑`.csv'}

def txt(v):
 if v is None or pd.isna(v):return ''
 s=str(v).strip()
 return '' if s.lower() in ('nan','none','null','nat','<na>') else s
def norm(v):
 s=re.sub(r'\(\s*주\s*\)|㈜|주식회사','',txt(v));s=re.sub(r'\s+','',s)
 s=re.sub('이앤씨','E&C',re.sub('아이씨티','ICT',s,flags=re.I),flags=re.I)
 return re.sub(r'[\s()㈜·.,\-]','',s).casefold()
def bnorm(v):return re.sub(r'[^0-9a-z가-힣]','',txt(v).lower())
def _strings(df):
 out=df.copy()
 for c in out.columns:out[c]=out[c].map(txt)
 return out
def _read(path):return pd.read_csv(path,encoding='utf-8-sig',dtype=str,keep_default_na=False)
def _parquet_optional(regions):
 frames=[];missing=[]
 for item in regions:
  path=Path(item['결과경로'])/'네이버_시공사명_후보.parquet'
  if not path.is_file():missing.append(str(path));continue
  frames.append(pd.read_parquet(path))
 if missing:raise FileNotFoundError('시도별 네이버 시공사 후보 파일 누락. 해당 지역 결과 확인 필요: '+', '.join(missing[:3]))
 if not frames:return pd.DataFrame(columns=K+['네이버단지명','네이버시공사명','_단지일대일','_사용승인일일치'])
 return pd.concat(frames,ignore_index=True)

def _tokens(raw):
 if not raw:return '네이버 시공사명 없음',[]
 if re.search(r'외\s*\d|컨소시엄|컨소시움|\s외\s|\s등',raw):return '시공사명 일부 생략',[]
 if '/' in raw:return '시공사명 슬래시 표기 확인',[]
 values=[v.strip() for v in raw.split(',')]
 if any(not v or norm(v) in ('','주','개인','미상','미정','없음','미확인','기타','정보없음','확인중') for v in values):return '시공사명 불명확',[]
 if len(set(map(norm,values)))!=len(values):return '원문 회사명 중복 확인',[]
 return '',values
def _positive_integer(v):
 try:
  x=float(txt(v))
  return str(int(x)) if x>0 and x.is_integer() else ''
 except (TypeError,ValueError,OverflowError):return ''
def _company_identity(cid):
 # 사용자가 같은 회사로 확인한 롯데건설 기준표 순번. 기존 원본 순번은 변경하지 않는다.
 return '135' if cid in ('135','10636') else cid

def _complete_company_number(v):
 s=txt(v)
 if not s or re.search(r'[*Xx]',s):return ''
 digits=re.sub(r'\D','',s)
 return digits if len(digits) in (10,13) else ''

def _most_linked_company(ids,counts,company_numbers,own_ids):
 """식별번호 충돌을 보류하고 오피스텔 연결 단지 수가 유일한 최다인 순번을 선택."""
 numbers={10:set(),13:set()}
 for cid in ids:
  n=_complete_company_number(company_numbers.get(cid,''))
  if n:numbers[len(n)].add(n)
 if any(len(x)>1 for x in numbers.values()):return '', '확인된 식별번호 상이'
 # 기존 단지 비교에는 자기 자신의 연결이 점수에 직접 영향을 미치지 않도록 한다.
 scores={cid:counts.get(cid,0)-(1 if cid in own_ids else 0) for cid in ids}
 high=max(scores.values());winners=[cid for cid,value in scores.items() if value==high]
 detail=', '.join(cid+':'+str(scores[cid]) for cid in sorted(ids))
 if high<=0 or len(winners)!=1:return '', '연결 단지수 동률 또는 모두 0 ('+detail+')'
 return winners[0], '최다 연결 순번 '+winners[0]+' ('+detail+')'

def generate(basic,code_audit,naver,master,brandmaster,oldco,oldbrand,mapref,*,use_most_linked=True):
 """결과(회사, 브랜드, 단지검수, 요약)를 반환한다. DB I/O 없음."""
 작업일자=datetime.now(ZoneInfo('Asia/Seoul')).strftime('%Y%m%d')
 basic=basic.copy().reset_index(drop=True)
 for c in K+['오피스텔코드','오피스텔명','총세대수']:
  if c not in basic:raise ValueError('기본정보 필수 칼럼 누락: '+c)
  basic[c]=basic[c].map(txt)
 if basic[K].eq('').any(axis=None) or basic.duplicated(K).any():raise ValueError('기본정보 대장 키 누락 또는 중복')
 code_audit=_strings(code_audit[K+['오피스텔코드','코드판정']])
 if code_audit.duplicated(K).any():raise ValueError('오피스텔코드 검수 키 중복')
 b=basic.merge(code_audit.rename(columns={'오피스텔코드':'_검수코드'}),on=K,how='left',validate='one_to_one')
 if b.코드판정.isna().any() or not b.오피스텔코드.eq(b['_검수코드']).all():raise ValueError('기본정보와 오피스텔코드 검수자료 불일치')
 if not b.코드판정.isin(['회사 DB 기존코드','기발급 코드 재사용','신규 발급','보류']).all():raise ValueError('알 수 없는 코드판정')
 good=b.오피스텔코드.str.fullmatch(r'G\d{14}')
 if b.loc[good,'오피스텔코드'].duplicated().any():raise ValueError('유효 오피스텔코드 중복')
 for name,df,cols in [('건설회사',oldco,CO_COLUMNS),('브랜드',oldbrand,BR_COLUMNS)]:
  if list(df.columns)!=cols:raise ValueError(name+' 연결 CSV 칼럼 및 순서 불일치')
 # 기존 매핑 행의 문자열은 공백까지 유지한다. 키에 공백이 섞인 경우 임의 수정하지 않고 중단한다.
 oldco=oldco.fillna('').astype(str);oldbrand=oldbrand.fillna('').astype(str)
 for frame in (oldco,oldbrand):
  for c in ['기본코드','공통코드_코드']:
   if not frame[c].eq(frame[c].str.strip()).all():raise ValueError('기존 매핑 키에 앞뒤 공백이 있어 검수 필요: '+c)
 master=_strings(master);brandmaster=_strings(brandmaster)
 if master.순번.eq('').any() or master.순번.duplicated().any():raise ValueError('회사 기준표 순번 누락 또는 중복')
 if brandmaster.순번.eq('').any() or brandmaster.순번.duplicated().any():raise ValueError('브랜드 기준표 순번 누락 또는 중복')
 if not set(['기본정보코드','물건분류코드']).issubset(mapref.columns):raise ValueError('지도 CSV 필수 칼럼 누락')
 mapkeys=set(_strings(mapref).query("물건분류코드 == 'D'").기본정보코드)
 # 분류코드 D의 기존 행만 보존. 다른 상품 또는 오래된 코드와 충돌해도 신규코드를 자동 적용하지 않는다.
 co=oldco[oldco.공통코드_코드.eq('D')&oldco.기본코드.str.startswith('G')].copy()
 br=oldbrand[oldbrand.공통코드_코드.eq('D')&oldbrand.기본코드.str.startswith('G')].copy()
 if co.duplicated(['기본코드','INFO_건설회사_순번']).any():raise ValueError('기존 회사 연결 키 중복')
 if br.순번.eq('').any() or br.순번.duplicated().any():raise ValueError('기존 브랜드 연결 순번 누락 또는 중복')
 all_old_keys=set(oldco.기본코드)|set(oldbrand.기본코드)|mapkeys
 co_by={key:group.to_dict('records') for key,group in co.groupby('기본코드',sort=False)}
 br_by={key:group.to_dict('records') for key,group in br.groupby('기본코드',sort=False)}
 company_counts=co.groupby('INFO_건설회사_순번').기본코드.nunique().to_dict()
 lookup={}
 for r in master.to_dict('records'):lookup.setdefault(norm(r['건설회사명']),set()).add(r['순번'])
 names=master.set_index('순번').건설회사명.to_dict()
 if '사업자코드' not in master.columns:raise ValueError('회사 기준표 식별번호 칼럼 누락')
 company_numbers=master.set_index('순번').사업자코드.to_dict()
 aliases={'현대비에스앤씨':('4409','에이치엔아이엔씨'),'디에키와이종합건설':('6451','디케이와이종합건설'),
  '디엔시건설':('4190','디앤시건설'),'에이블피앤지':('6861','에이블피엔지'),'지에스네오틱':('4704','지에스네오텍')}
 alias_conflicts=set()
 for alias,(cid,expected) in aliases.items():
  key=norm(alias)
  if cid not in names or norm(names[cid])!=norm(expected) or lookup.get(key,set())- {cid}:alias_conflicts.add(key)
  else:lookup[key]={cid}
 lotte=norm('롯데건설')
 if names.get('135') and norm(names['135'])==lotte and lookup.get(lotte,set())<= {'135','10636'}:
  lookup[lotte]={'135'}
 else:alias_conflicts.add(lotte)
 brandnames=brandmaster.set_index('순번').브랜드명.to_dict()
 bycompany={}
 for r in brandmaster.to_dict('records'):
  bkey=bnorm(r['브랜드명'])
  if len(bkey)>=2:bycompany.setdefault(r['info_건설회사_순번'],[]).append((bkey,r['순번']))
 for c in K+['네이버단지명','네이버시공사명','_단지일대일','_사용승인일일치']:
  if c not in naver:raise ValueError('네이버 후보 필수 칼럼 누락: '+c)
 n=naver.copy()
 for c in K:n[c]=n[c].map(txt)
 if n.duplicated(K).any():raise ValueError('네이버 후보 단지키 중복')
 if not n.empty and (not n['_단지일대일'].fillna(False).eq(True).all() or not n['_사용승인일일치'].fillna(False).eq(True).all()):raise ValueError('검증되지 않은 네이버 단지 연결')
 b=b.merge(n[K+['네이버단지명','네이버시공사명']],on=K,how='left',validate='one_to_one')
 co_rows=[];br_rows=[];aud=[];expected_co=[];expected_br=[]
 for r in b.to_dict('records'):
  code=r['오피스텔코드'];existing=r['코드판정']=='회사 DB 기존코드'
  entry={c:r[c] for c in K+['오피스텔코드','오피스텔명','총세대수','코드판정']}
  navname=txt(r.get('네이버단지명'));navco=txt(r.get('네이버시공사명'))
  entry.update({'네이버단지명':navname,'네이버시공사명':navco,'회사판정':'','회사상세':'','브랜드판정':'','브랜드상세':'','회사후보순번':'','회사후보명':'','사용자확인별칭':'','단지별회사확인근거':'','최다연결_선택근거':'','브랜드후보순번':'','브랜드후보명':'','네이버회사_DB대조':'','네이버브랜드_DB대조_원본전체':'','회사결과행수':0,'브랜드결과행수':0,'기존회사_기준표미등록행수':0,'기존브랜드_기준표미등록행수':0})
  if not re.fullmatch(r'G\d{14}',code) or r['코드판정']=='보류':
   entry.update({'회사판정':'보류','회사상세':'오피스텔코드 미확정','브랜드판정':'보류','브랜드상세':'오피스텔코드 미확정'});aud.append(entry);continue
  if not existing and code in all_old_keys:
   entry.update({'회사판정':'보류','회사상세':'신규 코드가 기존 연결 또는 지도 코드와 충돌','브랜드판정':'보류','브랜드상세':'신규 코드 충돌'});aud.append(entry);continue
  original_co=co_by.get(code,[]) if existing else []
  original_br=br_by.get(code,[]) if existing else []
  if original_co:
   co_rows.extend(original_co);expected_co.extend(original_co)
   entry.update({'회사판정':'기존 연결 유지','회사결과행수':len(original_co),'기존회사_기준표미등록행수':sum(x['INFO_건설회사_순번'] not in names for x in original_co)})
  if original_br:
   br_rows.extend(original_br);expected_br.extend(original_br)
   entry.update({'브랜드판정':'기존 연결 유지','브랜드결과행수':len(original_br),'기존브랜드_기준표미등록행수':sum(x['INFO_건설회사브랜드_순번'] not in brandnames for x in original_br)})
  reason,tokens=_tokens(navco);candidate=[];unresolved=[];frequency_details=[]
  for token in tokens:
   nk=norm(token);ids=lookup.get(nk,set())
   scoped=SCOPED_COMPANY_OVERRIDES.get((txt(r[K[0]]),txt(r[K[1]])))
   if scoped and len(tokens)==1:
    unit,navunit,company,cid,evidence=scoped
    masterrows=master[master['순번'].eq(cid)]
    # 검수 근거와 어느 하나라도 달라지면 별칭을 적용하지 않는다.
    master_ok=(len(masterrows)==1 and norm(masterrows.iloc[0]['건설회사명'])==norm(company)
               and re.sub(r'\D','',masterrows.iloc[0]['사업자코드'])=='1101110007909')
    if (txt(r['오피스텔명'])==unit and navname==navunit and nk==norm(company)
        and master_ok and cid in ids and ids<= {'230','11130'}):
     ids={cid};entry['단지별회사확인근거']=evidence
   if nk in alias_conflicts:unresolved.append(token+': 별칭과 기준표 충돌')
   elif len(ids)==1:candidate.append(next(iter(ids)))
   elif not ids:unresolved.append(token+': 기준표 미등록')
   elif not use_most_linked:unresolved.append(token+': 순번 복수')
   else:
    chosen,detail=_most_linked_company(ids,company_counts,company_numbers,{x['INFO_건설회사_순번'] for x in original_co})
    frequency_details.append(token+': '+detail)
    if chosen:candidate.append(chosen)
    else:unresolved.append(token+': '+detail)
  dupok=(len(candidate)>len(set(candidate)) and set(candidate)=={'6451'} and set(map(norm,tokens))=={norm('디에키와이종합건설'),norm('디케이와이종합건설')})
  if len(candidate)>len(set(candidate)) and not dupok:unresolved.append('서로 다른 원문이 동일 순번에 연결')
  complete=bool(tokens) and not reason and not unresolved and len(candidate)==len(tokens)
  ids=sorted(set(candidate)) if complete else []
  entry['회사후보순번']=' | '.join(ids)
  entry['회사후보명']=' | '.join(names.get(x,'') for x in ids)
  entry['사용자확인별칭']=' | '.join(token for token in tokens if norm(token) in {norm(x) for x in aliases} or norm(token)==lotte)
  entry['최다연결_선택근거']=' | '.join(frequency_details)
  if original_co:
   old_ids={x['INFO_건설회사_순번'] for x in original_co}
   if not complete:entry['네이버회사_DB대조']='네이버 회사 후보 미완성'
   elif set(ids)==old_ids:entry['네이버회사_DB대조']='원본 순번 목록 일치'
   elif {_company_identity(x) for x in ids}=={_company_identity(x) for x in old_ids}:entry['네이버회사_DB대조']='승인된 동일회사 순번 차이'
   elif set(ids)&old_ids:entry['네이버회사_DB대조']='일부 일치·목록 차이'
   else:entry['네이버회사_DB대조']='불일치'
  else:entry['네이버회사_DB대조']='기존 회사 연결 없음'
  normalized=bnorm(navname)
  matches={bid for cid in ids for s,bid in bycompany.get(cid,[]) if s in normalized} if complete and navname else set()
  if len(matches)==1:
   bid=next(iter(matches));entry['브랜드후보순번']=bid;entry['브랜드후보명']=brandnames.get(bid,'')
  if original_br:
   old_bids={x['INFO_건설회사브랜드_순번'] for x in original_br}
   entry['네이버브랜드_DB대조_원본전체']=('네이버 브랜드 후보 미완성' if len(matches)!=1 else ('원본 순번 포함' if bid in old_bids else '원본 순번 불일치'))
  else:entry['네이버브랜드_DB대조_원본전체']='기존 브랜드 연결 없음'
  if not original_co:
   if not complete:entry.update({'회사판정':'보류','회사상세':reason or '; '.join(unresolved)})
   else:
    supply=_positive_integer(r['총세대수']) if len(ids)==1 else ''
    for cid in ids:
     row=dict.fromkeys(CO_COLUMNS,'');row.update({'기본코드':code,'INFO_건설회사_순번':cid,'공통코드_코드':'D','공급물량':supply});co_rows.append(row)
    entry.update({'회사판정':'네이버 후보 생성','회사결과행수':len(ids),'회사상세':('단일 회사·총세대수' if supply else ('공동 시공 회사별 공급물량 미확인' if len(ids)>1 else '총세대수 미확인'))})
  if not original_br:
   if not complete:entry.update({'브랜드판정':'보류','브랜드상세':'시공사 후보 미완성'})
   elif original_co and {_company_identity(x) for x in ids}!={_company_identity(x['INFO_건설회사_순번']) for x in original_co}:
    entry.update({'브랜드판정':'보류','브랜드상세':'네이버 시공사와 기존 회사 연결 목록이 다름'})
   elif not navname:entry.update({'브랜드판정':'보류','브랜드상세':'네이버 단지명 없음'})
   else:
    if len(matches)==1:
     bid=next(iter(matches));row=dict.fromkeys(BR_COLUMNS,'');row.update({'기본코드':code,'공통코드_코드':'D','INFO_건설회사브랜드_순번':bid,'작업자':'538','작업일시':작업일자,'작업구분':'F'});br_rows.append(row)
     entry.update({'브랜드판정':'네이버 후보 생성','브랜드상세':'회사 브랜드명이 네이버 단지명에 포함','브랜드결과행수':1})
    else:entry.update({'브랜드판정':'보류','브랜드상세':'브랜드명 단지명 미확인' if not matches else '브랜드 순번 복수'})
  # 기존 브랜드 순번이 모두 기준표에 없을 때, 회사와 단지명으로 확인된 후보를 추가한다.
  # 기존 R 등 원본 이력은 그대로 보존한다. 기존 연결이 있는 단지의 추가 후보는 인입에서 제외한다.
  if original_br and all(x['INFO_건설회사브랜드_순번'] not in brandnames for x in original_br) and complete and len(matches)==1 and navname:
   same_company = not original_co or {_company_identity(x) for x in ids} == {_company_identity(x['INFO_건설회사_순번']) for x in original_co}
   if same_company:
    bid=next(iter(matches));row=dict.fromkeys(BR_COLUMNS,'');row.update({'기본코드':code,'공통코드_코드':'D','INFO_건설회사브랜드_순번':bid,'작업자':'538','작업일시':작업일자});br_rows.append(row)
    entry.update({'브랜드판정':'기존 이력 유지·네이버 후보 추가','브랜드상세':'기존 브랜드 순번 기준표 미등록; 회사와 단지명으로 후보 추가','브랜드결과행수':len(original_br)+1})
  aud.append(entry)
 result_co=pd.DataFrame(co_rows,columns=CO_COLUMNS);result_br=pd.DataFrame(br_rows,columns=BR_COLUMNS);audit=pd.DataFrame(aud)
 if len(audit)!=len(b) or audit.duplicated(K).any():raise AssertionError('단지별 검수 행 수 또는 키 이상')
 if not result_co.공통코드_코드.eq('D').all() or not result_br.공통코드_코드.eq('D').all():raise AssertionError('물건 구분 오류')
 if result_co.duplicated(['기본코드','INFO_건설회사_순번']).any():raise AssertionError('회사 결과 키 중복')
 def counter(rows,cols):return Counter(tuple(str(r[c]) for c in cols) for r in rows)
 def check_preserved(expected,result,cols):
  need=counter(expected,cols);have=counter(result.to_dict('records'),cols)
  if any(have[k]<v for k,v in need.items()):raise AssertionError('기존 원본 행 보존 실패')
 check_preserved(expected_co,result_co,CO_COLUMNS);check_preserved(expected_br,result_br,BR_COLUMNS)
 summary={'단지수':len(b),'회사결과행수':len(result_co),'브랜드결과행수':len(result_br),
  '기존회사원본행':len(expected_co),'기존브랜드원본행':len(expected_br),
  '기존회사_기준표미등록행':int(audit['기존회사_기준표미등록행수'].sum()),'기존브랜드_기준표미등록행':int(audit['기존브랜드_기준표미등록행수'].sum()),
  '회사판정':audit.회사판정.value_counts().to_dict(),'브랜드판정':audit.브랜드판정.value_counts().to_dict(),
  '기존회사_네이버후보_DB대조':audit.loc[audit.회사판정.eq('기존 연결 유지'),'네이버회사_DB대조'].value_counts().to_dict(),
  '기존브랜드_네이버후보_DB대조_원본전체':audit.loc[audit.브랜드판정.eq('기존 연결 유지'),'네이버브랜드_DB대조_원본전체'].value_counts().to_dict(),
  '회사보류사유':audit.loc[audit.회사판정.eq('보류'),'회사상세'].value_counts().to_dict(),
  '브랜드보류사유':audit.loc[audit.브랜드판정.eq('보류'),'브랜드상세'].value_counts().to_dict(),
  '최다연결_선택단지':int(audit['최다연결_선택근거'].str.contains('최다 연결 순번',regex=False).sum()),
  '별칭충돌':sorted(alias_conflicts),'주의':'복수 순번은 기존 오피스텔 연결 최다를 선택하며 같은 종류의 완전 식별번호가 상이하거나 동률·전부 0이면 보류한다. 식별정보 부재로 동명 다른 회사가 선택될 수 있다. 기존 회사·브랜드 매핑은 원본 보존. 기존 브랜드 연결이 없는 단지의 신규 후보는 작업구분 F, 작업자 538, 작업일시 실행일 YYYYMMDD를 사용하며 순번은 DB 자동 증가를 사용한다. F는 데이터 패턴과 사용자 결정에 따른 값이며 공식 의미는 확인되지 않았다.'}
 return result_co,result_br,audit,summary

def build_for_run(folder,reference_paths=None,map_reference=None,basic_override=None,code_override=None,regions_override=None):
 folder=Path(folder);paths=dict(DEFAULT_PATHS);paths.update(reference_paths or {})
 for k,p in paths.items():
  if not Path(p).is_file():raise FileNotFoundError('필요한 원천 파일 없음: '+str(p))
 if map_reference is None:map_reference=Path.home()/'Downloads'/'moduwww.지도_기본정보좌표.csv'
 if not Path(map_reference).is_file():raise FileNotFoundError('지도 코드 충돌 검사용 CSV 필요: '+str(map_reference))
 basic=basic_override if basic_override is not None else pd.read_parquet(folder/'오피스텔_기본정보_전국8.parquet')
 code=code_override if code_override is not None else _read(folder/'오피스텔코드_연결발급_검수.csv')
 regions=regions_override if regions_override is not None else json.loads((folder/'진행현황.json').read_text(encoding='utf8'))
 naver=_parquet_optional(regions)
 co,br,audit,summary=generate(basic,code,naver,_read(paths['회사기준']),_read(paths['브랜드기준']),_read(paths['기존회사연결']),_read(paths['기존브랜드연결']),_read(map_reference))
 summary['원천파일_시각']={k:datetime.fromtimestamp(Path(p).stat().st_mtime,ZoneInfo('Asia/Seoul')).isoformat(timespec='seconds') for k,p in paths.items()}
 summary['지도CSV_시각']=datetime.fromtimestamp(Path(map_reference).stat().st_mtime,ZoneInfo('Asia/Seoul')).isoformat(timespec='seconds')
 for df,name in [(co,'INFO_기본정보_건설회사_오피스텔_전국8'),(br,'INFO_기본정보_건설회사브랜드_매핑_오피스텔_전국8'),(audit,'건설회사_브랜드_단지별검수_전국8')]:
  df.to_parquet(folder/(name+'.parquet'),index=False);df.to_csv(folder/(name+'.csv'),encoding='utf-8-sig',index=False);df.to_excel(folder/(name+'.xlsx'),index=False)
 (folder/'건설회사_브랜드_검수요약_전국8.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2),encoding='utf8')
 print('건설회사·브랜드 결과: 단지',summary['단지수'],'/ 회사 행',summary['회사결과행수'],'/ 브랜드 행',summary['브랜드결과행수'],flush=True)
 print('단지별 회사 판정:',summary['회사판정'],'/ 브랜드 판정:',summary['브랜드판정'],flush=True)
 return summary
