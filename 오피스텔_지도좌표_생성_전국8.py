"""전국 오피스텔 산출물을 지도_기본정보좌표 형식의 파일로 변환한다.

회사 DB에는 쓰지 않는다. 기준 지도 CSV는 과거 저장본이므로 실제 DB 적재 전
최신 DB 중복·순번 발급 및 NULL 허용 여부를 반드시 다시 확인해야 한다.
"""
from pathlib import Path
from contextlib import closing
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import json,re,sqlite3,time,math
import pandas as pd
import pyarrow.dataset as ds
import pyarrow.compute as pc
import requests

KEYS=['관리_건축물대장_pk','대장_종류_코드_명']
COLUMNS=['지도_기본정보좌표_순번','물건분류코드','기본정보코드','구글좌표X','구글좌표Y','레벨','등록일시','지도좌표X','지도좌표Y']
MAP_CSV=Path.home()/'Downloads'/'moduwww.지도_기본정보좌표.csv'
KST=ZoneInfo('Asia/Seoul')

def _text(value):
    if value is None or pd.isna(value):return ''
    s=str(value).strip()
    return '' if s.lower() in ('nan','none','null','nat','<na>') else s

def _position(x,y):
    try: x=float(x);y=float(y)
    except (TypeError,ValueError):return False
    return 124<=x<=132 and 33<=y<=39.5

def _document_pnu(doc):
    """카카오 주소를 전국6/7의 대장형 19자리 키(대지 0, 산 1)로 변환한다."""
    addr=doc.get('address') or {}
    law=_text(addr.get('b_code')); mountain=_text(addr.get('mountain_yn')).upper()
    main=_text(addr.get('main_address_no'));sub=_text(addr.get('sub_address_no')) or '0'
    if not re.fullmatch(r'\d{10}',law) or mountain not in ('Y','N') or not re.fullmatch(r'\d{1,4}',main) or not re.fullmatch(r'\d{1,4}',sub) or int(main)==0:return ''
    # 이 노트북의 PNU는 공식 지적 PNU의 1·2가 아니라 대장 대지구분코드 0·1을 사용한다.
    return law+('1' if mountain=='Y' else '0')+main.zfill(4)+sub.zfill(4)

def _choose_doc(payload,pnu):
    if not re.fullmatch(r'\d{19}',_text(pnu)):return None,'대장 PNU 형식 오류'
    docs=payload.get('documents') if isinstance(payload,dict) else None
    if not isinstance(docs,list):raise ValueError('카카오 응답 형식 오류')
    if not docs:return None,'카카오 검색결과 없음'
    hits=[doc for doc in docs if isinstance(doc,dict) and _document_pnu(doc)==pnu and _position(doc.get('x'),doc.get('y'))]
    unique={(_text(d.get('x')),_text(d.get('y'))) for d in hits}
    if not unique:return None,'카카오 검색 주소와 대장 PNU 불일치 또는 좌표 누락'
    if len(unique)!=1:return None,'동일 PNU의 서로 다른 좌표 복수 후보'
    x,y=next(iter(unique));return (x,y),'PNU 일치'

def _lookup_query(query,key,session,con,*,pause=0.1,max_age_days=30):
    cached=con.execute('SELECT payload, fetched_at FROM geo_responses WHERE query=?',(query,)).fetchone()
    if cached:
        try:
            when=datetime.fromisoformat(cached[1])
            if when.tzinfo is None:when=when.replace(tzinfo=KST)
            if datetime.now(KST)-when <= timedelta(days=max_age_days):return json.loads(cached[0]),'검증캐시'
        except (ValueError,TypeError,json.JSONDecodeError):pass
    if not key:return None,'API 키 없음'
    for attempt in range(3):
        try:
            if pause:time.sleep(pause)
            response=session.get('https://dapi.kakao.com/v2/local/search/address.json',params={'query':query},headers={'Authorization':'KakaoAK '+key},timeout=15)
            if response.status_code==429 or response.status_code>=500:
                if attempt<2:time.sleep(attempt+1);continue
            response.raise_for_status();payload=response.json()
            if not isinstance(payload,dict) or not isinstance(payload.get('documents'),list):raise ValueError('카카오 응답 형식 오류')
            con.execute('INSERT OR REPLACE INTO geo_responses(query,payload,fetched_at) VALUES (?,?,?)',(query,json.dumps(payload,ensure_ascii=False),datetime.now(KST).isoformat(timespec='seconds')))
            con.commit();return payload,'API'
        except requests.RequestException:
            if attempt==2:raise RuntimeError('카카오 주소 API 요청 실패. 결과를 확인하고 재실행하세요.') from None
            time.sleep(attempt+1)
    raise RuntimeError('카카오 주소 API 요청 실패')

def _ledger_addresses(basic,regions):
    ids={kind:set(basic.loc[basic[KEYS[1]].eq(kind),KEYS[0]]) for kind in ('표제부','총괄표제부')}
    chunks=[]
    for region in regions:
        for file,kind in [('pyo.parquet','표제부'),('chongpyo.parquet','총괄표제부')]:
            if not ids[kind]:continue
            p=Path(region['대장원천경로'])/file
            if not p.is_file():raise FileNotFoundError('지도 좌표용 대장 원천 없음: '+str(p))
            data=ds.dataset(p,format='parquet').to_table(columns=['관리_건축물대장_PK','도로명_대지_위치','대지_위치'],filter=pc.field('관리_건축물대장_PK').isin(list(ids[kind]))).to_pandas().fillna('')
            if not data.empty:data[KEYS[1]]=kind;chunks.append(data)
    if not chunks:return pd.DataFrame(columns=KEYS+['도로명_대지_위치','대지_위치'])
    addr=pd.concat(chunks,ignore_index=True).rename(columns={'관리_건축물대장_PK':KEYS[0]})
    for c in KEYS+['도로명_대지_위치','대지_위치']:addr[c]=addr[c].map(_text)
    return addr[KEYS+['도로명_대지_위치','대지_위치']].drop_duplicates()

def generate_map(basic,code_audit,regions,reference,api_key,cache_path,*,request_limit=50000,pause=0.1):
    """기본정보 각 단지에 대해 지도 후보와 전체 단지별 검수 내역을 반환한다."""
    b=basic.copy().reset_index(drop=True)
    for c in KEYS+['오피스텔코드','PNU','오피스텔명']:b[c]=b[c].map(_text)
    if b[KEYS].eq('').any(axis=None) or b.duplicated(KEYS).any():raise ValueError('기본정보 단지키 누락·중복')
    ca=code_audit[KEYS+['오피스텔코드','코드판정']].copy()
    for c in KEYS+['오피스텔코드','코드판정']:ca[c]=ca[c].map(_text)
    if ca.duplicated(KEYS).any():raise ValueError('코드 연결 검수의 단지키 중복')
    ca=ca.rename(columns={'오피스텔코드':'_검수코드','코드판정':'_코드판정'})
    b=b.merge(ca,on=KEYS,how='left',validate='one_to_one')
    if b['_코드판정'].isna().any() or not b.오피스텔코드.eq(b['_검수코드']).all():raise ValueError('기본정보 코드와 발급 검수 자료가 일치하지 않습니다')
    if not b['_코드판정'].isin(['회사 DB 기존코드','기발급 코드 재사용','신규 발급','보류']).all():raise ValueError('알 수 없는 코드 판정')
    valid_code=b.오피스텔코드.str.fullmatch(r'G\d{14}');v=b.loc[valid_code,'오피스텔코드']
    if v.duplicated().any():raise ValueError('오피스텔코드 중복')
    ref=reference.copy().fillna('')
    if list(ref.columns)!=COLUMNS:raise ValueError('지도 기준 파일의 9개 칼럼·순서가 예상과 다릅니다')
    for c in COLUMNS:ref[c]=ref[c].map(_text)
    ref=ref[ref.물건분류코드.eq('D')].copy()
    if ref.기본정보코드.eq('').any() or ref.기본정보코드.duplicated().any():raise ValueError('지도 기준 오피스텔코드 누락·중복')
    old={r['기본정보코드']:r for r in ref.to_dict('records')}
    need=b[valid_code].copy()
    addr=_ledger_addresses(need,regions)
    dupkeys=set(tuple(row) for row in addr.loc[addr.duplicated(KEYS,keep=False),KEYS].itertuples(index=False,name=None))
    addr=addr[~addr.duplicated(KEYS,keep=False)]
    adr={tuple(r[c] for c in KEYS):(r['도로명_대지_위치'],r['대지_위치']) for r in addr.to_dict('records')}
    cache_path=Path(cache_path);cache_path.parent.mkdir(parents=True,exist_ok=True)
    rows=[];audit=[];started=datetime.now(KST);api_requests=0
    with closing(sqlite3.connect(str(cache_path),timeout=60)) as con,requests.Session() as session:
        con.execute('CREATE TABLE IF NOT EXISTS geo_responses(query TEXT PRIMARY KEY,payload TEXT NOT NULL,fetched_at TEXT NOT NULL)');con.commit()
        for count,r in enumerate(b.to_dict('records'),1):
            k=tuple(r[c] for c in KEYS);code=r['오피스텔코드'];pnu=r['PNU']
            entry={c:r[c] for c in KEYS+['오피스텔명','PNU','오피스텔코드']}
            entry.update({'판정':'','상세':'','검색주소':'','좌표원천':'','구글좌표X':'','구글좌표Y':'','DB구글좌표X':'','DB구글좌표Y':'','DB거리차이m':None})
            if not re.fullmatch(r'G\d{14}',code):entry['판정']='보류';entry['상세']='오피스텔코드 미확정·형식 오류'
            elif r['_코드판정']=='보류':entry['판정']='보류';entry['상세']='오피스텔코드 연결·발급 검수 보류'
            elif code in old and r['_코드판정']!='회사 DB 기존코드':
                entry['판정']='보류';entry['상세']='신규 코드가 기존 지도 코드와 충돌; 단지 동일 여부 확인 필요'
            elif k in dupkeys:entry['판정']='보류';entry['상세']='동일 대장키의 주소 후보 복수'
            elif not re.fullmatch(r'\d{19}',pnu):entry['판정']='보류';entry['상세']='대장 PNU 형식 오류'
            else:
                addresses=adr.get(k,('',''));queries=list(dict.fromkeys(a for a in addresses if a))
                if not queries:entry['판정']='보류';entry['상세']='대장 주소 없음'
                else:
                    reasons=[]
                    for query in queries:
                        # 예산은 실제 API 호출에만 적용하며, 기존 완전 응답 캐시는 계속 재사용한다.
                        has_cache=con.execute('SELECT fetched_at FROM geo_responses WHERE query=?',(query,)).fetchone()
                        fresh=False
                        if has_cache:
                            try:
                                when=datetime.fromisoformat(has_cache[0]);when=when if when.tzinfo else when.replace(tzinfo=KST)
                                fresh=datetime.now(KST)-when <= timedelta(days=30)
                            except (ValueError,TypeError):pass
                        if not fresh and api_requests>=request_limit:reasons.append('카카오 API 호출 한도 도달');break
                        payload,via=_lookup_query(query,api_key,session,con,pause=pause)
                        if via=='API':api_requests+=1
                        if payload is None:reasons.append(via);continue
                        xy,reason=_choose_doc(payload,pnu)
                        if xy is None:reasons.append(reason);continue
                        x,y=xy
                        row=dict.fromkeys(COLUMNS,'');row.update({'물건분류코드':'D','기본정보코드':code,'구글좌표X':x,'구글좌표Y':y,'등록일시':datetime.now(KST).strftime('%Y%m%d%H%M%S')})
                        rows.append(row);entry.update({'판정':'카카오 좌표 생성','상세':'법정동·산여부·본부번 일치','검색주소':query,'좌표원천':'카카오 '+via,'구글좌표X':x,'구글좌표Y':y})
                        source=old.get(code)
                        if source and r['_코드판정']=='회사 DB 기존코드' and _position(source['구글좌표X'],source['구글좌표Y']):
                            lon1,lat1,lon2,lat2=map(math.radians,[float(x),float(y),float(source['구글좌표X']),float(source['구글좌표Y'])])
                            h=math.sin((lat2-lat1)/2)**2+math.cos(lat1)*math.cos(lat2)*math.sin((lon2-lon1)/2)**2
                            entry.update({'DB구글좌표X':source['구글좌표X'],'DB구글좌표Y':source['구글좌표Y'],'DB거리차이m':2*6371008.8*math.asin(min(1,math.sqrt(h)))})
                        break
                    if not entry['판정']:entry['판정']='보류';entry['상세']='; '.join(dict.fromkeys(reasons))
            audit.append(entry)
            if count%1000==0:print('지도 좌표 검수',count,'/',len(b),'API 호출',api_requests,flush=True)
    result=pd.DataFrame(rows,columns=COLUMNS);audit=pd.DataFrame(audit)
    if len(audit)!=len(b) or audit.duplicated(KEYS).any():raise AssertionError('검수 단지 수·키 오류')
    if result.기본정보코드.duplicated().any() or not result.물건분류코드.eq('D').all():raise AssertionError('지도 결과 코드 오류')
    if not all(_position(x,y) for x,y in zip(result.구글좌표X,result.구글좌표Y)):raise AssertionError('유효하지 않은 좌표')
    dist=pd.to_numeric(audit['DB거리차이m'],errors='coerce').dropna()
    summary={'원본_단지':len(b),'지도결과':len(result),'판정별':audit.판정.value_counts().to_dict(),'보류사유':audit.loc[audit.판정.eq('보류'),'상세'].value_counts().to_dict(),'신규_API호출':api_requests,'DB좌표비교':{'비교건수':len(dist),'1m이내':int((dist<=1).sum()),'10m이내':int((dist<=10).sum()),'50m이내':int((dist<=50).sum()),'100m이내':int((dist<=100).sum())},'참조자료_주의':'DB 비교는 지도 CSV 저장본 기준; DB에 쓰기 전 최신 상태와 순번 발급 방식을 확인해야 함','기준시각':started.isoformat(timespec='seconds')}
    return result,audit,summary

def build_map_for_run(folder,regions,api_key,reference_path=MAP_CSV,*,request_limit=50000,pause=0.1):
    folder=Path(folder);p=folder/'오피스텔_기본정보_전국8.parquet'
    if not Path(reference_path).is_file():raise FileNotFoundError('기존 지도 기준 CSV 필요: '+str(reference_path))
    basic=pd.read_parquet(p);reference=pd.read_csv(reference_path,encoding='utf-8-sig',dtype=str,keep_default_na=False)
    code_path=folder/'오피스텔코드_연결발급_검수.csv'
    if not code_path.is_file():raise FileNotFoundError('오피스텔코드 연결·발급 검수 자료 필요: '+str(code_path))
    code_audit=pd.read_csv(code_path,encoding='utf-8-sig',dtype=str,keep_default_na=False)
    result,audit,summary=generate_map(basic,code_audit,regions,reference,api_key,folder/'지도좌표_카카오API_검증캐시.sqlite3',request_limit=request_limit,pause=pause)
    summary['기존지도CSV']=str(Path(reference_path).resolve());summary['기존지도CSV_수정시각']=datetime.fromtimestamp(Path(reference_path).stat().st_mtime,KST).isoformat(timespec='seconds')
    for df,name in [(result,'지도_기본정보좌표_오피스텔_전국8'),(audit,'지도좌표_단지별_검수_전국8')]:
        df.to_parquet(folder/(name+'.parquet'),index=False)
        df.to_csv(folder/(name+'.csv'),encoding='utf-8-sig',index=False)
        df.to_excel(folder/(name+'.xlsx'),index=False)
    (folder/'지도좌표_검수요약_전국8.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2),encoding='utf8')
    print('지도좌표 결과',summary,flush=True)
    return summary
