"""기존 지도 정보를 유지하고 좌표가 없는 단지만 카카오 주소검색으로 보완한다.

회사 DB에는 읽기만 수행하며 결과는 검수 파일로 저장한다.
"""
from pathlib import Path
from contextlib import closing
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
import json,re,sqlite3,time
import pandas as pd
import pymysql,requests
import 오피스텔_지도좌표_생성_전국8 as previous

KEYS=previous.KEYS; COLUMNS=previous.COLUMNS; MAP_CSV=previous.MAP_CSV
KST=ZoneInfo('Asia/Seoul');_text=previous._text;_position=previous._position

def _reference_from_db():
    """오피스텔에 해당하는 지도 행만 일관된 읽기 전용 스냅샷으로 가져온다."""
    from 오피스텔_평형보존_전국9 import _db_connection_args
    with pymysql.connect(**_db_connection_args(),connect_timeout=10,read_timeout=180,autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
            cur.execute('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
        with conn.cursor(pymysql.cursors.SSCursor) as cur:
            cur.execute('SELECT '+','.join('`'+col+'`' for col in COLUMNS)+' FROM `moduwww`.`지도_기본정보좌표` WHERE `물건분류코드`=%s',('D',))
            rows=[]
            while True:
                block=cur.fetchmany(10000)
                if not block:break
                rows.extend(tuple(None if v is None else str(v) for v in row) for row in block)
        conn.rollback()
    return pd.DataFrame(rows,columns=COLUMNS)

def load_reference(reference_path=MAP_CSV):
    """최신 DB를 우선하며 SELECT 권한이 없을 때만 CSV 시점과 함께 대체한다."""
    try:
        rows=_reference_from_db()
        return rows,{'종류':'현재 DB 읽기 전용','조회시각':datetime.now(KST).isoformat(timespec='seconds')}
    except pymysql.err.OperationalError as e:
        if not e.args or e.args[0]!=1142:raise
        p=Path(reference_path)
        if not p.is_file():raise FileNotFoundError('지도 DB 조회 권한이 없고 대체 CSV도 없습니다: '+str(p)) from None
        print('주의: 지도 DB SELECT 권한이 없어 CSV 저장본을 사용합니다. 최신 DB와 다를 수 있습니다.',flush=True)
        rows=pd.read_csv(p,encoding='utf-8-sig',dtype=str,keep_default_na=False)
        return rows,{'종류':'DB 권한 없음·CSV 저장본','경로':str(p.resolve()),'파일수정시각':datetime.fromtimestamp(p.stat().st_mtime,KST).isoformat(timespec='seconds')}

def _query(query,key,session,con,budget,pause=0.1,max_age_days=30):
    """API 횟수는 실제 HTTP 요청마다 증가하며 성공적인 응답만 캐시한다."""
    hit=con.execute('SELECT payload,fetched_at FROM geo_responses WHERE query=?',(query,)).fetchone()
    if hit:
        try:
            t=datetime.fromisoformat(hit[1]);t=t if t.tzinfo else t.replace(tzinfo=KST)
            if datetime.now(KST)-t<=timedelta(days=max_age_days):
                payload=json.loads(hit[0])
                if isinstance(payload,dict) and isinstance(payload.get('documents'),list):return payload,'캐시'
        except (ValueError,TypeError,json.JSONDecodeError):pass
    if not key:return None,'API 키 없음'
    if budget['stopped']:return None,budget.get('stop_reason','카카오 API 조회 중단')
    if budget['used']>=budget['limit']:return None,'카카오 API 호출 한도 도달'
    try:
        if pause:time.sleep(pause)
        budget['used']+=1
        response=session.get('https://dapi.kakao.com/v2/local/search/address.json',params={'query':query},headers={'Authorization':'KakaoAK '+key},timeout=15)
        if response.status_code==429:
            budget.update(stopped=True,stop_reason='카카오 API 한도 응답(429)');return None,budget['stop_reason']
        if response.status_code==400:
            try: error_code=response.json().get('code')
            except (ValueError,TypeError,AttributeError):error_code=None
            if str(error_code)=='-10':
                budget.update(stopped=True,stop_reason='카카오 API 한도 응답(400/-10)');return None,budget['stop_reason']
        if response.status_code in (401,403):
            budget.update(stopped=True,stop_reason='카카오 API 인증·권한 오류('+str(response.status_code)+')');return None,budget['stop_reason']
        if response.status_code!=200:return None,'카카오 API HTTP '+str(response.status_code)
        payload=response.json()
        if not isinstance(payload,dict) or not isinstance(payload.get('documents'),list):return None,'카카오 응답 형식 오류'
        con.execute('INSERT OR REPLACE INTO geo_responses(query,payload,fetched_at) VALUES (?,?,?)',(query,json.dumps(payload,ensure_ascii=False),datetime.now(KST).isoformat(timespec='seconds')));con.commit()
        return payload,'API'
    except (requests.RequestException,ValueError,TypeError):return None,'카카오 API 요청 실패'

def _first_coordinates(payload):
    docs=payload.get('documents') if isinstance(payload,dict) else None
    if not isinstance(docs,list):return None,'카카오 응답 형식 오류'
    for document in docs:
        if isinstance(document,dict) and _position(document.get('x'),document.get('y')):
            return (_text(document['x']),_text(document['y'])),'카카오 첫 유효 좌표'
    return None,'카카오 검색결과 또는 유효 좌표 없음'

def generate_map(basic,code_audit,regions,reference,api_key,cache_path,*,request_limit=50000,pause=0.1):
    if isinstance(request_limit,bool) or not isinstance(request_limit,int) or request_limit<0:raise ValueError('API 호출 한도는 0 이상의 정수여야 합니다.')
    b=basic.copy().reset_index(drop=True)
    for c in KEYS+['오피스텔코드','PNU','오피스텔명']:
        if c not in b:raise ValueError('기본정보 칼럼 누락: '+c)
        b[c]=b[c].map(_text)
    if b[KEYS].eq('').any(axis=None) or b.duplicated(KEYS).any():raise ValueError('기본정보 단지키 누락·중복')
    ca=code_audit[KEYS+['오피스텔코드','코드판정']].copy()
    for c in ca.columns:ca[c]=ca[c].map(_text)
    if ca.duplicated(KEYS).any():raise ValueError('코드 검수의 단지키 중복')
    ca=ca.rename(columns={'오피스텔코드':'_검수코드','코드판정':'_코드판정'})
    b=b.merge(ca,on=KEYS,how='left',validate='one_to_one')
    if b['_코드판정'].isna().any() or not b.오피스텔코드.eq(b['_검수코드']).all():raise ValueError('기본정보와 코드 검수 불일치')
    if not b['_코드판정'].isin(['회사 DB 기존코드','기발급 코드 재사용','신규 발급','보류']).all():raise ValueError('알 수 없는 코드 판정')
    valid=b.오피스텔코드.str.fullmatch(r'G\d{14}')
    if b.loc[valid,'오피스텔코드'].duplicated().any():raise ValueError('산출 오피스텔코드 중복')
    ref=reference.copy()
    if list(ref.columns)!=COLUMNS:raise ValueError('지도 원천의 9개 칼럼·순서가 예상과 다릅니다.')
    ref=ref[ref['물건분류코드'].map(_text).eq('D')].copy()
    ref['_code']=ref['기본정보코드'].map(_text)
    if ref['_code'].eq('').any() or ref['_code'].duplicated().any():raise ValueError('기존 지도 오피스텔코드 누락·중복')
    old={r['_code']:{c:r[c] for c in COLUMNS} for r in ref.to_dict('records')}
    # 기존 좌표가 있는 경우에는 주소 원천을 읽거나 API를 조회할 필요가 없다.
    need_mask=[]
    for r in b.to_dict('records'):
        code=r['오피스텔코드'];oldrow=old.get(code)
        eligible=bool(re.fullmatch(r'G\d{14}',code)) and r['_코드판정']!='보류' and (not oldrow or r['_코드판정']=='회사 DB 기존코드')
        need_mask.append(eligible and (not oldrow or not _text(oldrow['구글좌표X']) or not _text(oldrow['구글좌표Y'])))
    need=b.loc[need_mask].copy()
    addresses=previous._ledger_addresses(need,regions) if len(need) else pd.DataFrame(columns=KEYS+['도로명_대지_위치','대지_위치'])
    address_map={}
    for r in addresses.to_dict('records'):
        key=tuple(_text(r[c]) for c in KEYS);lst=address_map.setdefault(key,[])
        for col in ['도로명_대지_위치','대지_위치']:
            value=_text(r[col])
            if value and value not in lst:lst.append(value)
    cache_path=Path(cache_path);cache_path.parent.mkdir(parents=True,exist_ok=True)
    rows=[];audit=[];budget={'used':0,'limit':request_limit,'stopped':False};started=datetime.now(KST)
    with closing(sqlite3.connect(str(cache_path),timeout=60)) as con,requests.Session() as session:
        con.execute('CREATE TABLE IF NOT EXISTS geo_responses(query TEXT PRIMARY KEY,payload TEXT NOT NULL,fetched_at TEXT NOT NULL)');con.commit()
        for i,r in enumerate(b.to_dict('records'),1):
            code=r['오피스텔코드'];key=tuple(r[c] for c in KEYS);oldrow=old.get(code)
            entry={c:r[c] for c in KEYS+['오피스텔명','PNU','오피스텔코드']}
            entry.update({'판정':'','상세':'','검색주소':'','좌표원천':'','구글좌표X':'','구글좌표Y':''})
            if not re.fullmatch(r'G\d{14}',code):entry.update({'판정':'보류','상세':'오피스텔코드 미확정·형식 오류'})
            elif r['_코드판정']=='보류':entry.update({'판정':'보류','상세':'오피스텔코드 연결·발급 검수 보류'})
            elif oldrow is not None and r['_코드판정']!='회사 DB 기존코드':entry.update({'판정':'보류','상세':'신규 코드가 기존 지도 코드와 충돌'})
            elif oldrow is not None and _text(oldrow['구글좌표X']) and _text(oldrow['구글좌표Y']):
                rows.append(oldrow.copy())
                entry.update({'판정':'기존 좌표 유지','상세':'기존 지도 행 전체 유지' if _position(oldrow['구글좌표X'],oldrow['구글좌표Y']) else '기존 좌표 형식·범위 확인 필요; 원본 유지','좌표원천':'기존 지도 원천','구글좌표X':_text(oldrow['구글좌표X']),'구글좌표Y':_text(oldrow['구글좌표Y'])})
            else:
                row=oldrow.copy() if oldrow is not None else dict.fromkeys(COLUMNS,'')
                if oldrow is None:row.update({'물건분류코드':'D','기본정보코드':code})
                reasons=[];matched=False
                for query in address_map.get(key,[]):
                    payload,via=_query(query,api_key,session,con,budget,pause=pause)
                    if payload is None:reasons.append(via);continue
                    xy,reason=_first_coordinates(payload)
                    if xy is None:reasons.append(reason);continue
                    row['구글좌표X'],row['구글좌표Y']=xy
                    if oldrow is None:row['등록일시']=datetime.now(KST).strftime('%Y%m%d%H%M%S')
                    entry.update({'판정':'카카오 좌표 생성','상세':'주소 대조 없이 카카오 첫 유효 좌표 사용','검색주소':query,'좌표원천':'카카오 '+via,'구글좌표X':xy[0],'구글좌표Y':xy[1]});matched=True;break
                rows.append(row)
                if not matched:entry.update({'판정':'좌표 미확보','상세':'; '.join(dict.fromkeys(reasons)) if reasons else '검색할 대장 주소 없음','좌표원천':'기존 지도 원천' if oldrow is not None else ''})
            audit.append(entry)
            if i%1000==0:print('지도 좌표 처리',i,'/',len(b),'실제 API 요청',budget['used'],flush=True)
    result=pd.DataFrame(rows,columns=COLUMNS);checks=pd.DataFrame(audit)
    if len(checks)!=len(b) or checks.duplicated(KEYS).any():raise AssertionError('단지별 검수 건수 오류')
    if result['기본정보코드'].map(_text).duplicated().any() or not result['물건분류코드'].map(_text).eq('D').all():raise AssertionError('지도 결과 코드 오류')
    keep=set(checks.loc[checks.판정.eq('기존 좌표 유지'),'오피스텔코드'])
    current=result[result.기본정보코드.map(_text).isin(keep)].copy()
    current.index=current['기본정보코드'].map(_text)
    for code in keep:
        for col in COLUMNS:
            expected=old[code][col];actual=current.loc[code,col]
            if not ((pd.isna(expected) and pd.isna(actual)) or expected==actual):raise AssertionError('기존 지도 행 변경: '+code+' '+col)
    summary={'대상단지':len(b),'지도결과행':len(result),'기존좌표유지':int(checks.판정.eq('기존 좌표 유지').sum()),'카카오좌표생성':int(checks.판정.eq('카카오 좌표 생성').sum()),'좌표미확보':int(checks.판정.eq('좌표 미확보').sum()),'코드보류':int(checks.판정.eq('보류').sum()),'실제API호출':budget['used'],'API요청상한':request_limit,'판정별':checks.판정.value_counts().to_dict(),'주소검증':'카카오 조회 결과와 대장 주소의 일치 여부를 비교하지 않음','DB쓰기':'없음','주의':'결과는 산출 단지 대상 지도 후보이며 기존 지도 테이블 전체 대체본이 아님. 좌표 없는 행은 검수 후 처리.' ,'생성시각':started.isoformat(timespec='seconds')}
    return result,checks,summary

def build_map_for_run(folder,regions,api_key,reference_path=MAP_CSV,*,request_limit=50000,pause=0.1):
    folder=Path(folder);basic=pd.read_parquet(folder/'오피스텔_기본정보_전국8.parquet')
    p=folder/'오피스텔코드_연결발급_검수.csv'
    if not p.is_file():raise FileNotFoundError('코드 검수 파일 없음: '+str(p))
    code=pd.read_csv(p,encoding='utf-8-sig',dtype=str,keep_default_na=False)
    reference,provenance=load_reference(reference_path)
    result,audit,summary=generate_map(basic,code,regions,reference,api_key,folder/'지도좌표_카카오API_검증캐시.sqlite3',request_limit=request_limit,pause=pause)
    summary['기존지도원천']=provenance
    for frame,name in [(result,'지도_기본정보좌표_오피스텔_전국8'),(audit,'지도좌표_단지별_검수_전국8')]:
        frame.to_parquet(folder/(name+'.parquet'),index=False)
        frame.to_csv(folder/(name+'.csv'),encoding='utf-8-sig',index=False)
        frame.to_excel(folder/(name+'.xlsx'),index=False)
    (folder/'지도좌표_검수요약_전국8.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2),encoding='utf8')
    print('지도좌표 결과',summary,flush=True)
    return summary
