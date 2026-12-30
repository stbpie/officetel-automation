"""오피스텔별 역 출구의 카카오 도보 경로를 비교하는 검수용 생성기.

기존 교통정보를 보존하며 DB에는 쓰지 않는다. 노선 대응, 역 범위와
이동수단 코드, 시간 변환은 운영 기준 확정 전까지 후보라는 점을 기록한다.
"""
from pathlib import Path
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import hashlib
import json
import math
import sqlite3
import time
import numpy as np
import pandas as pd
import requests

COLS = ['매물분류','기본정보코드','노선번호','역번호','출구','이동수단','소요시간','계산기준','거리']
DOWN = Path.home() / 'Downloads'
STATIONS = DOWN / 'MODUINTRA.지하철노선.csv'
EXITS = DOWN / 'moduintra.`r114_지하철출입구정보`.csv'
TRAFFIC = DOWN / 'moduintra.교통소요시간정보.csv'
URL = 'https://dapi.kakao.com/v2/routing/walk'

def _codes(s):
    return s.astype(str).str.strip().str.replace(r'^0+(?=\d)', '', regex=True)

def _name(s):
    return s.astype(str).str.replace(r'\([^)]*\)', '', regex=True).str.replace(r'\s+', '', regex=True).str.replace(r'역$', '', regex=True)

def _dist(x1,y1,x2,y2):
    a,b,c,d = map(np.radians, [y1,x1,y2,x2])
    q = np.sin((c-a)/2)**2 + np.cos(a)*np.cos(c)*np.sin((d-b)/2)**2
    return 12742000 * np.arcsin(np.sqrt(np.clip(q,0,1)))

def build_station_candidates(station_file=STATIONS, exit_file=EXITS, transfer_m=300):
    """회사 노선과 출입구 노선을 역명 집합으로 추정한다. 결과는 확정 매핑이 아니다."""
    s=pd.read_csv(station_file, dtype=str, keep_default_na=False, encoding='utf-8-sig')
    e=pd.read_csv(exit_file, dtype=str, keep_default_na=False, encoding='utf-8-sig')
    for frame,cs in [(s,['LINE','STATION']),(e,['노선코드','역코드','출구'])]:
        for c in cs: frame[c]=_codes(frame[c])
    if s.duplicated(['LINE','STATION']).any() or e.duplicated(['노선코드','역코드','출구']).any():
        raise ValueError('지하철 원천의 노선·역 또는 출구 키가 중복됩니다.')
    s['역명정리']=_name(s.SUBWAY_NAME);e['역명정리']=_name(e.역명)
    for c in ['X좌표','Y좌표']: e[c]=pd.to_numeric(e[c],errors='coerce')
    e=e[e.X좌표.between(124,132)&e.Y좌표.between(33,39.5)&e.출구.ne('0')&e.출구.ne('')].copy()
    ss=s[['LINE','역명정리']].drop_duplicates(); ee=e[['노선코드','노선명','역명정리']].drop_duplicates()
    score=ss.merge(ee,on='역명정리').groupby(['LINE','노선코드','노선명']).size().reset_index(name='공통역')
    sizes=ss.groupby('LINE').size(); line=[]
    for key,n in sizes.items():
        a=score[score.LINE.eq(key)].sort_values(['공통역','노선코드'],ascending=[False,True])
        if a.empty:continue
        best=a.iloc[0]; second=int(a.iloc[1].공통역) if len(a)>1 else 0
        if int(best.공통역)>=5 and best.공통역/n>=.5 and best.공통역>=2*max(second,1):
            line.append({'LINE':key,'노선코드':best.노선코드,'노선명':best.노선명,'공통역':int(best.공통역),'회사역수':int(n),'차순위공통역':second})
    line=pd.DataFrame(line,columns=['LINE','노선코드','노선명','공통역','회사역수','차순위공통역'])
    station_source=e[['노선코드','역코드','역명','역명정리']].drop_duplicates()
    sm=s.merge(line,on='LINE',how='left').merge(station_source,on=['노선코드','역명정리'],how='left')
    sm['후보수']=sm.groupby(['LINE','STATION'])['역코드'].transform('count')
    sm['판정']=np.where(sm.노선코드.isna(),'노선 보류',np.where(sm.후보수.eq(1),'역 대응 후보',np.where(sm.후보수.eq(0),'역 미연결','역 후보 복수')))
    good=sm[sm.판정.eq('역 대응 후보')].copy()
    # Closed/unopened stations are held: status 1 means open only when verified by source documentation.
    good=good[good.개통여부.eq('1')].copy()
    primary=good[['LINE','STATION','SUBWAY_NAME','역명정리','노선코드','역코드']].merge(
        e,on=['노선코드','역코드','역명정리'],how='inner',suffixes=('_회사',''))
    primary['연결방식']='동일노선';primary['직접역명']=primary.SUBWAY_NAME
    basecols=['LINE','STATION','직접역명','역명정리','노선코드','역코드','노선명','역명','출구','X좌표','Y좌표','연결방식']
    primary=primary[basecols]
    # Only alternate lines whose company station has the same name; require physical proximity to a primary exit.
    company_st=good[['LINE','STATION','역명정리','노선코드']].drop_duplicates()
    a=primary[['LINE','STATION','직접역명','역명정리','X좌표','Y좌표']].rename(columns={'X좌표':'기준X','Y좌표':'기준Y'})
    possible=company_st.merge(e,on=['역명정리'],how='inner',suffixes=('_회사',''))
    possible=possible[possible.노선코드.ne(possible.노선코드_회사)]
    valid_source=good[['역명정리','노선코드']].drop_duplicates().assign(_회사에_존재=1)
    possible=possible.merge(valid_source,on=['역명정리','노선코드'],how='inner')
    possible=possible.merge(a,on=['LINE','STATION','역명정리'],how='inner')
    possible=possible[_dist(possible.X좌표,possible.Y좌표,possible.기준X,possible.기준Y)<=transfer_m].copy()
    possible['연결방식']='환승역 타노선 후보'
    possible=possible[basecols].drop_duplicates(['LINE','STATION','노선코드','역코드','출구','X좌표','Y좌표'])
    union=pd.concat([primary,possible],ignore_index=True)
    # If one exit number has conflicting distinct locations, hold that station/exit; do not guess.
    counts=union.groupby(['LINE','STATION','출구']).apply(lambda x: len(set(zip(x.X좌표.round(5),x.Y좌표.round(5))))).rename('좌표수').reset_index()
    union=union.merge(counts,on=['LINE','STATION','출구'],how='left')
    conflict=union[union.좌표수.gt(1)].copy()
    # A conflicting exit could be the closest: hold the entire station, not only that exit.
    bad=conflict[['LINE','STATION']].drop_duplicates().assign(_보류=1)
    union=union.merge(bad,on=['LINE','STATION'],how='left')
    union=union[union._보류.isna()].sort_values('연결방식').drop_duplicates(['LINE','STATION','출구']).drop(columns=['_보류'])
    return union,line,sm,conflict

def _route(con,session,key,sx,sy,ex,ey,budget, pause=0.05):
    ident='|'.join(f'{v:.7f}' for v in (sx,sy,ex,ey))+'|SHORTEST'
    hit=con.execute('select m,s,fetched_at from routes where id=?',(ident,)).fetchone()
    if hit:
        try:
            fetched=datetime.fromisoformat(hit[2])
            if fetched.tzinfo is None:fetched=fetched.replace(tzinfo=ZoneInfo('Asia/Seoul'))
            if datetime.now(ZoneInfo('Asia/Seoul'))-fetched <= timedelta(days=30):return hit[0],hit[1],'캐시'
        except (ValueError,TypeError):pass
    if budget['used']>=budget['limit']:return None,None,'호출 한도 도달'
    if not key:return None,None,'카카오 키 없음'
    budget['used']+=1
    try:
        if pause:time.sleep(pause)
        r=session.get(URL,params={'start_x':sx,'start_y':sy,'end_x':ex,'end_y':ey,'route_mode':'SHORTEST'},headers={'Authorization':'KakaoAK '+key},timeout=20)
        if r.status_code == 429:
            budget['limit']=budget['used']
            return None,None,'API 호출한도 응답(429)'
        if r.status_code == 400:
            try: error_code=r.json().get('code')
            except (ValueError,AttributeError): error_code=None
            if str(error_code)=='-10':
                budget['limit']=budget['used']
                return None,None,'API 호출한도 응답(400/-10)'
        if r.status_code!=200:return None,None,f'HTTP {r.status_code}'
        p=((r.json().get('route') or {}).get('properties') or {})
        m=float(p['totalDistance']);sec=float(p['totalTime'])
        if not math.isfinite(m) or not math.isfinite(sec) or m<0 or sec<0:raise ValueError()
        con.execute('insert or replace into routes values (?,?,?,?)',(ident,m,sec,datetime.now(ZoneInfo('Asia/Seoul')).isoformat(timespec='seconds')));con.commit()
        return m,sec,'API'
    except (requests.RequestException, ValueError, KeyError, TypeError):
        return None,None,'조회 실패'

def generate(map_df, api_key, out_dir, *, station_file=STATIONS, exit_file=EXITS, traffic_file=TRAFFIC,
             radius_m=1000, request_limit=100, max_complexes=None, preserve_existing=True, pause=0.05,
             time_method='카카오초_올림', exit_candidate_limit=None, eligible_codes=None):
    """후보 반경 내 각 역의 출구를 조회해 그중 최단 도보거리 출구를 선택한다.

    후보 반경은 출구 직선거리 기반 사전 선별이며, 카카오 도보시간이 600초 이내인 출구만 사용한다.
    기본은 확보된 출구 전수 비교이며, 상위 N개 지정 시 전체 최단은 보장되지 않는다.
    조회 대상으로 정한 출구 중 한 건이라도 실패하면 해당 역은 보류한다.
    """
    if not (0 < radius_m <= 10000) or request_limit<0: raise ValueError('반경 또는 호출한도가 유효하지 않습니다.')
    if time_method not in ('거리_시속4km_올림','카카오초_올림'):raise ValueError('지원하지 않는 시간 산식입니다.')
    if exit_candidate_limit is not None and (isinstance(exit_candidate_limit,bool) or not isinstance(exit_candidate_limit,int) or exit_candidate_limit<1):
        raise ValueError('출구 후보 수는 양의 정수 또는 None이어야 합니다.')
    output=Path(out_dir);output.mkdir(parents=True,exist_ok=True)
    m=map_df.copy().fillna('');m=m[m.물건분류코드.eq('D')].copy()
    for c in ['기본정보코드','구글좌표X','구글좌표Y']:m[c]=m[c].astype(str).str.strip()
    if m.기본정보코드.eq('').any() or m.duplicated('기본정보코드').any():raise ValueError('지도 결과의 코드 누락 또는 중복')
    if eligible_codes is None:
        # 과거 단독 호출과의 호환. 전국8에서는 기본정보 코드 전체를 명시적으로 전달한다.
        eligible=set(m.기본정보코드)
    else:
        eligible_values=pd.Series(list(eligible_codes),dtype='object').fillna('').astype(str).str.strip()
        if eligible_values.eq('').any() or eligible_values.duplicated().any() or not eligible_values.str.fullmatch(r'G\d{14}').all():
            raise ValueError('기본정보의 대상 오피스텔코드 누락·형식 오류·중복')
        eligible=set(eligible_values)
        if not set(m.기본정보코드).issubset(eligible):raise ValueError('지도 결과에 기본정보 대상 밖의 코드가 있습니다.')
    m['구글좌표X']=pd.to_numeric(m.구글좌표X,errors='coerce');m['구글좌표Y']=pd.to_numeric(m.구글좌표Y,errors='coerce')
    m=m.sort_values('기본정보코드').reset_index(drop=True)
    old=pd.read_csv(traffic_file,dtype=str,keep_default_na=False,encoding='utf-8-sig')
    # 좌표 생성에 실패해 지도 결과에서 빠진 단지라도 기존 교통정보는 보존한다.
    old=old[old.매물분류.eq('D') & old.기본정보코드.isin(eligible)][COLS].copy()
    # One row per complex+line+station as observed. Refuse ambiguous input.
    if old.duplicated(['매물분류','기본정보코드','노선번호','역번호']).any():raise ValueError('기존 교통정보에 단지·노선·역 중복이 있습니다.')
    if preserve_existing:m=m[~m.기본정보코드.isin(old.기본정보코드)].copy()
    else:old=old.iloc[0:0].copy()
    if max_complexes is not None:
        m=m.head(max_complexes).copy()
        # In sample mode, do not include the full nationwide existing table in the sample output.
        old=old.iloc[0:0].copy()
    exits,line,station,conflict=build_station_candidates(station_file,exit_file)
    if exits.empty:raise ValueError('유효한 역·출구 연결 후보가 없습니다.')
    con=sqlite3.connect(output/'카카오_도보경로_캐시.sqlite')
    con.execute('create table if not exists routes (id text primary key,m real,s real,fetched_at text)')
    budget={'used':0,'limit':int(request_limit)}; rows=[];audit=[];session=requests.Session()
    try:
        for _,b in m.iterrows():
            code=b.기본정보코드; bx=b.구글좌표X; by=b.구글좌표Y
            if not (pd.notna(bx) and pd.notna(by) and 124<=bx<=132 and 33<=by<=39.5):
                audit.append({'기본정보코드':code,'판정':'단지 좌표 없음'});continue
            e=exits.copy();e['직선거리m']=_dist(e.X좌표,e.Y좌표,bx,by)
            # Candidate station if at least one exit lies in radius. All exits of it are then compared.
            keys=e[e.직선거리m.le(radius_m)][['LINE','STATION']].drop_duplicates()
            if keys.empty:
                audit.append({'기본정보코드':code,'판정':'반경 내 연결 가능한 역 없음'});continue
            eligible_station_exits=e.merge(keys,on=['LINE','STATION'],how='inner')
            for (line_no,station_no),group in eligible_station_exits.groupby(['LINE','STATION'],sort=True):
                ranked=group.sort_values('직선거리m',kind='stable')
                selected=ranked if exit_candidate_limit is None else ranked.head(exit_candidate_limit)
                fetched=[];failed=[]
                for _,x in selected.iterrows():
                    distance,sec,status=_route(con,session,api_key,float(x.X좌표),float(x.Y좌표),float(bx),float(by),budget,pause)
                    if distance is None:failed.append(str(x.출구)+':'+status)
                    else:fetched.append((distance,sec,str(x.출구),str(x.직접역명),str(x.연결방식)))
                detail={'기본정보코드':code,'노선번호':line_no,'역번호':station_no,'역명':group.iloc[0].직접역명,
                        '출구후보수':len(group),'조회대상수':len(selected),'미조회출구수':len(group)-len(selected),
                        '조회성공수':len(fetched),'실패':'; '.join(failed)}
                if failed:
                    detail['판정']='출구 전수조회 미완료';audit.append(detail);continue
                valid=[x for x in fetched if x[1]<=600]
                if not valid:
                    detail['판정']='카카오 도보시간 10분 초과';detail['최소도보시간초']=min(x[1] for x in fetched);audit.append(detail);continue
                dist,sec,exit_no,station_name,method=min(valid,key=lambda x:(x[0],x[1],x[2]))
                detail.update({'선택출구':exit_no,'도보거리m':dist,'도보시간초':sec,'소요시간산식':'카카오초_올림','출구연결방식':method})
                # 테이블에 저장할 시간도 카카오 도보시간을 분 단위로 올림한다.
                minutes=math.ceil(sec/60)
                rows.append({'매물분류':'D','기본정보코드':code,'노선번호':line_no,'역번호':station_no,'출구':exit_no,
                             '이동수단':'1','소요시간':int(minutes),'계산기준':'도로','거리':round(dist,2)})
                detail['판정']='신규 산출 후보';audit.append(detail)
    finally:con.close();session.close()
    new=pd.DataFrame(rows,columns=COLS)
    combined = new.copy() if old.empty else old.copy() if new.empty else pd.concat([old,new],ignore_index=True)
    if combined.duplicated(['매물분류','기본정보코드','노선번호','역번호']).any():raise ValueError('결과 단지·노선·역 중복')
    for df,name in [(combined,'교통소요시간정보_후보'),(new,'신규_교통정보_후보'),(pd.DataFrame(audit),'교통정보_검수'),(line,'지하철노선_대응후보'),(station,'지하철역_대응검수'),(conflict,'출구좌표_충돌보류')]:
        df.to_csv(output/(name+'.csv'),encoding='utf-8-sig',index=False)
    summary={'출력행':len(combined),'기존유지행':len(old),'신규후보행':len(new),'검수행':len(audit),'API신규호출':budget['used'],
             '기본정보대상단지':len(eligible),'지도좌표결과단지':len(map_df),'지도없는기존교통정보행':int((~old.기본정보코드.isin(map_df.기본정보코드)).sum()),
             '표본단지제한':max_complexes,'표본모드_안내':'표본 모드에서는 신규 검수 대상만 출력하며 기존 행 전체를 포함하지 않음' if max_complexes is not None else '전체 대상 모드',
             '검수반경m':radius_m,'반경방식':'출구 직선거리 후보 검색 후 카카오 도보시간 600초 이내 출구 중 최단 거리 선택','소요시간산식':'카카오초_올림',
             '직선거리_출구후보수':exit_candidate_limit,
             '도보시간기준':'카카오응답_600초이내',
             '신규후보_SHA256':hashlib.sha256((output/'신규_교통정보_후보.csv').read_bytes()).hexdigest(),
             '유의사항':['노선·역 연결은 원천 역명 구성에 기반한 후보','이동수단 1 의미와 소요시간 공식은 운영 기준 미확정',
                       '출구 후보 수 제한 시 전체 출구의 최단 도보거리 보장 불가' if exit_candidate_limit is not None else '확보된 후보 출구 전수 비교',
                       '0 출구는 새로 만들지 않음','기존 DB 직접 쓰기 없음']}
    (output/'실행요약.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2),encoding='utf-8')
    return summary

def audit_candidates(map_df, api_key, out_dir, *, station_file=STATIONS, exit_file=EXITS,
                     sample_size=3, request_limit=20, radius_m=1000, pause=.05):
    """상위 N개로 완료된 단지역 일부를 재현 가능한 무작위로 뽑아 확보된 출구를 전수 조회한다."""
    if isinstance(sample_size,bool) or not isinstance(sample_size,int) or sample_size<0 or request_limit<0:
        raise ValueError('전수 표본 수 또는 호출 한도가 유효하지 않습니다.')
    out=Path(out_dir); audit_path=out/'교통정보_검수.csv'
    if not audit_path.is_file():raise FileNotFoundError('먼저 교통정보를 산출해야 합니다: '+str(audit_path))
    columns=['기본정보코드','노선번호','역번호','역명','상위후보_선택출구','상위후보_도보거리m','미조회출구수',
             '전수대조판정','전수최단출구','전수최단거리m','추가거리m','반경내여부_동일','실패']
    try:audit=pd.read_csv(audit_path,dtype=str,keep_default_na=False,encoding='utf-8-sig')
    except pd.errors.EmptyDataError:audit=pd.DataFrame()
    if audit.empty or ('판정' in audit and not audit.판정.isin(['신규 산출 후보','도보거리 기준 반경 초과']).any()):
        pd.DataFrame(columns=columns).to_csv(out/'교통정보_전수표본대조.csv',index=False,encoding='utf-8-sig')
        return {'표본대상':0,'전수일치':0,'전수불일치':0,'전수미완료':0,'추가_API호출':0}
    fields=['기본정보코드','노선번호','역번호','판정','미조회출구수','선택출구','도보거리m']
    if any(c not in audit for c in fields):raise ValueError('현재 코드로 생성한 교통 검수자료가 필요합니다.')
    audit['미조회출구수']=pd.to_numeric(audit.미조회출구수,errors='coerce').fillna(0)
    pool=audit[audit.미조회출구수.gt(0)&audit.판정.isin(['신규 산출 후보','도보거리 기준 반경 초과'])&audit.선택출구.ne('')].copy()
    sample=pool.sample(n=min(sample_size,len(pool)),random_state=261202).copy()
    maps=map_df.copy().fillna('');maps=maps[maps.물건분류코드.eq('D')]
    if maps.duplicated('기본정보코드').any():raise ValueError('지도 결과 코드 중복')
    maps=maps.set_index('기본정보코드'); exits,_,_,_=build_station_candidates(station_file,exit_file)
    con=sqlite3.connect(out/'카카오_도보경로_캐시.sqlite');con.execute('create table if not exists routes (id text primary key,m real,s real,fetched_at text)')
    budget={'used':0,'limit':int(request_limit)};rows=[];session=requests.Session()
    try:
        for _,r in sample.iterrows():
            row={'기본정보코드':r.기본정보코드,'노선번호':r.노선번호,'역번호':r.역번호,'역명':r.get('역명',''),
                 '상위후보_선택출구':r.선택출구,'상위후보_도보거리m':r.도보거리m,'미조회출구수':int(r.미조회출구수)}
            if r.기본정보코드 not in maps.index:
                row['전수대조판정']='단지좌표 누락';rows.append(row);continue
            try:bx=float(maps.loc[r.기본정보코드,'구글좌표X']);by=float(maps.loc[r.기본정보코드,'구글좌표Y'])
            except (TypeError,ValueError):row['전수대조판정']='단지좌표 오류';rows.append(row);continue
            group=exits[exits.LINE.eq(r.노선번호)&exits.STATION.eq(r.역번호)]
            if group.empty:row['전수대조판정']='역·출구 연결 누락';rows.append(row);continue
            paths=[];failed=[]
            for _,x in group.iterrows():
                m,sec,status=_route(con,session,api_key,float(x.X좌표),float(x.Y좌표),bx,by,budget,pause)
                if m is None:failed.append(str(x.출구)+':'+status)
                else:paths.append((m,sec,str(x.출구)))
            if failed:
                row.update({'전수대조판정':'전수조회 미완료','실패':'; '.join(failed)});rows.append(row);continue
            distance,seconds,exit_no=min(paths,key=lambda x:(x[0],x[1],x[2]))
            row.update({'전수대조판정':'일치' if exit_no==str(r.선택출구) else '불일치',
                        '전수최단출구':exit_no,'전수최단거리m':distance,
                        '추가거리m':round(float(r.도보거리m)-distance,2),
                        '반경내여부_동일':(distance<=radius_m)==(float(r.도보거리m)<=radius_m)})
            rows.append(row)
    finally:con.close();session.close()
    result=pd.DataFrame(rows).reindex(columns=columns);result.to_csv(out/'교통정보_전수표본대조.csv',index=False,encoding='utf-8-sig')
    return {'표본대상':len(sample),'전수일치':int(result.전수대조판정.eq('일치').sum()),
            '전수불일치':int(result.전수대조판정.eq('불일치').sum()),
            '전수미완료':int((~result.전수대조판정.isin(['일치','불일치'])).sum()),'추가_API호출':budget['used']}
