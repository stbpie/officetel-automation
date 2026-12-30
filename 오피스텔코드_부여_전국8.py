"""회사 DB의 기존 코드를 보존하고 신규 코드를 로컬 발급대장에 기록한다.

이 발급대장은 회사 DB의 공식 발급기가 아니다. 외부 동시 발급 시 충돌할 수 있으므로
DB 반영 직전 회사 발급기와의 통합·중복 검증이 반드시 필요하다.
"""
from pathlib import Path
import json, re, sqlite3, unicodedata, hashlib
from datetime import datetime, date
from decimal import Decimal, InvalidOperation
from contextlib import closing
from collections import Counter
from zoneinfo import ZoneInfo
import numpy as np
import pandas as pd
import pymysql

ROOT = Path(__file__).resolve().parent
ADDRESS_FILE = ROOT / 'result/전국6/주소원천_20261118/주소정보.csv'
REGISTRY = ROOT / 'result/오피스텔코드_발급관리.sqlite3'
HISTORY_FILE = Path.home() / 'Downloads' / 'moduintra.`p_otel_이력`.csv'
MAP_FILE = Path.home() / 'Downloads' / 'moduwww.지도_기본정보좌표.csv'
SURVEY_FILE = ROOT / 'moduintra.기본정보_시세조사구분.csv'
KEYS = ['관리_건축물대장_pk', '대장_종류_코드_명']
COMPANY_COMPARE_COLUMNS=['오피스텔코드','오피스텔명','도시','구시군','구','읍면동','주소상세','번지','관련지번','사용승인일자','총세대수']
CHANGEOVER = date(2015, 8, 1)

def clean(v):
    if v is None or pd.isna(v): return ''
    s = unicodedata.normalize('NFKC', str(v)).strip()
    return '' if s.lower() in ('nan','none','null','nat','<na>') else s

def company_fingerprint(frame):
    data=frame[COMPANY_COMPARE_COLUMNS].copy()
    for col in COMPANY_COMPARE_COLUMNS:data[col]=data[col].map(clean)
    data=data.sort_values(COMPANY_COMPARE_COLUMNS,kind='stable')
    return hashlib.sha256(data.to_json(orient='values',force_ascii=False).encode('utf-8')).hexdigest()

def compact(v): return re.sub(r'\s+', '', clean(v))
def lot(v):
    m = re.fullmatch(r'(산)?(\d+)(?:-(\d+))?', compact(v).replace('번지',''))
    if not m: return ''
    return ('산' if m.group(1) else '') + str(int(m.group(2))) + ('-'+str(int(m.group(3))) if m.group(3) and int(m.group(3)) else '')

def related_lots(value):
    """목록으로 명확히 쓰인 지번만 사용하고 블록명·자유문자는 제외한다."""
    value=clean(value)
    if not value:return set()
    # '등' 앞에 명시된 지번만 긍정 근거로 사용한다. 생략된 지번은 알 수 없다.
    value=re.sub(r'\s*등\s*$','',value).strip().rstrip(',').strip()
    if not value:return set()
    wrapped=re.fullmatch(r'\s*(?:외\s*\d+\s*필지\s*)?\(([^()]*)\)\s*',value)
    if wrapped:value=wrapped.group(1)
    parts=re.split(r'\s*[,;/]\s*',value)
    if not all(re.fullmatch(r'(?:산)?\s*\d+(?:\s*-\s*\d+)?(?:번지)?',v.strip()) for v in parts):return set()
    return {x for x in (lot(v) for v in parts) if x not in ('','0')}
def name(v): return re.sub(r'[\s\-_.·()（）]+','',clean(v)).casefold()
def city(v):
    s=compact(v)
    return s.replace('강원특별자치도','강원도').replace('전북특별자치도','전라북도')

def parse_approval_date(value):
    text=clean(value)
    if re.fullmatch(r'\d{4}[-./]\d{2}(?:[-./]\d{2})?', text):
        text=re.sub(r'[-./]', '', text)
    if not re.fullmatch(r'(?:\d{6}|\d{8})', text): return ''
    try:
        datetime.strptime(text, '%Y%m' if len(text)==6 else '%Y%m%d')
    except ValueError:
        return ''
    return text

def approval_date_comparison(calculated, company):
    """사용승인일은 연월까지 비교하며 2개월을 포함한다."""
    a,b=parse_approval_date(calculated),parse_approval_date(company)
    if not a or not b: return '결측·형식오류로 연월 비교불가'
    ma=int(a[:4])*12+int(a[4:6]);mb=int(b[:4])*12+int(b[4:6])
    return '2개월 이내' if abs(ma-mb)<=2 else '2개월 초과'

def household_comparison(calculated, company):
    """DB 총세대수를 분모로 10% 경계를 Decimal로 정확히 판정한다."""
    def parse(value):
        try:
            x=Decimal(clean(value).replace(',',''))
            return x if x.is_finite() and x>0 else None
        except (InvalidOperation,ValueError): return None
    a,b=parse(calculated),parse(company)
    if a is None or b is None: return '결측·0·형식오류로 비교불가'
    return '10% 이내' if abs(a-b)<=b*Decimal('0.1') else '10% 초과'

def original_lot(bun, ji, land_kind):
    """표제부 본번·부번에서 지번 생성. 0번지와 블록 미확정은 유효 지번이 아니다."""
    b,j,k=clean(bun),clean(ji),clean(land_kind)
    if not b.isdigit() or int(b)==0 or not j.isdigit() or k not in ('0','1'):
        return ''
    return ('산' if k=='1' else '')+str(int(b))+('-'+str(int(j)) if int(j) else '')

def load_original_lots(folder, basic):
    """이번 실행에서 사용한 대장 원천을 PK·대장종류로 연결한다."""
    import pyarrow.parquet as pq
    folder=Path(folder); manifest=folder/'진행현황.json'
    if not manifest.is_file(): raise FileNotFoundError('원천 지번 대조에 필요한 진행현황 파일 없음: '+str(manifest))
    manifests=json.loads(manifest.read_text(encoding='utf-8'))
    cols=['관리_건축물대장_PK','번','지','대지_구분_코드','도로명_대지_위치']; chunks=[]; parents=[]
    for record in manifests:
        root=Path(record['대장원천경로'])
        for stem,kind in (('pyo','표제부'),('chongpyo','총괄표제부')):
            ids=basic.loc[basic['대장_종류_코드_명'].map(clean).eq(kind),'관리_건축물대장_pk'].map(clean).unique().tolist()
            if not ids: continue
            path=root/(stem+'.parquet')
            if not path.is_file():raise FileNotFoundError('원천 지번 대조 파일 없음: '+str(path))
            schema=set(pq.read_schema(path).names)
            readcols=cols+(['동_명칭'] if '동_명칭' in schema else [])
            t=pq.read_table(path,columns=readcols,filters=[('관리_건축물대장_PK','in',ids)]).to_pandas().fillna('')
            if '동_명칭' not in t.columns:t['동_명칭']=''
            if len(t):
                t=t.rename(columns={'관리_건축물대장_PK':'관리_건축물대장_pk'})
                t['대장_종류_코드_명']=kind;chunks.append(t)
        source=root/'kibone.parquet'
        if not source.is_file():raise FileNotFoundError('동별 판정용 기본개요 없음: '+str(source))
        allids=basic['관리_건축물대장_pk'].map(clean).unique().tolist()
        parent=pq.read_table(source,columns=['관리_건축물대장_PK','관리_상위_건축물대장_PK','대장_종류_코드_명'],filters=[('관리_건축물대장_PK','in',allids)]).to_pandas().fillna('')
        if len(parent):parents.append(parent.rename(columns={'관리_건축물대장_PK':'관리_건축물대장_pk'}))
    if not chunks: raise ValueError('건축물대장 원천 지번을 연결하지 못했습니다')
    raw=pd.concat(chunks,ignore_index=True)
    for k in KEYS:raw[k]=raw[k].map(clean)
    if raw.duplicated(KEYS).any():raise ValueError('대장 원천 PK 중복')
    raw['원천지번']=[original_lot(*v) for v in raw[['번','지','대지_구분_코드']].itertuples(index=False,name=None)]
    check=basic[KEYS].copy()
    for k in KEYS:check[k]=check[k].map(clean)
    joined=check.merge(raw[KEYS+['원천지번']],on=KEYS,how='left',validate='one_to_one',indicator=True)
    if not joined['_merge'].eq('both').all():raise ValueError('일부 단지의 대장 원천을 찾지 못해 코드 판정을 중단합니다')
    if not parents:raise ValueError('동별 판정용 기본개요를 연결하지 못했습니다')
    p=pd.concat(parents,ignore_index=True)
    for k in KEYS:p[k]=p[k].map(clean)
    if p.duplicated(KEYS).any():raise ValueError('동별 판정용 기본개요 PK 중복')
    raw=raw.merge(p[KEYS+['관리_상위_건축물대장_PK']],on=KEYS,how='left',validate='one_to_one',indicator=True)
    if not raw['_merge'].eq('both').all():raise ValueError('동별 판정용 기본개요 원천 누락')
    return raw[KEYS+['원천지번','동_명칭','도로명_대지_위치','관리_상위_건축물대장_PK']]

def load_reserved_sources(history_file=HISTORY_FILE, map_file=MAP_FILE):
    """회사 이력과 지도 CSV를 필수 입력으로 취급한다. 없는 경우 안전하게 중단한다."""
    for p in (Path(history_file),Path(map_file)):
        if not p.is_file():raise FileNotFoundError('과거 단지·코드 검수 필수 파일 없음: '+str(p))
    history=pd.read_csv(history_file,encoding='utf-8-sig',dtype=str,keep_default_na=False,
        usecols=['오피스텔코드','오피스텔명','도시','구시군','읍면동','번지'])
    mapdf=pd.read_csv(map_file,encoding='utf-8-sig',dtype=str,keep_default_na=False,
        usecols=['물건분류코드','기본정보코드'])
    history['오피스텔코드']=history['오피스텔코드'].map(clean)
    hcodes=set(history.loc[history['오피스텔코드'].str.fullmatch(r'G\d{14}'),'오피스텔코드'])
    # G로 시작하는 코드는 지도 내 상품분류가 잘못된 경우까지 선점 처리한다.
    mcodes=set(mapdf['기본정보코드'].map(clean))
    mcodes={x for x in mcodes if re.fullmatch(r'G\d{14}',x)}
    if not hcodes or not mcodes:raise ValueError('이력 또는 지도에 유효한 오피스텔코드가 없어 검수를 중단합니다')
    return history,hcodes,mcodes

def history_candidates(basic, history, current_codes):
    """현재 DB에서 빠진 모든 이력의 주소 또는 도시·정규화 명칭이 겹치면 보류 후보."""
    history=history[~history['오피스텔코드'].isin(current_codes)].copy()
    history=history[history['오피스텔코드'].str.fullmatch(r'G\d{14}')].copy()
    index_address={};index_name={}
    for r in history.to_dict('records'):
        c=city(r['도시']);dong=compact(r['읍면동']);number=lot(r['번지']);nm=name(r['오피스텔명'])
        value=(r['오피스텔코드'],clean(r['오피스텔명']))
        if c and dong and number:index_address.setdefault((c,dong,number),set()).add(value)
        if c and len(nm)>=4:index_name.setdefault((c,nm),set()).add(value)
    result=[]
    for r in basic.to_dict('records'):
        c=city(r['도시']);dong=compact(r['읍면동']);number=lot(r['번지']);nm=name(r['오피스텔명'])
        addr=index_address.get((c,dong,number),set()) if c and dong and number else set()
        named=index_name.get((c,nm),set()) if c and len(nm)>=4 else set()
        candidates=sorted(addr|named)
        result.append((' | '.join(sorted({x[0] for x in candidates})),
                       ' | '.join(sorted({x[1] for x in candidates if x[1]})),
                       ' / '.join(x for x,v in [('도시·읍면동·번지',addr),('도시·명칭',named)] if v)))
    return result

def _select_middle(issued_date, postcode6, address6):
    """코드 발급일로 선택한다. 건축물의 사용승인일·입주일과 혼동하지 않는다."""
    if not isinstance(issued_date, date):
        raise TypeError('코드 발급 기준일은 date여야 합니다')
    if issued_date < CHANGEOVER:
        return clean(postcode6), '6자리 우편번호'
    return clean(address6), '회사 주소코드 6~11번째 자리'

def load_company():
    # 기존 인천6의 연결 설정을 재사용하며, 회사 테이블만 읽는다.
    n=json.loads((ROOT/'오피스텔대체최종_인천6.ipynb').read_text(encoding='utf8'))
    s=''.join(n['cells'][3]['source']); s=s[s.index('def read_mysql_table'):s.index('def filter_incheon_building_df')]
    args={}
    for k in ('host','port','user','password','database','charset'):
        m=re.search(r'\b'+k+r'\s*=\s*(?:"([^"]*)"|\'(.*?)\'|(\d+))',s)
        if m: args[k]=next(x for x in m.groups() if x is not None)
    if 'port' in args: args['port']=int(args['port'])
    cols=COMPANY_COMPARE_COLUMNS
    with pymysql.connect(**args,connect_timeout=10,read_timeout=60,autocommit=False) as con:
        with con.cursor() as cur:
            cur.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
            cur.execute('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
            cur.execute('SELECT '+','.join('`'+c+'`' for c in cols)+' FROM `moduintra`.`p_otel`')
            df=pd.DataFrame(cur.fetchall(),columns=cols)
        con.rollback()
    return df

def apply_codes(basic, flats, registry=REGISTRY, address_file=ADDRESS_FILE,
                history_file=HISTORY_FILE, map_file=MAP_FILE, survey_file=SURVEY_FILE, original_lots=None):
    b=basic.copy().reset_index(drop=True); f=flats.copy().reset_index(drop=True)
    if '오피스텔코드' not in b.columns or '오피스텔코드' not in f.columns:
        raise ValueError('기본정보와 평형정보에 오피스텔코드 칼럼이 모두 필요합니다')
    if not {'사용승인일자','총세대수'}.issubset(b.columns):
        raise ValueError('사용승인일자와 총세대수 대조를 위한 기본정보 칼럼이 필요합니다')
    for frame in (b,f):
        for c in KEYS: frame[c]=frame[c].map(clean)
    if b[KEYS].eq('').any(axis=None) or b.duplicated(KEYS).any(): raise ValueError('단지 원천키 누락 또는 중복')
    check_original=original_lots is not None
    if check_original:
        src=original_lots[KEYS+['원천지번']].copy()
        for c in KEYS:src[c]=src[c].map(clean)
        if src.duplicated(KEYS).any():raise ValueError('원천 지번 단지키 중복')
        b=b.merge(src,on=KEYS,how='left',validate='one_to_one',indicator='_원천연결')
        if not b['_원천연결'].eq('both').all():raise ValueError('원천 지번 대조자료 누락')
        b=b.drop(columns='_원천연결');b['원천지번']=b['원천지번'].map(lot).replace('0','')
    else:b['원천지번']=''
    db=load_company().reset_index(drop=True)
    company_snapshot_sha=company_fingerprint(db)
    db['오피스텔코드']=db['오피스텔코드'].map(clean)
    if db['오피스텔코드'].eq('').any() or db['오피스텔코드'].duplicated().any(): raise ValueError('회사 DB 코드 누락·중복')
    history,history_codes,map_codes=load_reserved_sources(history_file,map_file)
    if not Path(survey_file).is_file():
        raise FileNotFoundError('시세조사구분 코드 검수 필수 파일 없음: '+str(survey_file))
    survey=pd.read_csv(survey_file,encoding='utf-8-sig',dtype=str,keep_default_na=False,
                       usecols=['기본정보코드','공통코드_물건분류'])
    survey_codes=set(survey.loc[survey['공통코드_물건분류'].map(clean).eq('D'),'기본정보코드'].map(clean))
    survey_codes={x for x in survey_codes if re.fullmatch(r'G\d{14}',x)}
    if not survey_codes: raise ValueError('시세조사구분에 유효한 오피스텔코드가 없어 검수를 중단합니다')
    historical=history_candidates(b,history,set(db['오피스텔코드']))
    b['이력후보코드']=[x[0] for x in historical]
    b['이력후보명']=[x[1] for x in historical]
    b['이력대조조건']=[x[2] for x in historical]
    for d in (b,db):
        for c in ['도시','구시군','구','읍면동']: d['_'+c]=d[c].map(compact)
        d['_번지']=d['번지'].map(lot); d['_이름']=d['오피스텔명'].map(name)
    if check_original:
        tmp=db.copy();tmp['_도시원천']=tmp['도시'].map(city)
        grouped=tmp[tmp['_번지'].ne('') & tmp['_번지'].ne('0')].groupby(['_도시원천','_읍면동','_번지'],dropna=False)
        candidates={key:(tuple(sorted(set(g['오피스텔코드'].map(clean)))),tuple(sorted(set(g['오피스텔명'].map(clean))))) for key,g in grouped}
        cands=[candidates.get((city(c),compact(d),s),((),())) if city(c) and compact(d) and s else ((),()) for c,d,s in zip(b['도시'],b['읍면동'],b['원천지번'])]
        b['원천DB후보코드']=[' | '.join(x[0]) for x in cands]
        b['원천DB후보명']=[' | '.join(x[1]) for x in cands]
    else:b['원천DB후보코드']='';b['원천DB후보명']=''
    if check_original:
        if not {'관련지번','주소상세'}.issubset(b.columns):raise ValueError('관련지번 대조를 위한 산출 기본정보 칼럼 누락')
        related_index={}
        for d in db.to_dict('records'):
            region=(city(d['도시']),compact(d['읍면동']))
            main=lot(d['번지']);related=related_lots(d['관련지번'])
            for number in related | ({main} if main not in ('','0') else set()):
                if all(region):related_index.setdefault((*region,number),[]).append((d,number in related))
        related_codes=[];related_names=[];related_conflicts=[]
        for r in b.to_dict('records'):
            main={lot(r['번지']),clean(r['원천지번'])}-{'','0'};related=related_lots(r['관련지번']);found={}
            for number in main | related:
                for d,is_related in related_index.get((city(r['도시']),compact(r['읍면동']),number),[]):
                    if number not in related and not is_related:continue
                    left,right=compact(r['주소상세']),compact(d['주소상세'])
                    conflict=bool(left and right and left!=right)
                    code=clean(d['오피스텔코드']);found[code]=(clean(d['오피스텔명']),found.get(code,('',False))[1] or conflict)
            related_codes.append(' | '.join(sorted(found)))
            related_names.append(' | '.join(found[x][0] for x in sorted(found)))
            related_conflicts.append(any(x[1] for x in found.values()))
        b['관련DB후보코드']=related_codes;b['관련DB후보명']=related_names;b['관련상세주소충돌']=related_conflicts
    else:b['관련DB후보코드']='';b['관련DB후보명']='';b['관련상세주소충돌']=False
    b['_id']=np.arange(len(b)); db['_id_db']=np.arange(len(db))
    matches=[]; used_b=set();used_d=set()
    def stage(label,cols,need_name=False):
        left=b[b['_번지'].ne('') & (b['_이름'].ne('') if need_name else True)][cols+['_id']]
        right=db[db['_번지'].ne('') & (db['_이름'].ne('') if need_name else True)][cols+['_id_db']]
        lc=left.groupby(cols,dropna=False).size();rc=right.groupby(cols,dropna=False).size()
        ix=lc[lc.eq(1)].index.intersection(rc[rc.eq(1)].index)
        if len(ix)==0: return
        unique=lc.loc[ix].reset_index()[cols]
        pairs=unique.merge(left,on=cols).merge(right,on=cols)
        pairs=pairs[~pairs['_id'].isin(used_b)&~pairs['_id_db'].isin(used_d)].copy()
        pairs['연결기준']=label;used_b.update(pairs['_id']);used_d.update(pairs['_id_db']);matches.append(pairs[['_id','_id_db','연결기준']])
    stage('전체주소',['_도시','_구시군','_구','_읍면동','_번지'])
    stage('구 제외 주소',['_도시','_구시군','_읍면동','_번지'])
    # 주소가 중복되면 이름으로 임의 선택하지 않고 검수 대상으로 남긴다.
    pairs=pd.concat(matches,ignore_index=True) if matches else pd.DataFrame(columns=['_id','_id_db','연결기준'])
    pair_codes=pairs.merge(db[['_id_db','오피스텔코드','오피스텔명','사용승인일자','총세대수']],on='_id_db',validate='one_to_one')
    b=b.merge(pair_codes[['_id','오피스텔코드','오피스텔명','사용승인일자','총세대수','연결기준']].rename(columns={'오피스텔코드':'_DB코드','오피스텔명':'_DB오피스텔명','사용승인일자':'_DB사용승인일','총세대수':'_DB총세대수'}),on='_id',how='left',validate='one_to_one')
    b['사용승인일_비교']=[approval_date_comparison(a,d) if clean(c) else 'DB 연결 후보 없음'
                         for a,d,c in zip(b['사용승인일자'],b['_DB사용승인일'],b['_DB코드'])]
    b['총세대수_비교']=[household_comparison(a,d) if clean(c) else 'DB 연결 후보 없음'
                       for a,d,c in zip(b['총세대수'],b['_DB총세대수'],b['_DB코드'])]
    source_candidate_counts=Counter(code for value in b['원천DB후보코드'] for code in clean(value).split(' | ') if code)
    related_candidate_counts=Counter(code for value in b['관련DB후보코드'] for code in clean(value).split(' | ') if code)
    address_claimed_codes={clean(v) for v in b['_DB코드'] if clean(v)}
    db_lookup=db.set_index('오피스텔코드',drop=False).to_dict('index')
    # 연결 불확실·구명 변경 후보를 신규로 취급하지 않는다.
    existing=set(zip(db['_도시'],db['_읍면동'],db['_번지']))
    b['_주소DB후보']=[bool(x and (c,d,x) in existing) for c,d,x in zip(b['_도시'],b['_읍면동'],b['_번지'])]
    addr=pd.read_csv(address_file,dtype=str,encoding='utf-8-sig').fillna('')
    mapping={'도시':'도시','구시군':'구시군','구':'구','읍면동':'법정동','행정동':'행정동','주소상세':'상세리'}
    ks=[]
    for left,right in mapping.items():
        key='_addr_'+left;ks.append(key);b[key]=b[left].map(compact);addr[key]=addr[right].map(compact)
    addr['_full']=addr['주소코드'].map(clean)
    addr['_address6']=addr['_full'].where(addr['_full'].str.fullmatch(r'\d{20}'),'').str[5:11]
    addr['_postcode6']=addr['우편번호'].map(compact).str.replace('-','',regex=False)
    addr.loc[~addr['_postcode6'].str.fullmatch(r'\d{6}') | addr['_postcode6'].eq('000000'),'_postcode6']=''
    for col in ('_address6','_postcode6'):
        g=addr[addr[col].ne('')].groupby(ks,dropna=False)[col].agg(lambda x: sorted(set(x))).reset_index()
        g[col]=g[col].map(lambda x:x[0] if len(x)==1 else '')
        b=b.merge(g,on=ks,how='left',validate='many_to_one');b[col]=b[col].fillna('')
    issue_date=datetime.now(ZoneInfo('Asia/Seoul')).date()
    middle=[_select_middle(issue_date,p,a) for p,a in zip(b['_postcode6'],b['_address6'])]
    b['_middle']=[x[0] for x in middle]
    b['_middle_source']=[x[1] for x in middle]
    for c in ['지역대분류','지역중분류']:b['_'+c]=b[c].map(compact)
    b['_prefix']='G'+b['_지역대분류']+b['_지역중분류']+b['_middle']
    b['오피스텔코드']='';b['코드판정']='';b['코드사유']='';b['신규발급_기준일']='';b['신규발급_중간6자리출처']=''
    registry=Path(registry);registry.parent.mkdir(parents=True,exist_ok=True)
    with closing(sqlite3.connect(str(registry),timeout=60,isolation_level=None)) as con:
        con.execute('CREATE TABLE IF NOT EXISTS issued (pk TEXT NOT NULL, kind TEXT NOT NULL, code TEXT NOT NULL UNIQUE, issued_at TEXT NOT NULL, PRIMARY KEY (pk,kind))')
        con.execute('CREATE TABLE IF NOT EXISTS issued_replacements (pk TEXT NOT NULL, kind TEXT NOT NULL, old_code TEXT NOT NULL, new_code TEXT NOT NULL, replaced_at TEXT NOT NULL, reason TEXT NOT NULL)')
        con.execute('BEGIN IMMEDIATE')
        try:
            prior={(x[0],x[1]):x[2] for x in con.execute('SELECT pk,kind,code FROM issued')}
            db_codes=set(db['오피스텔코드'])
            retired_codes={x[0] for x in con.execute('SELECT old_code FROM issued_replacements')}
            occupied=db_codes | history_codes | map_codes | survey_codes | set(prior.values()) | retired_codes
            maxima={}
            for code in occupied:
                if re.fullmatch(r'G\d{14}',code): maxima[code[:11]]=max(maxima.get(code[:11],0),int(code[11:]))
            for i,row in b.iterrows():
                k=tuple(row[c] for c in KEYS); old=prior.get(k,''); dc=clean(row['_DB코드'])
                if dc:
                    source_codes=set(clean(row['원천DB후보코드']).split(' | ')) if clean(row['원천DB후보코드']) else set()
                    if check_original and source_codes and source_codes!={dc}:
                        b.at[i,'코드판정']='보류';b.at[i,'코드사유']='산출 지번 기존 연결과 대장 원천 지번 DB 후보 상충';continue
                    if row['총세대수_비교']=='결측·0·형식오류로 비교불가':
                        b.at[i,'코드판정']='보류';b.at[i,'코드사유']='기존 DB 주소 후보와 총세대수 비교불가';continue
                    if row['총세대수_비교']=='10% 초과' and row['사용승인일_비교']!='2개월 이내':
                        b.at[i,'코드판정']='보류';b.at[i,'코드사유']='총세대수 10% 초과 및 사용승인연월 2개월 초과 또는 비교불가';continue
                    if old and old!=dc: b.at[i,'코드판정']='보류';b.at[i,'코드사유']='기존 발급코드와 DB코드 충돌';continue
                    b.at[i,'오피스텔코드']=dc;b.at[i,'코드판정']='회사 DB 기존코드';continue
                if row['이력후보코드']:
                    b.at[i,'코드판정']='보류';b.at[i,'코드사유']='현재 DB에 없는 과거 단지 이력 후보';continue
                if check_original and clean(row['원천DB후보코드']):
                    source_codes=clean(row['원천DB후보코드']).split(' | ')
                    if len(source_codes)!=1:
                        b.at[i,'코드판정']='보류';b.at[i,'코드사유']='대장 원천 지번 DB 후보 복수';continue
                    candidate=source_codes[0]
                    if source_candidate_counts[candidate]!=1 or candidate in address_claimed_codes:
                        b.at[i,'코드판정']='보류';b.at[i,'코드사유']='대장 원천 지번 DB 후보 일대일 연결 불가';continue
                    target=db_lookup[candidate]
                    household=household_comparison(row['총세대수'],target['총세대수'])
                    approval=approval_date_comparison(row['사용승인일자'],target['사용승인일자'])
                    if household!='10% 이내' and not (household=='10% 초과' and approval=='2개월 이내'):
                        b.at[i,'코드판정']='보류';b.at[i,'코드사유']='대장 원천 지번 후보 세대수·사용승인연월 기준 미충족';continue
                    # 다른 원천 단지의 기발급 코드라면 중복 사용하지 않는다.
                    if any(code==candidate and key!=k for key,code in prior.items()):
                        b.at[i,'코드판정']='보류';b.at[i,'코드사유']='대장 원천 지번 DB 코드가 다른 단지에 기발급';continue
                    if old and old!=candidate:
                        replaced_at=datetime.now(ZoneInfo('Asia/Seoul')).isoformat(timespec='seconds')
                        con.execute('INSERT INTO issued_replacements VALUES (?,?,?,?,?,?)',
                                    (*k,old,candidate,replaced_at,'대장 원천 지번으로 회사 DB 기존 단지에 연결'))
                        con.execute('DELETE FROM issued WHERE pk=? AND kind=?',k)
                        prior.pop(k,None)
                        b.at[i,'코드사유']='기발급 코드 보존·사용중지 후 기존 DB 코드 연결: '+old
                    b.at[i,'오피스텔코드']=candidate;b.at[i,'코드판정']='회사 DB 기존코드'
                    b.at[i,'연결기준']='대장 원천 지번'
                    b.at[i,'_DB코드']=candidate;b.at[i,'_DB오피스텔명']=target['오피스텔명']
                    b.at[i,'_DB총세대수']=target['총세대수'];b.at[i,'_DB사용승인일']=target['사용승인일자']
                    b.at[i,'총세대수_비교']=household;b.at[i,'사용승인일_비교']=approval
                    address_claimed_codes.add(candidate)
                    continue
                if check_original and clean(row['관련DB후보코드']):
                    related_codes=clean(row['관련DB후보코드']).split(' | ')
                    if len(related_codes)!=1:
                        b.at[i,'코드판정']='보류';b.at[i,'코드사유']='관련지번 DB 후보 복수';continue
                    candidate=related_codes[0];target=db_lookup[candidate]
                    household=household_comparison(row['총세대수'],target['총세대수'])
                    approval=approval_date_comparison(row['사용승인일자'],target['사용승인일자'])
                    if (related_candidate_counts[candidate]!=1 or candidate in address_claimed_codes or row['관련상세주소충돌']
                        or name(row['오피스텔명'])!=name(target['오피스텔명'])
                        or not (household=='10% 이내' or (household=='10% 초과' and approval=='2개월 이내'))
                        or any(code==candidate and key!=k for key,code in prior.items())):
                        b.at[i,'코드판정']='보류';b.at[i,'코드사유']='관련지번 DB 후보 단지일치·일대일 추가확인';continue
                    if old and old!=candidate:
                        replaced_at=datetime.now(ZoneInfo('Asia/Seoul')).isoformat(timespec='seconds')
                        con.execute('INSERT INTO issued_replacements VALUES (?,?,?,?,?,?)',
                                    (*k,old,candidate,replaced_at,'관련지번으로 회사 DB 기존 단지에 연결'))
                        con.execute('DELETE FROM issued WHERE pk=? AND kind=?',k);prior.pop(k,None)
                        b.at[i,'코드사유']='기발급 코드 보존·사용중지 후 관련지번 DB 코드 연결: '+old
                    b.at[i,'오피스텔코드']=candidate;b.at[i,'코드판정']='회사 DB 기존코드'
                    b.at[i,'연결기준']='관련지번'
                    b.at[i,'_DB코드']=candidate;b.at[i,'_DB오피스텔명']=target['오피스텔명']
                    b.at[i,'_DB총세대수']=target['총세대수'];b.at[i,'_DB사용승인일']=target['사용승인일자']
                    b.at[i,'총세대수_비교']=household;b.at[i,'사용승인일_비교']=approval
                    address_claimed_codes.add(candidate)
                    continue
                if check_original and not clean(row['원천지번']) and lot(row['번지']) in ('','0'):
                    b.at[i,'코드판정']='보류';b.at[i,'코드사유']='산출·대장 원천 모두 유효 지번 불명';continue
                replacement_reason = ''
                if old:
                    if old in db_codes | history_codes | map_codes:
                        replacement_reason = '현재 DB·과거 이력·기존 지도 코드와 충돌'
                    elif old in survey_codes:
                        replacement_reason = '시세조사구분 사용 이력과 충돌'
                    else:
                        b.at[i,'오피스텔코드']=old;b.at[i,'코드판정']='기발급 코드 재사용';continue
                    # 충돌 코드는 점유 상태로 유지하고, 주소 검증을 통과한 단지만 재발급한다.
                if row['_주소DB후보'] or not row['_번지']:
                    b.at[i,'코드판정']='보류';b.at[i,'코드사유']='기존 DB 후보 다수·주소 불확실';continue
                if not re.fullmatch(r'G\d{10}',row['_prefix']):
                    b.at[i,'코드판정']='보류';b.at[i,'코드사유']='지역분류 또는 '+row['_middle_source']+' 연결 불가';continue
                prefix=row['_prefix']; num=maxima.get(prefix,0)+1
                if num>9999: b.at[i,'코드판정']='보류';b.at[i,'코드사유']='일련번호 한도 초과';continue
                code=prefix+f'{num:04d}'; maxima[prefix]=num;occupied.add(code)
                if old:
                    replaced_at=datetime.now(ZoneInfo('Asia/Seoul')).isoformat(timespec='seconds')
                    con.execute('INSERT INTO issued_replacements VALUES (?,?,?,?,?,?)',
                                (*k,old,code,replaced_at,replacement_reason))
                    con.execute('UPDATE issued SET code=?, issued_at=? WHERE pk=? AND kind=?',
                                (code,replaced_at,*k))
                    b.at[i,'코드사유']='기발급 코드 재발급 ('+replacement_reason+'): '+old
                else:
                    con.execute('INSERT INTO issued VALUES (?,?,?,?)',(*k,code,datetime.now().isoformat(timespec='seconds')))
                b.at[i,'오피스텔코드']=code;b.at[i,'코드판정']='신규 발급'
                b.at[i,'신규발급_기준일']=issue_date.isoformat();b.at[i,'신규발급_중간6자리출처']=row['_middle_source']
            coded=b.loc[b['오피스텔코드'].ne(''),'오피스텔코드']
            if coded.duplicated().any():raise ValueError('산출 단지 코드 중복')
            codes=b[KEYS+['오피스텔코드']]
            f=f.drop(columns=['오피스텔코드'],errors='ignore').merge(codes,on=KEYS,how='left',validate='many_to_one')
            if f['오피스텔코드'].isna().any():raise ValueError('기본정보에 없는 평형 단지키')
            audit=b[KEYS+['오피스텔명','도시','구시군','읍면동','번지','원천지번','원천DB후보코드','원천DB후보명','관련DB후보코드','관련DB후보명','관련상세주소충돌','오피스텔코드','코드판정','코드사유','연결기준','_DB코드','_DB오피스텔명','총세대수','_DB총세대수','총세대수_비교','사용승인일자','_DB사용승인일','사용승인일_비교','이력후보코드','이력후보명','이력대조조건','신규발급_기준일','신규발급_중간6자리출처']].copy()
            audit=audit.rename(columns={'_DB코드':'기존DB_연결후보코드','_DB오피스텔명':'기존DB_연결후보명','총세대수':'총세대수_산출','_DB총세대수':'총세대수_DB','사용승인일자':'사용승인일_산출','_DB사용승인일':'사용승인일_DB'})
            b=b[basic.columns.tolist()].copy(); f=f[flats.columns.tolist()].copy()
            con.commit()
        except Exception:
            con.rollback();raise
    audit.attrs['회사DB_판정시점_지문']=company_snapshot_sha
    return b,f,audit

def apply_to_run(folder, version='전국6', history_file=HISTORY_FILE, map_file=MAP_FILE, verify_original_lots=False, align_db_area_precision=False, standardize_db_structure=False, standardize_db_floor=False, abbreviate_long_lists=False):
    folder=Path(folder)
    if version not in ('전국6','전국7','전국8'):
        raise ValueError('지원하지 않는 전국 결과 버전')
    bp=folder/f'오피스텔_기본정보_{version}.parquet'
    fp=folder/f'오피스텔_평형정보_{version}.parquet'
    basic=pd.read_parquet(bp);flats=pd.read_parquet(fp)
    original=load_original_lots(folder,basic) if verify_original_lots else None
    basic,flats,audit=apply_codes(basic,flats,history_file=history_file,map_file=map_file,original_lots=original)
    company_snapshot_sha=audit.attrs.get('회사DB_판정시점_지문')
    if verify_original_lots:
        import 오피스텔_기존단지_동구분_전국9 as building_groups
        changes=building_groups.classify(basic,audit,original)
        audit['동별DB후보']=''
        if len(changes):
            if changes.duplicated(KEYS).any():raise ValueError('동별 판정의 단지키 중복')
            changes=changes.copy()
            audit=audit.merge(changes,on=KEYS,how='left',validate='one_to_one')
            mask=audit['동별처리'].notna()
            valid_prior=audit['코드판정'].isin(['기발급 코드 재사용','신규 발급']) | (audit['코드판정'].eq('보류') & audit['동별처리'].eq('기존 단지 포함·추가 제외') & audit['코드사유'].eq('관련지번 DB 후보 단지일치·일대일 추가확인'))
            if not valid_prior[mask].all():
                raise ValueError('동별 제외 또는 보류는 기존 신규 후보에만 적용해야 합니다')
            audit.loc[mask,'코드판정']=audit.loc[mask,'동별처리']
            audit.loc[mask,'코드사유']=audit.loc[mask,'동별사유']
            audit.loc[mask,'동별DB후보']=audit.loc[mask,'동별DB후보_y'] if '동별DB후보_y' in audit.columns else audit.loc[mask,'동별DB후보']
            audit.loc[mask,'오피스텔코드']=''
            audit=audit.drop(columns=[c for c in ['동별처리','동별사유','동별DB후보_x','동별DB후보_y'] if c in audit.columns])
            # 변경된 단지의 산출 기본·평형 코드를 비워 기존 DB 코드 중복을 막는다.
            affected=changes[KEYS].copy();affected['_동별변경']=True
            for frame in (basic,flats):
                mark=frame[KEYS].merge(affected,on=KEYS,how='left',validate='many_to_one')['_동별변경'].fillna(False).to_numpy(dtype=bool)
                frame.loc[mark,'오피스텔코드']=''
    structure_audit=None
    if standardize_db_structure:
        import 오피스텔_POTEL_건축구조_표준화_전국9 as building_structure
        basic,structure_audit=building_structure.apply(basic)
    floor_audit=None
    if standardize_db_floor:
        import 오피스텔_POTEL_층표기_표준화_전국9 as floor_notation
        basic,floor_audit=floor_notation.apply(basic,mode='연속층')
    list_audit=None
    if abbreviate_long_lists:
        import 오피스텔_POTEL_초과표기_전국9 as list_notation
        basic,list_audit=list_notation.apply(basic)
    area_precision_audit=None
    if align_db_area_precision:
        import 오피스텔_POTELSUB_DB면적자릿수_전국9 as db_area_precision
        basic=db_area_precision.align_basic(basic)
        flats,area_precision_audit=db_area_precision.align(flats)
    # 코드 미확정 행은 등록 후보 파일에 남기지 않고 기본·평형을 함께 별도 보류한다.
    held_keys=audit.loc[audit['코드판정'].eq('보류'),KEYS]
    excluded_keys=audit.loc[audit['코드판정'].eq('기존 단지 포함·추가 제외'),KEYS]
    basic_hold=basic.merge(held_keys,on=KEYS,how='inner',validate='one_to_one')
    flat_hold=flats.merge(held_keys,on=KEYS,how='inner',validate='many_to_one')
    basic_excluded=basic.merge(excluded_keys,on=KEYS,how='inner',validate='one_to_one')
    flat_excluded=flats.merge(excluded_keys,on=KEYS,how='inner',validate='many_to_one')
    basic_ready=basic.loc[basic['오피스텔코드'].ne('')].copy()
    flat_ready=flats.loc[flats['오피스텔코드'].ne('')].copy()
    if len(basic_ready)+len(basic_hold)+len(basic_excluded)!=len(basic) or len(flat_ready)+len(flat_hold)+len(flat_excluded)!=len(flats):
        raise AssertionError('기본·평형 보류 분리 건수 불일치')
    basic_hold.to_parquet(folder/f'오피스텔_기본정보_보류_{version}.parquet',index=False)
    flat_hold.to_parquet(folder/f'오피스텔_평형정보_보류_{version}.parquet',index=False)
    basic_hold.to_csv(folder/f'오피스텔_기본정보_보류_{version}.csv',encoding='utf-8-sig',index=False)
    flat_hold.to_csv(folder/f'오피스텔_평형정보_보류_{version}.csv',encoding='utf-8-sig',index=False)
    basic_excluded.to_parquet(folder/f'오피스텔_기본정보_기존단지포함_추가제외_{version}.parquet',index=False)
    flat_excluded.to_parquet(folder/f'오피스텔_평형정보_기존단지포함_추가제외_{version}.parquet',index=False)
    basic_excluded.to_csv(folder/f'오피스텔_기본정보_기존단지포함_추가제외_{version}.csv',encoding='utf-8-sig',index=False)
    flat_excluded.to_csv(folder/f'오피스텔_평형정보_기존단지포함_추가제외_{version}.csv',encoding='utf-8-sig',index=False)
    if area_precision_audit is not None:
        area_precision_audit.to_parquet(folder/'P_OTELSUB_DB면적자릿수_검수.parquet',index=False)
        area_precision_audit.to_csv(folder/'P_OTELSUB_DB면적자릿수_검수.csv',encoding='utf-8-sig',index=False)
        print('DB 면적 자릿수 변환:',len(area_precision_audit),'행; 저장된 계약면적으로 재계산할 때 평형 차이:',int(area_precision_audit['평형차이'].sum()),'행 (기존 평형 유지)',flush=True)
    if structure_audit is not None:
        structure_audit.to_csv(folder/'P_OTEL_건축구조_표준화_검수.csv',index=False,encoding='utf-8-sig')
        print('DB 건축구조 표준화:',len(structure_audit),'행; 변경:',int(structure_audit['변경여부'].sum()),'행',flush=True)
    if floor_audit is not None:
        floor_audit.to_csv(folder/'P_OTEL_층표기_표준화_검수.csv',index=False,encoding='utf-8-sig')
        print('DB 층 표기 표준화:',len(floor_audit),'행; 연속층만 묶고 F 제거',flush=True)
    if list_audit is not None:
        list_audit.to_csv(folder/'P_OTEL_초과표기_원문검수.csv',index=False,encoding='utf-8-sig')
        print('DB 초과목록 원문·등표기 검수:',len(list_audit),'행',flush=True)
    # 지역별 원천 산출은 보존하고 전국 통합본에만 코드를 적용한다.
    for df,p in ((basic_ready,bp),(flat_ready,fp)):
        tmp=p.with_suffix('.코드작업중.parquet');df.to_parquet(tmp,index=False);tmp.replace(p)
    audit.to_csv(folder/'오피스텔코드_연결발급_검수.csv',index=False,encoding='utf-8-sig')
    warning=audit[(audit['코드판정']=='회사 DB 기존코드') & (audit['총세대수_비교']=='10% 이내') & (audit['사용승인일_비교']=='2개월 초과')]
    warning.to_csv(folder/'사용승인연월_2개월초과_직접확인목록.csv',index=False,encoding='utf-8-sig')
    if verify_original_lots and align_db_area_precision and standardize_db_structure and standardize_db_floor and abbreviate_long_lists:
        def _file_sha(path):
            digest=hashlib.sha256()
            with Path(path).open('rb') as source:
                for block in iter(lambda:source.read(1024*1024),b''):digest.update(block)
            return digest.hexdigest()
        marker={'기준':'원천지번·관련지번·동별 판정 및 DB 소수 자릿수·건축구조·연속층·등 표준화 적용',
                '파일':{p.name:_file_sha(p) for p in (bp,fp,folder/'오피스텔코드_연결발급_검수.csv')},
                '회사DB_판정시점_지문':company_snapshot_sha,
                '판정코드_SHA256':_file_sha(Path(__file__)),
                '동별판정코드_SHA256':_file_sha(ROOT/'오피스텔_기존단지_동구분_전국9.py')}
        marker['건축구조표준화코드_SHA256']=_file_sha(ROOT/'오피스텔_POTEL_건축구조_표준화_전국9.py')
        marker['층표준화코드_SHA256']=_file_sha(ROOT/'오피스텔_POTEL_층표기_표준화_전국9.py')
        marker['초과표기코드_SHA256']=_file_sha(ROOT/'오피스텔_POTEL_초과표기_전국9.py')
        (folder/'DB인입_판정기준_검증.json').write_text(json.dumps(marker,ensure_ascii=False,indent=2),encoding='utf-8')
    print('오피스텔코드 처리:',audit['코드판정'].value_counts().to_dict(),flush=True)
    return audit['코드판정'].value_counts().to_dict()
