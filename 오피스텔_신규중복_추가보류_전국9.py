"""기존 판정 후 신규 단지의 중복 가능성을 재검사한다. DB에는 쓰지 않는다."""
from pathlib import Path
from collections import defaultdict
from datetime import datetime
from zoneinfo import ZoneInfo
from decimal import Decimal, InvalidOperation
import hashlib, json, math, re, unicodedata
import numpy as np
import pandas as pd
import pymysql
from rapidfuzz import fuzz
from scipy.spatial import cKDTree
import 오피스텔코드_부여_전국8 as rules
import 오피스텔_지도좌표_생성_전국9 as maps

KEYS=rules.KEYS
NEW={'신규 발급','기발급 코드 재사용'}
REVIEW_FILE=Path(__file__).resolve().parent/'오피스텔_별개단지_검수확인.csv'
REVIEW_COLUMNS=['관리_건축물대장_pk','대장_종류_코드_명','산출코드','산출명','DB코드','DB명','산출정보_SHA256','DB정보_SHA256','판정','확인일','확인근거']
SOURCE_FIELDS=KEYS+['오피스텔코드','오피스텔명','도시','구시군','구','읍면동','주소상세','번지','원천지번','관련지번_축약전','총세대수','사용승인일자']
DB_FIELDS=['오피스텔코드','오피스텔명','도시','구시군','구','읍면동','주소상세','번지','관련지번','총세대수','사용승인일자']

def identity_hash(row,fields):
    values={name:rules.clean(row.get(name,'')) for name in fields}
    return hashlib.sha256(json.dumps(values,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode('utf8')).hexdigest()

def load_reviewed_pairs(path=REVIEW_FILE):
    path=Path(path)
    if not path.is_file():raise FileNotFoundError('별개단지 검수확인 목록이 없습니다: '+str(path))
    df=pd.read_csv(path,dtype=str,keep_default_na=False,encoding='utf-8-sig')
    if list(df.columns)!=REVIEW_COLUMNS:raise ValueError('별개단지 확인 목록 칼럼이 예상과 다릅니다.')
    if df.duplicated(KEYS+['DB코드']).any():raise ValueError('별개단지 확인 목록에 같은 쌍이 중복됩니다.')
    out={}
    for row in df.to_dict('records'):
        if row['판정']!='별개확인' or not all(rules.clean(row[c]) for c in REVIEW_COLUMNS):raise ValueError('별개단지 확인 목록의 판정·근거가 잘못됐습니다.')
        if any(not re.fullmatch(r'[0-9a-f]{64}',row[c]) for c in ['산출정보_SHA256','DB정보_SHA256']):raise ValueError('별개단지 확인 목록의 서명이 잘못됐습니다.')
        out[tuple(rules.clean(row[c]) for c in KEYS+['DB코드'])]=row
    return out

def sha(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for b in iter(lambda:f.read(1024*1024),b''):h.update(b)
    return h.hexdigest()

def number(value):
    try:
        x=Decimal(rules.clean(value).replace(',',''))
        return x if x.is_finite() and x>0 else None
    except (InvalidOperation,ValueError):return None

def load_company_with_area():
    """기존 비교 칼럼과 연면적을 동일한 읽기 전용 DB 스냅샷에서 조회한다."""
    import 오피스텔_평형보존_전국9 as config
    cols=rules.COMPANY_COMPARE_COLUMNS+['연면적']
    with pymysql.connect(**config._db_connection_args(),connect_timeout=10,read_timeout=180,autocommit=False) as con:
        with con.cursor() as cur:
            cur.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
            cur.execute('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
            cur.execute('SELECT '+','.join('`'+c+'`' for c in cols)+' FROM `moduintra`.`p_otel`')
            df=pd.DataFrame(cur.fetchall(),columns=cols)
        con.rollback()
    return df

def area_fingerprint(db):
    """중복 판정에 사용한 DB 연면적의 변경을 인입 생성 직전 확인한다."""
    if not {'오피스텔코드','연면적'}.issubset(db.columns):raise ValueError('회사 DB 연면적 누락')
    records=[]
    for code,area in db[['오피스텔코드','연면적']].itertuples(index=False,name=None):
        value=number(area)
        records.append([rules.clean(code),format(value.normalize(),'f') if value is not None else ''])
    records.sort()
    return hashlib.sha256(json.dumps(records,ensure_ascii=False,separators=(',',':')).encode('utf8')).hexdigest()

def monthdiff(a,b):
    a,b=rules.parse_approval_date(a),rules.parse_approval_date(b)
    if not a or not b:return None
    return abs((int(a[:4])*12+int(a[4:6]))-(int(b[:4])*12+int(b[4:6])))

def point(x,y):
    try:
        x,y=float(x),float(y)
        return (x,y) if 124<=x<=132 and 33<=y<=39 else None
    except (ValueError,TypeError):return None

def distance(a,b):
    x1,y1=a;x2,y2=b;p1,p2=map(math.radians,(y1,y2));dl=math.radians(x2-x1)
    h=math.sin((p2-p1)/2)**2+math.cos(p1)*math.cos(p2)*math.sin(dl/2)**2
    return 12742000*math.asin(min(1,math.sqrt(h)))

def fake_name(value):
    return bool(re.fullmatch(r'.{1,12}(?:동|읍|면|리)\d+(?:-\d+)?',rules.name(value)))

def duplicate_name(value):
    """신규 후보 중복검사에서만 확인된 LG·엘지 표기를 통일한다."""
    return rules.name(value).replace('엘지','lg')

_LETTER_NAMES=dict(zip('abcdefghijklmnopqrstuvwxyz',[
    '에이','비','씨','디','이','에프','지','에이치','아이','제이','케이','엘','엠',
    '엔','오','피','큐','알','에스','티','유','브이','더블유','엑스','와이','지']))

def phonetic_name(value):
    """2자 이상 영문을 알파벳식 한글 발음으로 변환한 추가 후보 비교값."""
    return re.sub(r'[a-z]{2,}',lambda m:''.join(_LETTER_NAMES[c] for c in m.group()),duplicate_name(value))

def complex_name_root(value):
    """인접 단지 후보 검색용. 동·차수 제거 결과는 동일 단지 확정에 쓰지 않는다."""
    value=unicodedata.normalize('NFKC',rules.clean(value)).upper().replace(' ','').replace('엘지','LG')
    value=re.sub(r'(?:오피스텔|주상복합|도시형생활주택)$','',value)
    value=re.sub(r'(?:\(?[A-Z0-9]+(?:동|차|단지)\)?)+$','',value)
    value=re.sub(r'(?:[IVX]+|L{1,3})(?:[,·/](?:[IVX]+|L{1,3}))*$','',value)
    return re.sub(r'[^0-9A-Z가-힣]','',value)

def nearby_name_hold(name_a,name_b,month_diff):
    left,right=complex_name_root(name_a),complex_name_root(name_b)
    return (len(left)>=4 and len(right)>=4 and not fake_name(name_a) and not fake_name(name_b)
            and fuzz.ratio(left,right)>=85 and (month_diff is None or month_diff<2))

def grouped_phase_numbers(value):
    """DB명에 명시된 복수 차수만 파싱한다. 단일 차수는 통합 단지가 아니다."""
    text=unicodedata.normalize('NFKC',rules.clean(value));result=set()
    for match in re.finditer(r'((?:\d{1,3}\s*[,·/]\s*)+\d{1,3})\s*차',text):
        result.update(int(v) for v in re.findall(r'\d+',match.group(1)))
    for match in re.finditer(r'(\d{1,3})\s*[~\-–]\s*(\d{1,3})\s*차',text):
        start,end=map(int,match.groups())
        if 1<=start<=end and end-start<=20:result.update(range(start,end+1))
    return result

def grouped_phase_name(value):
    """모의시험과 동일하게 구분 기호·일부 법인 표기를 정리한다."""
    text=unicodedata.normalize('NFKC',rules.clean(value)).upper().replace('엘지','LG')
    text=re.sub(r'(?:오피스텔|주상복합|아파트)$','',text)
    return re.sub(r'[^0-9A-Z가-힣]','',text)

def grouped_phase_candidate(source,company,meters):
    """DB의 통합 차수·명칭·세대수·좌표가 함께 맞으면 검토 대상으로 보류."""
    text=unicodedata.normalize('NFKC',rules.clean(source.get('오피스텔명','')))
    match=re.search(r'(\d{1,3})\s*차',text)
    household=number(source.get('총세대수'));db_household=number(company.get('총세대수'))
    if (not match or int(match.group(1)) not in grouped_phase_numbers(company.get('오피스텔명',''))
            or household is None or db_household is None or db_household<household*2 or meters>200):return False
    left=grouped_phase_name(text);right=grouped_phase_name(company.get('오피스텔명',''))
    return any(left[i:i+4] in right for i in range(max(0,len(left)-3)))

def short_name_candidate(source, company, meters):
    """짧은 정규화 명칭이 정확히 같고 100m 이내이면 중복 여부를 검토한다."""
    left=duplicate_name(source.get('오피스텔명','')).upper()
    right=duplicate_name(company.get('오피스텔명','')).upper()
    return (1<=len(left)<=3 and left==right and meters<=100
            and not fake_name(source.get('오피스텔명','')))

def gross_area_name_candidate(source, company, meters):
    """동일 명칭·200m·세대수와 연면적 1%·승인연월 2개월 조건을 검토한다."""
    def name(value):
        return re.sub(r'(?:도시형생활주택|주상복합|오피스텔|아파트)$','',duplicate_name(value))
    left=name(source.get('오피스텔명',''));right=name(company.get('오피스텔명',''))
    if meters is None or meters>200 or not left or left!=right:return False
    house,dbhouse=number(source.get('총세대수')),number(company.get('총세대수'))
    area,dbarea=number(source.get('연면적')),number(company.get('연면적'))
    md=monthdiff(source.get('사용승인일자'),company.get('사용승인일자'))
    return bool(house is not None and dbhouse is not None and area is not None and dbarea is not None
                and abs(house-dbhouse)<=dbhouse*Decimal('0.01')
                and abs(area-dbarea)<=dbarea*Decimal('0.01') and md is not None and md<=2)

def parse_lots(value):
    explicit=rules.related_lots(value);guessed=set();main=None
    # 지번 목록 전체가 숫자 지번과 구분자로만 구성된 경우에 한해
    # 마침표도 구분자로 읽는다. 블록·날짜는 지번으로 오인하지 않는다.
    raw=rules.clean(value)
    numeric_list=r'\s*(?:산\s*)?\d+(?:\s*-\s*\d+)?(?:\s*[,./;]\s*(?:산\s*)?\d+(?:\s*-\s*\d+)?)+\s*'
    date_like=r'(?:19|20)\d{2}\.(?:0?[1-9]|1[0-2])\.(?:0?[1-9]|[12]\d|3[01])'
    if '.' in raw and re.fullmatch(numeric_list,raw) and not re.fullmatch(date_like,raw):
        prefix=None
        for i,part in enumerate(re.split(r'\s*[,./;]\s*',raw)):
            parsed=rules.lot(part)
            if not parsed or parsed=='0':continue
            if '-' in parsed:
                explicit.add(parsed);prefix=parsed.split('-')[0]
            elif i==0 or prefix is None:explicit.add(parsed)
            else:
                # 1639-52.53의 53은 독립 본번 또는 1639-53일 수 있다.
                # 어느 쪽이든 후보 보류에만 사용하고 자동 연결하지 않는다.
                guessed.update((parsed,prefix+'-'+parsed))
    # 170(3차)처럼 지번 바로 뒤에 붙은 주석만 해석한다. 괄호 안 숫자는 지번이 아니다.
    for match in re.finditer(r'(?<![\d-])((?:산\s*)?\d+(?:\s*-\s*\d+)?)\s*\([^()]{1,30}\)',rules.clean(value)):
        lot=rules.lot(match.group(1))
        if lot and lot!='0':explicit.add(lot)
    for part in re.split(r'\s*[,;/]\s*',rules.clean(value)):
        part=part.strip();m=re.fullmatch(r'(산)?\s*(\d+)\s*-\s*(\d+)',part)
        if m:main=('산' if m.group(1) else '')+str(int(m.group(2)));continue
        if main and re.fullmatch(r'\d+',part) and int(part)>0:guessed.add(main+'-'+str(int(part)))
    return explicit,guessed-explicit

def compute(basic,audit,generated_map,reference,db,original_related,reviewed_pairs=None):
    """A=명칭·주소·좌표 후보, B=50m·2%·2개월,
    E/F/G=신규 좌표/세대수/승인일 부족. 하나라도 해당하면 보류한다."""
    if '연면적' not in basic.columns or '연면적' not in db.columns:raise ValueError('연면적 기반 중복 재검사 원천 칼럼 누락')
    base=basic.merge(audit[KEYS+['원천지번','코드판정']],on=KEYS,how='left',validate='one_to_one')
    base=base[base['코드판정'].isin(NEW)].copy()
    base=base.merge(original_related[KEYS+['관련지번_축약전']],on=KEYS,how='left',validate='one_to_one')
    if base['관련지번_축약전'].isna().any():raise ValueError('중복검사용 관련지번 원문 누락')
    if base['오피스텔코드'].map(rules.clean).duplicated().any():raise ValueError('중복검사용 신규 코드 중복')
    db=db.fillna('').copy();database=db.to_dict('records');bycode={rules.clean(d['오피스텔코드']):i for i,d in enumerate(database)}
    lotidx=defaultdict(set);lotguess=defaultdict(set);nameidx=defaultdict(set);phoneticidx=defaultdict(set);sameplace=defaultdict(list)
    for i,d in enumerate(database):
        city=rules.city(d['도시']);dong=rules.compact(d['읍면동']);district=rules.compact(d['구시군']);name=duplicate_name(d['오피스텔명']);main=rules.lot(d['번지'])
        explicit,guessed=parse_lots(d['관련지번'])
        for lot in explicit | ({main} if main not in ('','0') else set()):
            if city and dong:lotidx[(city,dong,lot)].add(i)
        for lot in guessed:
            if city and dong:lotguess[(city,dong,lot)].add(i)
        if city and district and len(name)>=4 and not fake_name(name):nameidx[(city,district,name)].add(i)
        pn=phonetic_name(d['오피스텔명'])
        if city and district and len(pn)>=4 and not fake_name(d['오피스텔명']):phoneticidx[(city,district,pn)].add(i)
        if city and dong:sameplace[(city,dong)].append(i)
    ref=reference[reference['물건분류코드'].map(rules.clean).eq('D')].copy()
    if ref['기본정보코드'].map(rules.clean).duplicated().any():raise ValueError('회사 지도 원천 오피스텔 코드 중복')
    refgeo={rules.clean(d['기본정보코드']):point(d['구글좌표X'],d['구글좌표Y']) for d in ref.to_dict('records')}
    refgeo={k:v for k,v in refgeo.items() if k in bycode and v}
    if not refgeo:raise ValueError('기존 DB 단지 좌표가 없어 중복 재검사를 안전하게 진행할 수 없습니다')
    coords=generated_map.copy()
    if coords['기본정보코드'].map(rules.clean).duplicated().any():raise ValueError('산출 지도 코드 중복')
    geo={rules.clean(d['기본정보코드']):point(d['구글좌표X'],d['구글좌표Y']) for d in coords.to_dict('records')}
    ids=list(refgeo);xy=np.array([[refgeo[c][0]*90000,refgeo[c][1]*111000] for c in ids]);tree=cKDTree(xy)
    results=[];details=[]
    for row in base.to_dict('records'):
        code=rules.clean(row['오피스텔코드']);city=rules.city(row['도시']);dong=rules.compact(row['읍면동']);district=rules.compact(row['구시군']);name=duplicate_name(row['오피스텔명']);pname=phonetic_name(row['오피스텔명'])
        main=rules.lot(row['번지']);orig=rules.lot(row['원천지번']);rel,relguess=parse_lots(row['관련지번_축약전']);loc=geo.get(code);house=number(row['총세대수']);hits=defaultdict(set)
        if code in bycode:hits[bycode[code]].add('오피스텔코드 중복')
        for lot,label in [(main,'산출 지번'),(orig,'대장 원천 지번')]:
            if lot and lot!='0':
                for j in lotidx.get((city,dong,lot),[]):hits[j].add(label+'-DB 지번·관련지번')
                for j in lotguess.get((city,dong,lot),[]):hits[j].add(label+'-DB 관련지번 본번생략 추정')
        for lot in rel:
            for j in lotidx.get((city,dong,lot),[]):hits[j].add('산출 관련지번-DB 지번·관련지번')
            for j in lotguess.get((city,dong,lot),[]):hits[j].add('관련지번 본번생략 추정')
        for lot in relguess:
            for j in lotidx.get((city,dong,lot),[]):hits[j].add('산출 관련지번 본번생략 추정')
        if city and district and len(name)>=4 and not fake_name(name):
            for j in nameidx.get((city,district,name),[]):hits[j].add('같은 시군·정규화 명칭 일치')
        if city and district and len(pname)>=4 and not fake_name(row['오피스텔명']):
            for j in phoneticidx.get((city,district,pname),[]):
                if pname!=name or phonetic_name(database[j]['오피스텔명'])!=duplicate_name(database[j]['오피스텔명']):hits[j].add('한영 발음·같은 시군 명칭 일치')
        if len(name)>=4 and not fake_name(name):
            for j in sameplace.get((city,dong),[]):
                d=database[j];dn=duplicate_name(d['오피스텔명']);similar=fuzz.ratio(name,dn) if len(dn)>=4 else 0
                hh=rules.household_comparison(row['총세대수'],d['총세대수']);md=monthdiff(row['사용승인일자'],d['사용승인일자'])
                if similar>=85 and ((md is not None and md<=2) or hh=='10% 이내'):hits[j].add('같은 읍면동·유사명+세대수 또는 승인월')
        if len(pname)>=4 and not fake_name(row['오피스텔명']):
            for j in sameplace.get((city,dong),[]):
                d=database[j];pn=phonetic_name(d['오피스텔명'])
                if pname==name and pn==duplicate_name(d['오피스텔명']):continue
                hh=rules.household_comparison(row['총세대수'],d['총세대수']);md=monthdiff(row['사용승인일자'],d['사용승인일자'])
                if len(pn)>=4 and fuzz.ratio(pname,pn)>=85 and ((md is not None and md<=2) or hh=='10% 이내'):hits[j].add('한영 발음·같은 읍면동 유사명+세대수 또는 승인월')
        # DB명에 1,2차 등으로 등록된 통합 단지의 일부가 신규로 빠지는 사례.
        # 승인일만으로 제외하지 않으며 자동 연결하지 않고 보류한다.
        if loc:
            for pos in tree.query_ball_point([loc[0]*90000,loc[1]*111000],r=260):
                refcode=ids[pos];d=database[bycode[refcode]]
                if not city or rules.city(d['도시'])!=city:continue
                meters=distance(loc,refgeo[refcode])
                if grouped_phase_candidate(row,d,meters):
                    hits[bycode[refcode]].add('묶음차수·공통명칭4자·200m·DB세대2배')
                if short_name_candidate(row,d,meters):
                    hits[bycode[refcode]].add('짧은 동일명·100m 이내')
                if gross_area_name_candidate(row,d,meters):
                    hits[bycode[refcode]].add('동일명·200m·세대수1%·연면적1%·승인월2개월')
        nearby=[]
        if loc:
            for pos in tree.query_ball_point([loc[0]*90000,loc[1]*111000],r=80):
                refcode=ids[pos];d=database[bycode[refcode]];dist=distance(loc,refgeo[refcode])
                if dist>50:continue
                nearby.append((bycode[refcode],dist))
                dn=duplicate_name(d['오피스텔명'])
                if rules.city(d['도시'])==city and len(name)>=4 and not fake_name(name) and len(dn)>=4 and fuzz.ratio(name,dn)>=75:
                    hits[bycode[refcode]].add('좌표 50m 이내+유사명')
                dp=phonetic_name(d['오피스텔명'])
                if (rules.city(d['도시'])==city and len(pname)>=4 and not fake_name(row['오피스텔명']) and len(dp)>=4 and fuzz.ratio(pname,dp)>=75 and (pname!=name or dp!=dn)):
                    hits[bycode[refcode]].add('한영 발음·좌표 50m 이내+유사명')
        codes=set();reason=[]
        base_hits=set(hits)
        for j,dist in nearby:
            d=database[j];dh=number(d['총세대수'])
            # 기존 조건은 유지하면서, 동·차수 정리 후 이름 후보를 별도로 보류한다.
            # 관련지번 일치는 위 주소 검사에서 날짜와 무관하게 보류한다.
            md=monthdiff(row['사용승인일자'],d['사용승인일자'])
            if (rules.city(d['도시'])==city and
                    nearby_name_hold(row['오피스텔명'],d['오피스텔명'],md)):
                codes.add('H');hits[j].add('50m·동차수정리 이름85 이상·승인월 2개월 미만 또는 비교불가')
            if house is None or dh is None or abs(house-dh)>dh*Decimal('0.02'):continue
            if md is not None and md<=2:
                codes.add('B');hits[j].add('50m·세대수 2% 이내·승인월 2개월 이내')
        # 확인된 쌍의 명칭 기반 후보만 해제한다. 다른 후보, 지번 일치,
        # 세대수·날짜 조건, 정보 부족, 코드 충돌은 예외로 해제하지 않는다.
        all_hits={j:set(v) for j,v in hits.items()};review_status={}
        if reviewed_pairs and len(hits)>1:
            for j in hits:
                dbcode=rules.clean(database[j]['오피스텔코드'])
                if tuple(rules.clean(row[c]) for c in KEYS)+(dbcode,) in reviewed_pairs:review_status[j]='해제 불가: 다른 DB 후보 존재'
        if reviewed_pairs and len(hits)==1 and loc and house is not None and rules.parse_approval_date(row['사용승인일자']):
            j=next(iter(hits));d=database[j];dbcode=rules.clean(d['오피스텔코드'])
            key=tuple(rules.clean(row[c]) for c in KEYS)+(dbcode,);review=reviewed_pairs.get(key)
            if review:
                labels=hits[j]
                forbidden=any(('지번' in s or '오피스텔코드 중복' in s or '세대수 2%' in s or '묶음차수' in s or '연면적1%' in s) for s in labels)
                if forbidden:review_status[j]='해제 불가: 지번·코드·세대수·연면적 등 중복 근거'
                elif (rules.clean(review['산출코드'])!=code or rules.clean(review['산출명'])!=rules.clean(row['오피스텔명'])
                      or rules.clean(review['DB명'])!=rules.clean(d['오피스텔명'])
                      or review['산출정보_SHA256']!=identity_hash(row,SOURCE_FIELDS) or review['DB정보_SHA256']!=identity_hash(d,DB_FIELDS)):
                    review_status[j]='해제 불가: 확인 당시 정보 변경'
                else:
                    review_status[j]='별개 검수확인: 해당 후보만 해제'
                    del hits[j]
        codes=set()
        if any(j in hits for j in base_hits):reason.append('A 명칭·주소·좌표 후보')
        for labels in hits.values():
            for label in labels:
                if '50m·세대수 2% 이내·승인월 2개월 이내' in label:codes.add('B')
                if '50m·동차수정리 이름85 이상' in label:codes.add('H')
                if '묶음차수·공통명칭4자' in label:codes.add('I')
                if '짧은 동일명·100m' in label:codes.add('J')
                if '동일명·200m·세대수1%·연면적1%' in label:codes.add('K')
        if 'B' in codes:reason.append('B 50m·세대수2%·승인월2개월')
        if 'H' in codes:reason.append('H 50m·동차수정리 이름85·승인월 2개월 미만 또는 비교불가')
        if 'I' in codes:reason.append('I 묶음차수·공통명칭4자·200m·DB세대2배')
        if 'J' in codes:reason.append('J 짧은 동일명·100m 이내')
        if 'K' in codes:reason.append('K 동일명·200m·세대수1%·연면적1%·승인월2개월')
        if not loc:reason.append('E 신규 좌표 없음')
        if house is None:reason.append('F 신규 세대수 비교불가')
        if not rules.parse_approval_date(row['사용승인일자']):reason.append('G 신규 사용승인연월 비교불가')
        results.append({**{k:rules.clean(row[k]) for k in KEYS},'보류전_임시코드':code,'오피스텔명':rules.clean(row['오피스텔명']),'추가판정':'보류' if reason else '신규 유지','보류사유':' / '.join(reason),'DB후보수':len(hits)})
        for j,why in all_hits.items():
            d=database[j];dbcode=rules.clean(d['오피스텔코드']);dist=distance(loc,refgeo[dbcode]) if loc and dbcode in refgeo else None
            details.append({**{k:rules.clean(row[k]) for k in KEYS},'산출코드':code,'산출명':rules.clean(row['오피스텔명']),'산출주소':' '.join(rules.clean(row[k]) for k in ['도시','구시군','구','읍면동','번지'] if rules.clean(row[k])),
                '산출세대수':rules.clean(row['총세대수']),'산출승인일':rules.clean(row['사용승인일자']),'DB코드':dbcode,'DB명':rules.clean(d['오피스텔명']),
                'DB주소':' '.join(rules.clean(d[k]) for k in ['도시','구시군','구','읍면동','번지'] if rules.clean(d[k])),
                'DB관련지번':rules.clean(d['관련지번']),'DB세대수':rules.clean(d['총세대수']),'DB승인일':rules.clean(d['사용승인일자']),'산출연면적':rules.clean(row.get('연면적','')),'DB연면적':rules.clean(d.get('연면적','')),
                '거리m':round(dist,3) if dist is not None else '', '후보근거':' / '.join(sorted(why)),'검수확인처리':review_status.get(j,'보류 근거 유지')})
    return pd.DataFrame(results),pd.DataFrame(details),{'회사DB단지':len(db),'회사DB좌표유효':len(refgeo),'신규단지':len(base),'신규좌표유효':sum(bool(geo.get(rules.clean(x))) for x in base['오피스텔코드'])}

def apply_to_run(folder,reference_path):
    folder=Path(folder);bp=folder/'오피스텔_기본정보_전국8.parquet';fp=folder/'오피스텔_평형정보_전국8.parquet';ap=folder/'오피스텔코드_연결발급_검수.csv';markerpath=folder/'DB인입_판정기준_검증.json'
    marker=json.loads(markerpath.read_text(encoding='utf-8'))
    if marker.get('신규중복재검사_코드_SHA256'):raise ValueError('이미 신규 중복 재검사를 적용한 실행입니다')
    basic=pd.read_parquet(bp);flats=pd.read_parquet(fp);audit=pd.read_csv(ap,dtype=str,keep_default_na=False,encoding='utf-8-sig')
    original=pd.read_csv(folder/'P_OTEL_초과표기_원문검수.csv',dtype=str,keep_default_na=False,encoding='utf-8-sig')
    for d in (basic,flats,audit,original):
        for k in KEYS:d[k]=d[k].map(rules.clean)
    if basic.duplicated(KEYS).any() or audit.duplicated(KEYS).any():raise ValueError('중복 재검사 입력 단지키 중복')
    map_path=folder/'지도_기본정보좌표_오피스텔_전국8.parquet'
    generated=pd.read_parquet(map_path).fillna('');reference,provenance=maps.load_reference(reference_path)
    db=load_company_with_area().fillna('')
    if rules.company_fingerprint(db)!=marker.get('회사DB_판정시점_지문'):raise ValueError('최초 단지 판정 후 회사 P_OTEL이 변경됐습니다. 재판정하세요.')
    review_sha=sha(REVIEW_FILE)
    reviewed=load_reviewed_pairs()
    decisions,details,meta=compute(basic,audit,generated,reference,db,original,reviewed)
    # 기존 판정을 보존하며 원천 지번과 복원된 부속지번, 수정된 주소형 명칭으로 추가 검사한다.
    import 오피스텔_신규원천지번_전국9 as source_lots
    attached=Path(__file__).resolve().parent/'건축물대장_부속지번.txt'
    revised,revised_related,corrections,source_holds=source_lots.prepare(basic,audit,original,attached)
    later,later_details,_=compute(revised,audit,generated,reference,db,revised_related,reviewed)
    if decisions.duplicated(KEYS).any() or later.duplicated(KEYS).any() or source_holds.duplicated(KEYS).any():raise ValueError('사후 지번 판정 키 중복')
    extra=later[KEYS+['추가판정','보류사유']].rename(columns={'추가판정':'_원천판정','보류사유':'_원천사유'})
    decisions=decisions.merge(extra,on=KEYS,how='left',validate='one_to_one')
    decisions=decisions.merge(source_holds.rename(columns={'보류사유':'_원천확인사유'}),on=KEYS,how='left',validate='one_to_one').fillna('')
    for idx,row in decisions.iterrows():
        reasons=[row['보류사유']]
        if row['_원천판정']=='보류':reasons.append('원천 지번 재검사: '+row['_원천사유'])
        if row['_원천확인사유']:reasons.append(row['_원천확인사유'])
        reasons=[x for x in reasons if x]
        decisions.at[idx,'보류사유']=' / '.join(reasons)
        decisions.at[idx,'추가판정']='보류' if reasons else '신규 유지'
    decisions=decisions.drop(columns=['_원천판정','_원천사유','_원천확인사유'])
    details=pd.concat([details.assign(검사단계='기존'),later_details.assign(검사단계='원천지번 재검사')],ignore_index=True)
    corrections.to_csv(folder/'신규원천지번_인입정정_검수.csv',index=False,encoding='utf-8-sig')
    # 별도 동은 유지하고 대장 핵심정보가 같은 신규 후보만 양쪽 모두 보류한다.
    import 오피스텔_신규후보간_대장중복_전국9 as within_new
    within_pairs,within_sources=within_new.inspect(folder,basic,flats,audit,decisions)
    within_file=folder/'신규후보간_대장중복_검수.csv'
    within_pairs.to_csv(within_file,index=False,encoding='utf-8-sig')
    if len(within_pairs):
        counts=within_pairs.groupby(KEYS,dropna=False)['상대오피스텔코드'].agg(lambda x:' / '.join(sorted(set(x)))).reset_index()
        decisions=decisions.merge(counts,on=KEYS,how='left',validate='one_to_one').fillna('')
        mask=decisions['상대오피스텔코드'].ne('')
        decisions.loc[mask,'추가판정']='보류'
        current=decisions.loc[mask,'보류사유']
        decisions.loc[mask,'보류사유']=current.where(current.eq(''),current+' / ')+'신규 후보 간 원천 지번·표제부 핵심정보 일치: '+decisions.loc[mask,'상대오피스텔코드']
        decisions=decisions.drop(columns='상대오피스텔코드')
    # 검수후보는 참고자료이며, 검수확인 목록에 자동 등록하거나 판정을 변경하지 않는다.
    import 오피스텔_별개단지_검수후보_전국9 as separate_review
    candidate_summary=separate_review.build(folder,basic,audit,details,generated,reference,db)
    if sha(REVIEW_FILE)!=review_sha:raise ValueError('판정 도중 별개단지 확인 목록이 변경되었습니다. 다시 실행하세요.')
    chosen=decisions[decisions['추가판정'].eq('보류')].copy();keys=chosen[KEYS].copy();codes=set(chosen['보류전_임시코드'])
    if keys.duplicated(KEYS).any() or len(codes)!=len(keys):raise ValueError('추가 보류 대상 중복')
    old_basic_hold=pd.read_parquet(folder/'오피스텔_기본정보_보류_전국8.parquet')
    old_flat_hold=pd.read_parquet(folder/'오피스텔_평형정보_보류_전국8.parquet')
    new_b=basic.merge(chosen[KEYS+['보류전_임시코드']],on=KEYS,how='inner',validate='one_to_one')
    new_f=flats.merge(chosen[KEYS+['보류전_임시코드']],on=KEYS,how='inner',validate='many_to_one')
    new_b['오피스텔코드']='';new_f['오피스텔코드']=''
    new_basic=basic.loc[~basic['오피스텔코드'].map(rules.clean).isin(codes)].copy()
    new_flats=flats.loc[~flats['오피스텔코드'].map(rules.clean).isin(codes)].copy()
    if len(new_basic)+len(new_b)!=len(basic) or len(new_flats)+len(new_f)!=len(flats):raise ValueError('추가 보류 행 분할 실패')
    new_audit=audit.merge(chosen[KEYS+['보류전_임시코드','보류사유']],on=KEYS,how='left',validate='one_to_one')
    mask=new_audit['보류전_임시코드'].notna()
    if not new_audit.loc[mask,'코드판정'].isin(NEW).all():raise ValueError('신규 후보가 아닌 단지가 추가 보류 대상으로 지정됨')
    new_audit.loc[mask,'코드판정']='보류';new_audit.loc[mask,'코드사유']='신규 중복 재검사: '+new_audit.loc[mask,'보류사유'];new_audit.loc[mask,'오피스텔코드']=''
    new_audit=new_audit.drop(columns=['보류사유']).fillna('')
    held_basic=pd.concat([old_basic_hold,new_b],ignore_index=True);held_flats=pd.concat([old_flat_hold,new_f],ignore_index=True)
    if held_basic.duplicated(KEYS).any():raise ValueError('보류 단지 중복')
    decisions.to_csv(folder/'신규중복_추가검수_전체.csv',index=False,encoding='utf-8-sig')
    details.to_csv(folder/'신규중복_추가검수_DB후보.csv',index=False,encoding='utf-8-sig')
    chosen.to_csv(folder/'신규중복_추가보류.csv',index=False,encoding='utf-8-sig')
    for frame,path in [(new_basic,bp),(new_flats,fp),(held_basic,folder/'오피스텔_기본정보_보류_전국8.parquet'),(held_flats,folder/'오피스텔_평형정보_보류_전국8.parquet')]:
        tmp=path.with_suffix('.partial.parquet');frame.to_parquet(tmp,index=False);tmp.replace(path)
    held_basic.to_csv(folder/'오피스텔_기본정보_보류_전국8.csv',index=False,encoding='utf-8-sig')
    held_flats.to_csv(folder/'오피스텔_평형정보_보류_전국8.csv',index=False,encoding='utf-8-sig')
    new_audit.to_csv(ap,index=False,encoding='utf-8-sig')
    old_map_held=generated[generated['기본정보코드'].map(rules.clean).isin(codes)].copy()
    old_map_held.to_csv(folder/'신규중복_추가보류_지도.csv',index=False,encoding='utf-8-sig')
    m=generated[~generated['기본정보코드'].map(rules.clean).isin(codes)].copy()
    if set(m['기본정보코드'].map(rules.clean)) & codes:raise AssertionError('보류 단지 지도행 잔존')
    m.to_parquet(map_path,index=False);m.to_csv(folder/'지도_기본정보좌표_오피스텔_전국8.csv',index=False,encoding='utf-8-sig');m.to_excel(folder/'지도_기본정보좌표_오피스텔_전국8.xlsx',index=False)
    mp=folder/'지도좌표_단지별_검수_전국8.parquet'
    ma=pd.read_parquet(mp).fillna('');mm=ma['오피스텔코드'].map(rules.clean).isin(codes)
    ma['보류전_임시코드']=ma['오피스텔코드'].where(mm,'');ma.loc[mm,'판정']='보류';ma.loc[mm,'상세']='신규 중복 재검사 보류';ma.loc[mm,'오피스텔코드']=''
    ma.to_parquet(mp,index=False);ma.to_csv(folder/'지도좌표_단지별_검수_전국8.csv',index=False,encoding='utf-8-sig');ma.to_excel(folder/'지도좌표_단지별_검수_전국8.xlsx',index=False)
    summary={'기준':'기존 중복 조건 유지; 숫자 지번 목록의 마침표 구분 추가',
        '검사시각':datetime.now(ZoneInfo('Asia/Seoul')).isoformat(timespec='seconds'),**meta,'추가보류단지':len(chosen),'추가보류평형':len(new_f),
        '기존보류단지':len(old_basic_hold),'최종보류단지':len(held_basic),'신규유지':len(decisions)-len(chosen),'신규후보간_대장중복단지':int(within_pairs[KEYS].drop_duplicates().shape[0]),'지도원천':provenance,'별개단지_검수후보':candidate_summary,'DB쓰기':False}
    (folder/'신규중복_추가검수_요약.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2),encoding='utf-8')
    sm=folder/'지도좌표_검수요약_전국8.json'
    if sm.exists():
        s=json.loads(sm.read_text(encoding='utf-8'));s['지도결과행']=len(m);s['추가중복보류단지']=len(chosen);s['추가중복보류_지도행제외']=len(old_map_held);s['판정별']=ma['판정'].value_counts().to_dict();s['코드보류']=int(ma['판정'].eq('보류').sum())
        s['기존좌표유지']=int(ma['판정'].eq('기존 좌표 유지').sum());s['카카오좌표생성']=int(ma['판정'].eq('카카오 좌표 생성').sum());s['좌표미확보']=int(ma['판정'].eq('좌표 미확보').sum())
        sm.write_text(json.dumps(s,ensure_ascii=False,indent=2),encoding='utf-8')
    marker['파일']={p.name:sha(p) for p in (bp,fp,ap)}
    marker['신규중복재검사_코드_SHA256']=sha(Path(__file__))
    marker['신규원천지번_코드_SHA256']=sha(Path(source_lots.__file__))
    marker['신규원천지번_검수파일_SHA256']=sha(folder/'신규원천지번_인입정정_검수.csv')
    marker['신규원천지번_부속원천']={'경로':str(attached),'SHA256':sha(attached)}
    marker['신규후보간_대장중복_코드_SHA256']=sha(Path(within_new.__file__))
    marker['신규후보간_대장중복_검수파일_SHA256']=sha(within_file)
    marker['신규후보간_대장원천']=[{'경로':str(p),'SHA256':sha(p)} for p in within_sources]
    marker['신규중복재검사_DB연면적_SHA256']=area_fingerprint(db)
    marker['별개단지검수확인_목록']={'경로':str(REVIEW_FILE),'SHA256':review_sha}
    marker['별개단지검수후보_코드_SHA256']=sha(Path(separate_review.__file__))
    marker['신규중복재검사_검수파일_SHA256']=sha(folder/'신규중복_추가검수_전체.csv')
    marker['신규중복재검사_지도파일_SHA256']=sha(map_path)
    if provenance.get('경로'):marker['신규중복재검사_지도원천']={'경로':provenance['경로'],'SHA256':sha(provenance['경로'])}
    marker['기준']+='; 신규 중복 재검사 적용'
    markerpath.write_text(json.dumps(marker,ensure_ascii=False,indent=2),encoding='utf-8')
    print('신규 중복 추가검사:',summary,flush=True)
    return summary
