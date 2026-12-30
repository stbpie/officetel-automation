"""중복 보류 후보의 네이버·대장 근거를 제공한다. 판단·보류 해제는 하지 않는다."""
from pathlib import Path
import json
from collections import defaultdict
import re,unicodedata
import numpy as np
import pandas as pd
from scipy.spatial import cKDTree
from rapidfuzz import fuzz
import pyarrow.parquet as pq
import 오피스텔_신규중복_추가보류_전국9 as dup

NAVER_FILE=Path(__file__).resolve().parent/'bto_data_load.NCD_complexDetail.csv'
FIELDS=['관리_건축물대장_pk','대장_종류_코드_명','산출코드','산출명','DB코드','DB명','기존보류사유','검수확인처리','DB후보수',
        '산출네이버번호','산출네이버명','산출네이버도로명','산출네이버거리m',
        'DB네이버번호','DB네이버명','DB네이버도로명','DB네이버거리m',
        '산출대장도로명','산출대장동명','DB대장도로명','DB연결대장관리번호','DB대장동명','양측대장도로명일치',
        '산출상위대장PK','DB상위대장PK','상위대장판정','DB관련지번','지번중복근거',
        'DB총세대수','DB연결대장수','DB연결대장세대합계','산출세대수','합산_DB일치','검수판정','검수사유']
def _norm(s):return re.sub(r'\s+','',unicodedata.normalize('NFKC',dup.rules.clean(s)))
def _contains(a,b):
    # 행정구역 접두부 차이는 허용하되 15와 15-10 등 주소 일부만 겹치는 것은 일치가 아니다.
    def road(s):return _norm(re.sub(r'\s*\([^()]*\)\s*$','',dup.rules.clean(s)))
    a,b=road(a),road(b)
    return bool(a and b and (a.endswith(b) or b.endswith(a)))
def _source_pyo(folder,pks):
    result=[];files=list((Path(folder)/'지역별').rglob('pyo.parquet'))
    # 저장본 재판정은 새 폴더에서 수행하므로 원 실행의 대장원천경로를 사용한다.
    if not files and (Path(folder)/'진행현황.json').is_file():
        regions=json.loads((Path(folder)/'진행현황.json').read_text(encoding='utf-8-sig'))
        files=[Path(z['대장원천경로'])/'pyo.parquet' for z in regions if z.get('대장원천경로')]
        missing=[str(p) for p in files if not p.is_file()]
        if missing:raise FileNotFoundError('별개단지 검수용 표제부 원천이 없습니다: '+missing[0])
        if len(files)!=len(set(map(str,files))):raise ValueError('중복된 지역 표제부 원천 경로입니다.')
    cols=['관리_건축물대장_PK','도로명_대지_위치','대지_위치','동_명칭']
    for path in files:
        table=pq.read_table(path,columns=cols,filters=[('관리_건축물대장_PK','in',list(pks))])
        if table.num_rows:result.append(table.to_pandas())
    if not result:return {},len(files)
    d=pd.concat(result,ignore_index=True).fillna('')
    if d.관리_건축물대장_PK.duplicated().any():raise ValueError('표제부 관리번호가 중복되어 별개단지 검수를 중단합니다.')
    return {str(z['관리_건축물대장_PK']):z for z in d.to_dict('records')},len(files)

def _source_upper(folder,pks):
    files=list((Path(folder)/'지역별').rglob('kibone.parquet'))
    if not files and (Path(folder)/'진행현황.json').is_file():
        regions=json.loads((Path(folder)/'진행현황.json').read_text(encoding='utf-8-sig'))
        files=[Path(z['대장원천경로'])/'kibone.parquet' for z in regions if z.get('대장원천경로')]
    if any(not p.is_file() for p in files):raise FileNotFoundError('별개단지 검수용 기본개요 원천이 없습니다.')
    result=[]
    for p in files:
        t=pq.read_table(p,columns=['관리_건축물대장_PK','관리_상위_건축물대장_PK'],filters=[('관리_건축물대장_PK','in',list(pks))])
        if t.num_rows:result.append(t.to_pandas())
    if not result:return {}
    d=pd.concat(result,ignore_index=True).fillna('')
    if d.관리_건축물대장_PK.duplicated().any():raise ValueError('기본개요 관리번호가 중복되어 별개단지 검수를 중단합니다.')
    return {dup.rules.clean(z['관리_건축물대장_PK']):dup.rules.clean(z['관리_상위_건축물대장_PK']) for z in d.to_dict('records')}

def build(folder,basic,audit,details,generated,reference,db,naver_file=NAVER_FILE):
    """모든 일치 후보를 산출하며, 통합 여부 불명은 검토 필요로 남긴다."""
    output=Path(folder)/'별개단지_검수후보.csv'
    if details.empty:
        pd.DataFrame(columns=FIELDS).to_csv(output,index=False,encoding='utf-8-sig')
        return {'상태':'검수할 DB 후보 없음','후보단지':0,'후보쌍':0}
    if not Path(naver_file).is_file():
        pd.DataFrame(columns=FIELDS).to_csv(output,index=False,encoding='utf-8-sig')
        return {'상태':'네이버 원천 없음: 검수 후보 미생성','후보단지':0,'후보쌍':0}
    nav=pd.read_csv(naver_file,dtype=str,encoding='utf-8-sig',keep_default_na=False,low_memory=False)
    required={'complexNo','complexName','realEstateTypeName','roadAddress','longitude','latitude','totalHouseholdCount','useApproveYmd'}
    if not required.issubset(nav.columns):raise ValueError('네이버 단지정보에 필요한 칼럼이 없습니다.')
    nav=nav[nav.realEstateTypeName.eq('오피스텔')].copy()
    nav['x']=pd.to_numeric(nav.longitude,errors='coerce');nav['y']=pd.to_numeric(nav.latitude,errors='coerce')
    nav=nav[nav.x.between(124,132)&nav.y.between(33,39)];records=nav.to_dict('records')
    if not records:raise ValueError('네이버 오피스텔 좌표가 없습니다.')
    tree=cKDTree(np.array([[z['x']*85000,z['y']*111000] for z in records]))
    from decimal import Decimal
    def find(name,position,house,date):
        if not position:return []
        name=dup.complex_name_root(name);house=dup.number(house);out=[]
        if len(name)<3 or house is None:return out
        for i in tree.query_ball_point([position[0]*85000,position[1]*111000],r=50):
            n=records[i];distance=dup.distance(position,(n['x'],n['y']))
            if distance>30:continue
            name2=dup.complex_name_root(re.sub(r'\(\s*\d{2,5}(?:-\d{1,4})?\s*\)$','',n['complexName']))
            h=dup.number(n['totalHouseholdCount']);months=dup.monthdiff(date,n['useApproveYmd'])
            if name2 and fuzz.ratio(name,name2)>=85 and h and abs(h-house)<=house*Decimal('0.1') and months is not None and months<=2:
                out.append((n,round(distance,1)))
        return out
    source=basic.merge(audit[dup.KEYS+['코드판정']],on=dup.KEYS,how='left',validate='one_to_one')
    src_by_code={dup.rules.clean(z['오피스텔코드']):z for z in source.to_dict('records') if dup.rules.clean(z['오피스텔코드'])}
    db_by_code={dup.rules.clean(z['오피스텔코드']):z for z in db.to_dict('records')}
    gpos={dup.rules.clean(z['기본정보코드']):dup.point(z['구글좌표X'],z['구글좌표Y']) for z in generated.to_dict('records')}
    rpos={dup.rules.clean(z['기본정보코드']):dup.point(z['구글좌표X'],z['구글좌표Y']) for z in reference[reference['물건분류코드'].map(dup.rules.clean).eq('D')].to_dict('records')}
    linked=defaultdict(list)
    for z in source.to_dict('records'):
        if z.get('코드판정')=='회사 DB 기존코드':linked[dup.rules.clean(z['오피스텔코드'])].append(z)
    pks={dup.rules.clean(z['관리_건축물대장_pk']) for z in source.to_dict('records') if dup.rules.clean(z['오피스텔코드']) in set(details.산출코드)|set(details.DB코드)}
    pyo,files=_source_pyo(folder,pks)
    upper=_source_upper(folder,pks)
    counts=details.groupby('산출코드').DB코드.nunique().to_dict()
    rows=[]
    for pair in details.to_dict('records'):
        sc,dc=pair['산출코드'],pair['DB코드'];s=src_by_code.get(sc);d=db_by_code.get(dc)
        if not s or not d:continue
        left=find(s['오피스텔명'],gpos.get(sc),s['총세대수'],s['사용승인일자'])
        right=find(d['오피스텔명'],rpos.get(dc),d['총세대수'],d['사용승인일자'])
        source_pyo=pyo.get(dup.rules.clean(s['관리_건축물대장_pk']),{})
        group=linked.get(dc,[]);values=[dup.number(z['총세대수']) for z in group]
        dbcount,newcount=dup.number(d['총세대수']),dup.number(s['총세대수'])
        total=sum(values) if values and all(v is not None for v in values) else None
        for n1,dist1 in left:
            for n2,dist2 in right:
                if n1['complexNo']==n2['complexNo'] or not _norm(n1['roadAddress']) or not _norm(n2['roadAddress']) or _norm(n1['roadAddress'])==_norm(n2['roadAddress']):continue
                dbraw=[pyo.get(dup.rules.clean(z['관리_건축물대장_pk']),{}) for z in group]
                dbroads=[v.get('도로명_대지_위치','') for v in dbraw if v]
                parent=upper.get(dup.rules.clean(s['관리_건축물대장_pk']),'')
                dbparents=[upper.get(dup.rules.clean(z['관리_건축물대장_pk']),'') for z in group]
                parent=parent if parent not in ('0','') else ''
                dbparents=[v for v in dbparents if v and v!='0']
                parent_state=('상위대장 같음: 통합 가능' if parent and parent in dbparents else
                              '상위대장 다름' if parent and dbparents else '상위대장 미기재·비교불가')
                matchroads=_contains(source_pyo.get('도로명_대지_위치',''),n1['roadAddress']) and any(_contains(q,n2['roadAddress']) for q in dbroads)
                sum_match=(total+newcount==dbcount) if total is not None and newcount is not None and dbcount is not None else None
                hard_address='지번' in pair['후보근거'] or '오피스텔코드 중복' in pair['후보근거']
                hard=hard_address or '묶음차수' in pair['후보근거'] or '연면적1%' in pair['후보근거']
                issues=[]
                if counts[sc]!=1:issues.append('기존 DB 후보 복수')
                if hard:issues.append('지번·코드·묶음차수·연면적 중복 근거')
                if parent_state=='상위대장 같음: 통합 가능':issues.append(parent_state)
                if not matchroads:issues.append('양측 대장 도로명 확인 불가 또는 불일치')
                if total is None or dbcount is None or newcount is None:issues.append('대장 세대수 합산 불가')
                elif sum_match:issues.append('기존+신규 세대수 합계가 DB와 일치: 통합 가능')
                elif total!=dbcount:issues.append('DB 총세대수와 기존 연결 대장 합계 불일치')
                if '세대수 2%' in pair['후보근거']:issues.append('세대수·날짜 중복 근거')
                rows.append({'관리_건축물대장_pk':s['관리_건축물대장_pk'],'대장_종류_코드_명':s['대장_종류_코드_명'],
                    '산출코드':sc,'산출명':s['오피스텔명'],'DB코드':dc,'DB명':d['오피스텔명'],'기존보류사유':pair['후보근거'],
                    '검수확인처리':pair.get('검수확인처리',''),'DB후보수':counts[sc],
                    '산출네이버번호':n1['complexNo'],'산출네이버명':n1['complexName'],'산출네이버도로명':n1['roadAddress'],'산출네이버거리m':dist1,
                    'DB네이버번호':n2['complexNo'],'DB네이버명':n2['complexName'],'DB네이버도로명':n2['roadAddress'],'DB네이버거리m':dist2,
                    '산출대장도로명':source_pyo.get('도로명_대지_위치',''),'산출대장동명':source_pyo.get('동_명칭',''),
                    'DB대장도로명':' / '.join(dbroads),'DB연결대장관리번호':' / '.join(dup.rules.clean(z['관리_건축물대장_pk']) for z in group),
                    'DB대장동명':' / '.join(dup.rules.clean(v.get('동_명칭','')) for v in dbraw if v and dup.rules.clean(v.get('동_명칭',''))),'양측대장도로명일치':matchroads,
                    '산출상위대장PK':parent,'DB상위대장PK':' / '.join(dbparents),'상위대장판정':parent_state,
                    'DB관련지번':d['관련지번'],'지번중복근거':hard_address,'DB총세대수':str(dbcount or ''),'DB연결대장수':len(group),
                    'DB연결대장세대합계':str(total if total is not None else ''),'산출세대수':str(newcount or ''),'합산_DB일치':sum_match,
                    '검수판정':'추가 확인 필요' if issues else '별개 가능성 검수 후보','검수사유':' / '.join(issues)})
    result=pd.DataFrame(rows,columns=FIELDS).drop_duplicates()
    if not result.empty:
        left_count=result.groupby(['산출코드','DB코드'])['산출네이버번호'].transform('nunique')
        right_count=result.groupby(['산출코드','DB코드'])['DB네이버번호'].transform('nunique')
        ambiguous=left_count.gt(1)|right_count.gt(1)
        result.loc[ambiguous,'검수판정']='추가 확인 필요'
        result.loc[ambiguous,'검수사유']=result.loc[ambiguous,'검수사유'].map(lambda s:(s+' / ' if s else '')+'네이버 연결 후보 복수')
    result.to_csv(output,index=False,encoding='utf-8-sig');result.to_excel(Path(folder)/'별개단지_검수후보.xlsx',index=False)
    return {'상태':'검수 후보 생성 완료','네이버원천':str(naver_file),'표제부원천파일':files,'후보단지':result.산출코드.nunique(),'후보쌍':len(result),'주의':'단지번호·주소 불일치만으로 별개 확정하지 않음'}
