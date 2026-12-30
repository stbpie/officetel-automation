"""DB와 비교를 마친 신규 후보 간 동일 대장 의심을 보류한다. DB 쓰기 없음."""
from pathlib import Path
from decimal import Decimal, InvalidOperation
from itertools import combinations
import json
import pandas as pd
import pyarrow.parquet as pq
import 오피스텔코드_부여_전국8 as rules

K=rules.KEYS
SRC=['시군구_코드','법정동_코드','대지_구분_코드','번','지','건물_명','동_명칭','사용승인_일','대지_면적m2','건축_면적m2','연면적m2','지상_층_수','지하_층_수','호_수','세대_수']
MEASURE=['대지_면적m2','건축_면적m2','연면적m2']
COUNTS=['지상_층_수','지하_층_수','호_수','세대_수']

def _number(value):
    try:
        d=Decimal(rules.clean(value))
        return str(d.normalize()) if d.is_finite() and d>=0 else ''
    except (ValueError,InvalidOperation):return ''

def _lot(row):
    sig,dong,kind,bun,ji=(rules.clean(row[c]) for c in SRC[:5])
    if not(len(sig)==5 and sig.isdigit() and len(dong)==5 and dong.isdigit() and kind in ('0','1') and bun.isdigit() and 0<int(bun)<=9999 and ji.isdigit() and 0<=int(ji)<=9999):return ''
    return sig+dong+kind+str(int(bun)).zfill(4)+str(int(ji)).zfill(4)

def inspect(folder,basic,flats,audit,decisions):
    """다른 사유로 보류된 후보도 비교한다. 평형정보는 참고만 한다."""
    folder=Path(folder)
    active=decisions[K].copy()
    if active.duplicated(K).any():raise ValueError('신규 후보 간 검사 키 중복')
    candidates=basic.merge(active,on=K,how='inner',validate='one_to_one').fillna('')
    if len(candidates)!=len(active):raise ValueError('신규 후보 원천 연결 누락')
    cols=K+['오피스텔코드','상대오피스텔코드','동일원천지번','건물명','동명','사용승인일','평형비교','보류사유']
    if candidates.empty:return pd.DataFrame(columns=cols),[]
    progress=folder/'진행현황.json'
    if not progress.is_file():raise FileNotFoundError('신규 후보 간 대장 검사에 필요한 진행현황이 없습니다')
    regions=json.loads(progress.read_text(encoding='utf-8-sig'))
    frames=[];inputs=[]
    for item in regions:
        directory=Path(item['대장원천경로'])
        for stem,kind in [('pyo','표제부'),('chongpyo','총괄표제부')]:
            ids=candidates.loc[candidates[K[1]].map(rules.clean).eq(kind),K[0]].map(rules.clean).tolist()
            if not ids:continue
            path=directory/(stem+'.parquet')
            if not path.is_file():raise FileNotFoundError('대장 원천 없음: '+str(path))
            schema=set(pq.read_schema(path).names)
            required={'관리_건축물대장_PK'}|set(SRC[:5])|{'건물_명','사용승인_일'}|set(MEASURE)|{'호_수','세대_수'}
            if not required.issubset(schema):raise ValueError('대장 원천 필수 칼럼 누락: '+str(path))
            colsread=['관리_건축물대장_PK']+[c for c in SRC if c in schema]
            t=pq.read_table(path,columns=colsread,filters=[('관리_건축물대장_PK','in',ids)]).to_pandas().fillna('')
            inputs.append(path.resolve())
            if len(t):
                for col in SRC:
                    if col not in t:t[col]=''
                t=t.rename(columns={'관리_건축물대장_PK':K[0]});t[K[1]]=kind;frames.append(t[K+SRC])
    if not frames:raise ValueError('신규 후보 간 검사용 대장 원천이 없습니다')
    source=pd.concat(frames,ignore_index=True).fillna('')
    for k in K:source[k]=source[k].map(rules.clean)
    if source.duplicated(K).any():raise ValueError('신규 후보 간 검사 대장 PK 중복')
    joined=candidates.merge(source,on=K,how='left',validate='one_to_one',indicator=True)
    if not joined['_merge'].eq('both').all():raise ValueError('신규 후보 간 검사에서 원천 대장을 찾지 못했습니다')
    flat_cols=sorted(c for c in flats.columns if c not in K+['오피스텔코드'])
    fl={}
    relevant_flats=flats[flats['오피스텔코드'].map(rules.clean).isin(set(candidates['오피스텔코드'].map(rules.clean)))]
    for code,g in relevant_flats.groupby('오피스텔코드'):
        fl[rules.clean(code)]=sorted(tuple(rules.clean(x) for x in row) for row in g[flat_cols].itertuples(index=False,name=None))
    groups={}
    for row in joined.to_dict('records'):
        lot=_lot(row);name=rules.compact(row['건물_명']);dong=rules.compact(row['동_명칭']);date=rules.clean(row['사용승인_일'])
        measures=tuple(_number(row[c]) for c in MEASURE)
        counts=tuple(_number(row[c]) for c in COUNTS)
        # 결측끼리 같다는 이유로 중복 판정하지 않는다. 총괄 대장은 동·층 항목이 없는 원천을 허용한다.
        if not lot or not name or len(date)!=8 or not date.isdigit() or any(not x or Decimal(x)<=0 for x in measures):continue
        if not counts[2] or not counts[3] or (rules.clean(row[K[1]])=='표제부' and (not counts[0] or not counts[1])):continue
        key=(lot,rules.clean(row[K[1]]),name,dong,date,*measures,*counts)
        groups.setdefault(key,[]).append(row)
    output=[]
    for key,group in groups.items():
        if len(group)<2:continue
        for a,b in combinations(group,2):
            ac,bc=rules.clean(a['오피스텔코드']),rules.clean(b['오피스텔코드'])
            result='양쪽 평형 없음' if not fl.get(ac) and not fl.get(bc) else ('양쪽 평형 일치' if fl.get(ac)==fl.get(bc) else '양쪽 평형 다름 또는 한쪽 없음')
            for row,other in ((a,bc),(b,ac)):
                output.append({**{k:rules.clean(row[k]) for k in K},'오피스텔코드':rules.clean(row['오피스텔코드']),'상대오피스텔코드':other,'동일원천지번':key[0],'건물명':rules.clean(row['건물_명']),'동명':rules.clean(row['동_명칭']),'사용승인일':rules.clean(row['사용승인_일']),'평형비교':result,'보류사유':'신규 후보 간 원천 지번·표제부 핵심정보 일치'})
    return pd.DataFrame(output,columns=cols),inputs
