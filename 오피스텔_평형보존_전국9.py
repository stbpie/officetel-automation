"""기존 P_OTELSUB를 변경 없이 보존하고 신규 산출 평형을 검수 후보로 분리한다.

결과는 파일로만 저장한다. 어느 후보도 기존 DB에 반영하거나 신규 평형으로 확정하지 않는다.
"""
from pathlib import Path
from datetime import datetime
from zoneinfo import ZoneInfo
from decimal import Decimal, InvalidOperation
from uuid import uuid4
import json,re
import numpy as np
import pandas as pd
import pymysql
from pandas.testing import assert_frame_equal

ROOT=Path(__file__).resolve().parent
UNIT_KEYS=['오피스텔코드','평형','평형타입']
BUILDING_KEYS=['관리_건축물대장_pk','대장_종류_코드_명']
REQUIRED=['오피스텔코드','분양세대수','계약면적','전용면적']

def _clean(x):
    return '' if x is None or pd.isna(x) else str(x).strip()

def _positive_decimal(x):
    try:
        d=Decimal(_clean(x))
        return d if d.is_finite() and d>0 else None
    except (InvalidOperation,ValueError):
        return None

def _db_connection_args():
    # 기존 오피스텔코드 발급 모듈과 동일한 연결 설정을 재사용한다.
    notebook=json.loads((ROOT/'오피스텔대체최종_인천6.ipynb').read_text(encoding='utf-8'))
    code=''.join(notebook['cells'][3]['source'])
    code=code[code.index('def read_mysql_table'):code.index('def filter_incheon_building_df')]
    args={}
    for name in ('host','port','user','password','database','charset'):
        found=re.search(r'\b'+name+r'\s*=\s*(?:"([^"]*)"|\'(.*?)\'|(\d+))',code)
        if found:args[name]=next(v for v in found.groups() if v is not None)
    if 'port' in args:args['port']=int(args['port'])
    return args

def load_company_snapshot():
    """회사 두 테이블만 한 시점에 읽는다. 건축물대장 DB 및 쓰기 쿼리는 사용하지 않는다."""
    result={}
    with pymysql.connect(**_db_connection_args(),connect_timeout=10,read_timeout=180,autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
            cur.execute('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
        for table,query in [('basic','SELECT `오피스텔코드` FROM `moduintra`.`p_otel`'),
                            ('flats','SELECT * FROM `moduintra`.`p_otelsub`')]:
            with conn.cursor(pymysql.cursors.SSCursor) as cur:
                cur.execute(query);columns=[x[0] for x in cur.description];rows=[]
                while True:
                    batch=cur.fetchmany(10000)
                    if not batch:break
                    rows.extend(tuple(None if v is None else str(v) for v in row) for row in batch)
                result[table]=pd.DataFrame(rows,columns=columns)
        conn.rollback()
    return result['basic'],result['flats']

def prepare(flat_source,basic_source,code_audit,company_basic,company_flats):
    """입력의 실제 행·값은 보존하고 별도 후보/보류 자료를 반환한다."""
    src=flat_source.copy().reset_index(drop=True)
    b=basic_source.copy();audit=code_audit.copy();db=company_flats.copy(deep=True)
    for frame,cols,name in [(src,BUILDING_KEYS+UNIT_KEYS+REQUIRED,'산출 평형'),(b,BUILDING_KEYS+['오피스텔코드'],'산출 단지'),
                            (audit,BUILDING_KEYS+['오피스텔코드','코드판정'],'코드 검수'),
                            (db,UNIT_KEYS+REQUIRED,'DB 평형'),(company_basic,['오피스텔코드'],'DB 단지')]:
        missing=set(cols)-set(frame.columns)
        if missing:raise ValueError(f'{name}: 필수 칼럼 누락 {sorted(missing)}')
    for frame in (src,b,audit):
        for col in BUILDING_KEYS:frame[col]=frame[col].map(_clean)
    if b.duplicated(BUILDING_KEYS).any() or audit.duplicated(BUILDING_KEYS).any():
        raise ValueError('단지 원천키 또는 코드 검수에 중복이 있습니다.')
    check_basic=b[BUILDING_KEYS+['오피스텔코드']].copy();check_basic['_기본코드']=check_basic['오피스텔코드'].map(_clean)
    if check_basic.loc[check_basic['_기본코드'].ne(''),'_기본코드'].duplicated().any():
        raise ValueError('산출 기본정보에 동일한 오피스텔코드가 복수 단지에 배정됐습니다.')
    check_basic=check_basic.merge(audit[BUILDING_KEYS+['오피스텔코드']].rename(columns={'오피스텔코드':'_검수코드'}),on=BUILDING_KEYS,how='left',validate='one_to_one',indicator=True)
    if check_basic['_merge'].ne('both').any() or check_basic['_기본코드'].ne(check_basic['_검수코드'].map(_clean)).any():
        raise ValueError('산출 기본정보와 오피스텔코드 검수 자료가 일치하지 않습니다.')
    if src[BUILDING_KEYS].eq('').any(axis=None):raise ValueError('산출 평형에 단지 원천키가 없습니다.')
    src['_산출행번호']=np.arange(len(src),dtype=np.int64)
    src['_산출코드']=src['오피스텔코드'].map(_clean)
    src['_산출평형키유효']=src['평형'].map(_clean).ne('')
    audit['_검수코드']=audit['오피스텔코드'].map(_clean)
    src=src.merge(audit[BUILDING_KEYS+['_검수코드','코드판정']],on=BUILDING_KEYS,how='left',validate='many_to_one',indicator='_코드연결')
    if src['_코드연결'].ne('both').any() or src['_산출코드'].ne(src['_검수코드']).any():
        raise ValueError('평형과 코드 검수 원천키/코드가 일치하지 않습니다. 기존 DB와 연결하지 않습니다.')
    normalized=db[UNIT_KEYS].apply(lambda col:col.map(_clean))
    if normalized['오피스텔코드'].eq('').any() or normalized['평형'].eq('').any() or normalized.duplicated(UNIT_KEYS).any():
        raise ValueError('기존 DB에 빈 키 또는 중복 키가 있어 보존 시험을 중단합니다.')
    d=normalized.copy();d['_DB행번호']=np.arange(len(db),dtype=np.int64)
    for col in ['분양세대수','계약면적','전용면적']:d[col]=db[col].values
    company_codes=company_basic['오피스텔코드'].map(_clean)
    if company_codes.eq('').any() or company_codes.duplicated().any():raise ValueError('DB 기본정보의 오피스텔코드가 비어 있거나 중복됩니다.')
    company_set=set(company_codes)
    # 코드가 같은 것만으로는 기존 단지로 판정하지 않는다. 코드 발급 검수 결과도 확인한다.
    existing=src['코드판정'].eq('회사 DB 기존코드')&src['_산출코드'].isin(company_set)
    stale=src['코드판정'].eq('회사 DB 기존코드')&~src['_산출코드'].isin(company_set)
    if stale.any():raise ValueError('기존 코드로 판정한 단지가 현재 P_OTEL에 없습니다. 새로 대조해야 합니다.')
    for frame in (src,d):
        frame['_세대수키']=frame['분양세대수'].map(lambda x:str(_positive_decimal(x).normalize()) if _positive_decimal(x) is not None else '')
        frame['_계약숫자']=pd.to_numeric(frame['계약면적'],errors='coerce')
    left=src[existing&src['_산출평형키유효']&src['_세대수키'].ne('')&src['_계약숫자'].gt(0)&np.isfinite(src['_계약숫자'])][['_산출행번호','_산출코드','_세대수키','_계약숫자','계약면적']]
    right=d[d['_세대수키'].ne('')&d['_계약숫자'].gt(0)&np.isfinite(d['_계약숫자'])][['_DB행번호','오피스텔코드','_세대수키','_계약숫자','계약면적']]
    edges=left.merge(right,left_on=['_산출코드','_세대수키'],right_on=['오피스텔코드','_세대수키'],suffixes=('_산출','_DB'))
    edges=edges[(edges['_계약숫자_산출']-edges['_계약숫자_DB']).abs().le(0.010000001)].copy()
    # 경계 포함 여부를 Decimal로 최종 판단하여 소수점 부동오차를 방지한다.
    if len(edges):
        exact=[abs(Decimal(_clean(a))-Decimal(_clean(b)))<=Decimal('0.01') for a,b in zip(edges['계약면적_산출'],edges['계약면적_DB'])]
        edges=edges.loc[exact].copy()
    sl=edges.groupby('_산출행번호').size();dl=edges.groupby('_DB행번호').size()
    one=edges[edges['_산출행번호'].map(sl).eq(1)&edges['_DB행번호'].map(dl).eq(1)][['_산출행번호','_DB행번호']].copy()
    if one['_산출행번호'].duplicated().any() or one['_DB행번호'].duplicated().any():raise AssertionError('양방향 유일 조건 위반')
    pair=one.merge(src,on='_산출행번호',validate='one_to_one').merge(d[['_DB행번호']+UNIT_KEYS+['분양세대수','계약면적','전용면적']],on='_DB행번호',validate='one_to_one',suffixes=('_산출','_DB'))
    ev=pd.to_numeric(pair['전용면적_산출'],errors='coerce');dv=pd.to_numeric(pair['전용면적_DB'],errors='coerce')
    comparable=ev.gt(0)&dv.gt(0)&np.isfinite(ev)&np.isfinite(dv)
    pair['전용면적검수']=np.select([~comparable,(ev-dv).abs().le(dv*.01+1e-9)],['결측·0','1% 이내'],default='1% 초과')
    pair['대응상태']='양쪽 유일 후보·자동반영 안 함'
    src['후보수']=src['_산출행번호'].map(sl).fillna(0).astype(int)
    source_map=pair.set_index('_산출행번호')
    src['전용면적검수']=src['_산출행번호'].map(source_map['전용면적검수']).fillna('')
    src['연결후보_DB평형']=src['_산출행번호'].map(source_map['평형_DB']).fillna('')
    src['연결후보_DB평형타입']=src['_산출행번호'].map(source_map['평형타입_DB']).fillna('')
    selected=src['_산출행번호'].isin(set(one['_산출행번호']))
    src['평형처리분류']=np.select([selected&src['전용면적검수'].eq('1% 이내'),selected,~src['_산출평형키유효'],existing,
                                  src['코드판정'].eq('기발급 코드 재사용')],
                                 ['기존DB 일대일 대응 후보','일대일 후보·전용면적 추가확인','산출 평형키 누락 보류','기존 단지 미연결 보류','기존DB 외 단지 평형 보류'],default='단지코드 등 보류')
    src['값반영여부']='미반영'
    # 부모 단지가 새 기본정보 산출에 없으면 재구축시 참조 무결성이 깨질 수 있으므로 표시한다.
    new_codes=set(b['오피스텔코드'].map(_clean))-{''}
    orphan=d[~d['오피스텔코드'].isin(new_codes)].copy()
    metrics={'DB평형_보존':len(db),'DB평형_칼럼수':len(db.columns),'DB평형_키중복':int(normalized.duplicated(UNIT_KEYS).sum()),
             '산출평형':len(src),'일대일_대응후보':len(pair),'후보_전용1퍼이내':int(pair['전용면적검수'].eq('1% 이내').sum()),
             '산출평형_분류':src['평형처리분류'].value_counts().to_dict(),
             '원본DB평형_산출기본정보부모없음_행수':len(orphan),'원본DB평형_산출기본정보부모없음_단지수':orphan['오피스텔코드'].nunique(),
             '원본DB평형_현재P_OTEL부모없음_행수':int((~d['오피스텔코드'].isin(company_set)).sum()),
             '후보자동반영':0,'신규평형자동추가':0,
             '주의':'기존 DB 값은 그대로 보존. 산출 기본정보에 없는 부모 단지는 별도 표시. 출력은 DB 적재용이 아닌 검수용.'}
    if len(src)!=sum(metrics['산출평형_분류'].values()) or len(pair)!=len(one):raise AssertionError('산출 행수 보전 검증 실패')
    return db,src,pair,orphan,metrics

def build_for_run(folder, company_basic=None, company_flats=None):
    """전국 실행 결과를 받아 파일만 생성한다. DB 테이블에는 쓰지 않는다."""
    folder=Path(folder).resolve()
    for filename in ['오피스텔_기본정보_전국8.parquet','오피스텔_평형정보_전국8.parquet','오피스텔코드_연결발급_검수.csv']:
        if not (folder/filename).is_file():raise FileNotFoundError(f'필수 전국 결과 없음: {folder/filename}')
    if (company_basic is None)!=(company_flats is None):raise ValueError('DB 단지와 평형 스냅샷은 함께 지정해야 합니다.')
    if company_basic is None:company_basic,company_flats=load_company_snapshot()
    basic=pd.read_parquet(folder/'오피스텔_기본정보_전국8.parquet')
    flats=pd.read_parquet(folder/'오피스텔_평형정보_전국8.parquet')
    audit=pd.read_csv(folder/'오피스텔코드_연결발급_검수.csv',dtype=str,keep_default_na=False,encoding='utf-8-sig')
    db,src,pair,orphan,stats=prepare(flats,basic,audit,company_basic,company_flats)
    out=folder/'평형보존_검수'/('검수_'+datetime.now(ZoneInfo('Asia/Seoul')).strftime('%Y%m%d_%H%M%S')+'_'+uuid4().hex[:8]);out.mkdir(parents=True,exist_ok=False)
    # 원본 DB 값은 조회 스냅샷 그대로 유지한다. SQL 타입 자체는 텍스트 스냅샷이다.
    path=out/'P_OTELSUB_기존DB보존_검수용.parquet';db.to_parquet(path,index=False)
    assert_frame_equal(db,pd.read_parquet(path),check_dtype=True,check_exact=True)
    pair.astype(str).to_parquet(out/'평형_일대일대응후보.parquet',index=False)
    held=src[src['평형처리분류'].ne('기존DB 일대일 대응 후보')].copy()
    held.drop(columns=['_코드연결']).astype(str).to_parquet(out/'평형_보류목록.parquet',index=False)
    columns=['_산출행번호']+BUILDING_KEYS+['_산출코드','평형','평형타입','분양세대수','전용면적','공급면적','계약면적','코드판정','평형처리분류','후보수','전용면적검수','연결후보_DB평형','연결후보_DB평형타입','값반영여부']
    columns=[c for c in columns if c in src.columns]
    src[columns].to_csv(out/'평형_전체분류.csv',index=False,encoding='utf-8-sig')
    held[columns].to_csv(out/'평형_보류목록.csv',index=False,encoding='utf-8-sig')
    orphan.to_csv(out/'기존평형_산출기본정보부모없음.csv',index=False,encoding='utf-8-sig')
    stats.update({'검수시각':datetime.now(ZoneInfo('Asia/Seoul')).isoformat(timespec='seconds'),'검수경로':str(out),
                  'DB저장형식':'읽기전용 DB값의 문자열 스냅샷. 원 DB SQL 자료형까지 보존한 적재 파일은 아님.',
                  '원본산출경로':str(folder),'원본산출파일변경':False})
    (out/'검수요약.json').write_text(json.dumps(stats,ensure_ascii=False,indent=2),encoding='utf-8')
    return stats
