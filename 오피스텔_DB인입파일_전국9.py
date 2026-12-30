"""산출물을 보존하고 신규 DB 인입 후보와 보류 사유를 별도로 만든다.

DB에는 SELECT만 한다. 최신 DB 중복·스키마를 읽을 수 없는 테이블은
인입 파일을 만들지 않고 검수보류로 보낸다. 파일 생성은 DB 적재가 아니다.
"""
from pathlib import Path
from datetime import datetime
from decimal import Decimal, InvalidOperation
from zoneinfo import ZoneInfo
from uuid import uuid4
import json, re, hashlib, time
import pandas as pd
import pymysql
import 오피스텔_평형보존_전국9 as preserving

K=['관리_건축물대장_pk','대장_종류_코드_명']
NEW={'신규 발급','기발급 코드 재사용'}
NULL=r'\N'

def clean(value):
    if value is None or pd.isna(value):return ''
    text=str(value).strip()
    return '' if text.lower() in {'nan','none','null','<na>','nat'} else text

def read_source(path):
    if path.suffix=='.parquet':return pd.read_parquet(path).fillna('')
    return pd.read_csv(path,dtype=str,keep_default_na=False,encoding='utf-8-sig')

def _sha(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for block in iter(lambda:f.read(1024*1024),b''):h.update(block)
    return h.hexdigest()

def verify_traffic_policy(path,data):
    """10분 기준 이전 결과가 인입 후보에 섞이지 않도록 출처와 파일 내용을 확인한다."""
    folder=Path(path).parent
    valid=False
    for marker in [folder/'실행요약.json',folder/'교통정보_10분기준_검증.json']:
        if not marker.is_file():continue
        try:info=json.loads(marker.read_text(encoding='utf-8-sig'))
        except (ValueError,OSError):continue
        if info.get('도보시간기준')=='카카오응답_600초이내' and info.get('신규후보_SHA256')==_sha(path):
            valid=True;break
    if not valid:raise ValueError('교통정보가 카카오 도보 10분 기준으로 검증된 파일인지 확인할 수 없습니다.')
    if '소요시간' not in data.columns:raise ValueError('교통정보 소요시간 칼럼 누락')
    mins=pd.to_numeric(data['소요시간'],errors='coerce')
    if not (mins.notna() & mins.ge(0) & mins.le(10)).all():raise ValueError('도보 10분 초과 또는 소요시간 미확인 행이 있습니다.')

def verify_run_marker(folder):
    marker=folder/'DB인입_판정기준_검증.json'
    if not marker.is_file():raise ValueError('현재 중복·동별 판정 및 소수점 기준으로 재실행한 산출물이 아닙니다. 전국9를 재실행하세요.')
    d=json.loads(marker.read_text(encoding='utf-8'))
    names=['오피스텔_기본정보_전국8.parquet','오피스텔_평형정보_전국8.parquet','오피스텔코드_연결발급_검수.csv']
    if any(d.get('파일',{}).get(name)!=_sha(folder/name) for name in names):raise ValueError('기본·평형 또는 코드판정 파일이 판정 이후 변경됐습니다. 재실행이 필요합니다.')
    root=Path(__file__).resolve().parent
    if d.get('판정코드_SHA256')!=_sha(root/'오피스텔코드_부여_전국8.py') or d.get('동별판정코드_SHA256')!=_sha(root/'오피스텔_기존단지_동구분_전국9.py'):
        raise ValueError('판정 코드가 산출 이후 변경됐습니다. 전국9 재실행이 필요합니다.')
    if d.get('건축구조표준화코드_SHA256')!=_sha(root/'오피스텔_POTEL_건축구조_표준화_전국9.py'):
        raise ValueError('DB 건축구조 표준화 기준을 적용해 전국9를 다시 실행해야 합니다.')
    if d.get('층표준화코드_SHA256')!=_sha(root/'오피스텔_POTEL_층표기_표준화_전국9.py'):
        raise ValueError('DB 연속층 표준화 기준을 적용해 전국9를 다시 실행해야 합니다.')
    if d.get('초과표기코드_SHA256')!=_sha(root/'오피스텔_POTEL_초과표기_전국9.py'):
        raise ValueError('DB 길이 초과 등 표기 기준을 적용해 전국9를 다시 실행해야 합니다.')
    if d.get('신규중복재검사_코드_SHA256')!=_sha(root/'오피스텔_신규중복_추가보류_전국9.py'):
        raise ValueError('신규 단지 중복 추가검사를 적용한 뒤 인입 후보를 생성해야 합니다.')
    if d.get('신규원천지번_코드_SHA256')!=_sha(root/'오피스텔_신규원천지번_전국9.py'):
        raise ValueError('신규 원천지번 사후 검사가 적용된 전국 결과가 필요합니다.')
    if d.get('신규후보간_대장중복_코드_SHA256')!=_sha(root/'오피스텔_신규후보간_대장중복_전국9.py'):
        raise ValueError('신규 후보 간 대장 중복검사를 다시 실행해야 합니다.')
    within=folder/'신규후보간_대장중복_검수.csv'
    if not within.is_file() or d.get('신규후보간_대장중복_검수파일_SHA256')!=_sha(within):raise ValueError('신규 후보 간 대장 중복 검수파일이 없거나 변경됐습니다.')
    sources=d.get('신규후보간_대장원천')
    if not isinstance(sources,list) or any(not Path(x.get('경로','')).is_file() or x.get('SHA256')!=_sha(x['경로']) for x in sources):raise ValueError('신규 후보 간 검사 대장 원천이 없거나 변경됐습니다.')
    correction=folder/'신규원천지번_인입정정_검수.csv'
    if not correction.is_file() or d.get('신규원천지번_검수파일_SHA256')!=_sha(correction):raise ValueError('원천 지번 정정 검수파일이 없거나 변경됐습니다.')
    attached=d.get('신규원천지번_부속원천',{})
    if not attached.get('경로') or not Path(attached['경로']).is_file() or attached.get('SHA256')!=_sha(attached['경로']):raise ValueError('부속지번 원천이 없거나 변경돼 재검사가 필요합니다.')
    if not d.get('신규중복재검사_DB연면적_SHA256'):
        raise ValueError('연면적을 이용한 신규 중복검사를 다시 실행해야 합니다.')
    if d.get('별개단지검수후보_코드_SHA256')!=_sha(root/'오피스텔_별개단지_검수후보_전국9.py'):
        raise ValueError('별개단지 검수 후보 코드가 판정 후 변경돼 재검사가 필요합니다.')
    reviewed=d.get('별개단지검수확인_목록')
    if not reviewed or not Path(reviewed.get('경로','')).is_file() or reviewed.get('SHA256')!=_sha(reviewed['경로']):
        raise ValueError('별개단지 검수확인 목록이 없거나 판정 후 변경돼 중복 재검사가 필요합니다.')
    if d.get('신규중복재검사_검수파일_SHA256')!=_sha(folder/'신규중복_추가검수_전체.csv'):
        raise ValueError('신규 중복 검수 파일이 없거나 변경돼 재검사가 필요합니다.')
    if d.get('신규중복재검사_지도파일_SHA256')!=_sha(folder/'지도_기본정보좌표_오피스텔_전국8.parquet'):
        raise ValueError('신규 중복검사 이후 지도 결과가 변경돼 재검사가 필요합니다.')
    reference=d.get('신규중복재검사_지도원천')
    if reference and (not Path(reference['경로']).is_file() or reference['SHA256']!=_sha(reference['경로'])):
        raise ValueError('신규 중복검사에 사용한 회사 지도 원천이 바뀌어 재검사가 필요합니다.')
    return d

def load_meta(conn,schema,table):
    with conn.cursor() as cur:
        cur.execute('SELECT COLUMN_NAME,DATA_TYPE,COLUMN_TYPE,IS_NULLABLE,COLUMN_DEFAULT,EXTRA,CHARACTER_MAXIMUM_LENGTH,NUMERIC_PRECISION,NUMERIC_SCALE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=%s AND TABLE_NAME=%s ORDER BY ORDINAL_POSITION',(schema,table))
        names=['name','type','column_type','nullable','default','extra','length','precision','scale']
        data=[dict(zip(names,row)) for row in cur.fetchall()]
    if not data:raise PermissionError(f'{schema}.{table} 스키마 조회 불가')
    return data

def load_meta_from_ddl(path, table, expected_primary):
    """사용자가 제공한 SHOW CREATE TABLE에서 컬럼 및 주키를 확인한다."""
    text=Path(path).read_text(encoding='utf-8-sig')
    pattern=r'CREATE\s+TABLE\s+`'+re.escape(table)+r'`\s*\((.*?)\)\s*ENGINE\s*='
    matches=re.findall(pattern,text,re.I|re.S)
    if len(matches)!=1:raise ValueError(table+' DDL이 없거나 중복됩니다')
    block=matches[0]; cols=[]
    for line in block.splitlines():
        m=re.match(r'\s*`([^`]+)`\s+([a-zA-Z]+)(?:\((\d+)(?:\s*,\s*(\d+))?\))?(.*)',line)
        if not m:continue
        name,typ,n,scale,tail=m.groups();typ=typ.lower();precision=None;length=None;numscale=None
        if typ in {'char','varchar'}:length=int(n)
        if typ=='decimal':precision=int(n);numscale=int(scale or 0)
        default=None
        dm=re.search(r'\bDEFAULT\s+([^\s,]+)',tail,re.I)
        if dm:default=dm.group(1)
        coltype=typ+('('+n+(','+scale if scale else '')+')' if n else '')+(' unsigned' if re.search(r'\bunsigned\b',tail,re.I) else '')
        cols.append({'name':name,'type':typ,'column_type':coltype,'nullable':'NO' if re.search(r'\bNOT\s+NULL\b',tail,re.I) else 'YES',
                     'default':default,'extra':'auto_increment' if re.search(r'\bAUTO_INCREMENT\b',tail,re.I) else '',
                     'length':length,'precision':precision,'scale':numscale})
    primary=re.search(r'PRIMARY\s+KEY\s*\(([^)]*)\)',block,re.I)
    actual=re.findall(r'`([^`]+)`',primary.group(1)) if primary else []
    if not cols or actual!=expected_primary:raise ValueError(table+' DDL 칼럼 또는 기본키가 예상과 다릅니다: '+str(actual))
    return cols

def read_db(conn,schema,table,columns=None,where=None):
    cols='*' if columns is None else ','.join('`'+c+'`' for c in columns)
    sql='SELECT '+cols+' FROM `'+schema+'`.`'+table+'`'+(' WHERE '+where if where else '')
    rows=[]
    with conn.cursor(pymysql.cursors.SSCursor) as cur:
        cur.execute(sql);names=[x[0] for x in cur.description]
        while True:
            batch=cur.fetchmany(10000)
            if not batch:break
            rows.extend(tuple(None if v is None else str(v) for v in row) for row in batch)
    return pd.DataFrame(rows,columns=names).fillna('')

def valid_schema(frame,meta):
    """행별 SQL 자료형·길이·범위와 필수값을 검사하며 잘라내지 않는다."""
    reasons=pd.Series('',index=frame.index,dtype='object')
    for spec in meta:
        col=spec['name'];typ=spec['type'].lower();nullable=spec['nullable']=='YES'
        if 'auto_increment' in (spec['extra'] or '').lower():continue
        if col not in frame:
            if not nullable and spec['default'] is None:reasons+='필수칼럼없음:'+col+'; '
            continue
        text=frame[col].map(clean);nonempty=text.ne('')
        if not nullable and spec['default'] is None:reasons.loc[~nonempty]+='필수값없음:'+col+'; '
        if typ in {'varchar','char'} and spec['length'] is not None:
            bad=nonempty & text.str.len().gt(int(spec['length']))
            reasons.loc[bad]+='문자길이초과:'+col+'; '
        if typ in {'int','bigint','smallint','tinyint','mediumint','decimal','float','double'}:
            for i,s in text[nonempty].items():
                try:
                    x=Decimal(s)
                    if not x.is_finite():raise InvalidOperation
                    if typ in {'int','bigint','smallint','tinyint','mediumint'}:
                        bits={'tinyint':8,'smallint':16,'mediumint':24,'int':32,'bigint':64}[typ]
                        lo,hi=(0,2**bits-1) if 'unsigned' in spec['column_type'].lower() else (-2**(bits-1),2**(bits-1)-1)
                        if x!=x.to_integral_value() or x<lo or x>hi:raise ValueError
                    if typ=='decimal':
                        precision=int(spec['precision']); scale=int(spec['scale'])
                        if max(0,-x.normalize().as_tuple().exponent)>scale or abs(x)>=Decimal(10)**(precision-scale):raise ValueError
                except (InvalidOperation,ValueError,OverflowError):reasons.at[i]+='수치형식·범위:'+col+'; '
    return reasons

def add_reason(reasons,mask,message):
    reasons.loc[mask.fillna(False)]+=message+'; '

def write_ready(df,meta,path):
    columns=[x['name'] for x in meta if 'auto_increment' not in (x['extra'] or '').lower()]
    missing=[x for x in columns if x not in df]
    if missing:raise ValueError('최종 인입 칼럼 누락: '+', '.join(missing))
    data=df[columns].copy()
    # NULL과 빈 문자열은 구별한다. SQL 적재 시 \\N을 NULL로 해석해야 한다.
    for spec in meta:
        col=spec['name']
        if col not in data:continue
        if spec['type'].lower() in {'decimal','int','bigint','smallint','tinyint','mediumint','float','double'}:
            data[col]=data[col].map(lambda v:NULL if clean(v)=='' else clean(v))
        else:data[col]=data[col].map(clean)
    data.to_csv(path,index=False,encoding='utf-8-sig',lineterminator='\n')
    assert len(pd.read_csv(path,dtype=str,keep_default_na=False,encoding='utf-8-sig'))==len(data)

def select_paths(folder):
    def latest(pattern):
        files=list(folder.glob(pattern));return max(files,key=lambda p:p.stat().st_mtime) if files else None
    return {
      '지도_기본정보좌표':folder/'지도_기본정보좌표_오피스텔_전국8.parquet',
      'INFO_기본정보_건설회사':folder/'INFO_기본정보_건설회사_오피스텔_전국8.parquet',
      'INFO_기본정보_건설회사브랜드_매핑':folder/'INFO_기본정보_건설회사브랜드_매핑_오피스텔_전국8.parquet',
      '교통소요시간정보':folder/'교통소요시간정보/신규_교통정보_후보.csv',
      '기본정보_시세조사구분':latest('시세조사구분/*/시세조사구분_신규후보.csv'),
      '선도_P_OTEL':folder/'선도_이력/선도_P_OTEL_추가후보_전체.csv',
    }

def build_for_run(folder, reference_dir=None):
    folder=Path(folder).resolve();reference_dir=Path(reference_dir).resolve() if reference_dir else None
    stamp=datetime.now(ZoneInfo('Asia/Seoul')).strftime('%Y%m%d_%H%M%S')+'_'+uuid4().hex[:6]
    for name in ['오피스텔_기본정보_전국8.parquet','오피스텔_평형정보_전국8.parquet','오피스텔코드_연결발급_검수.csv']:
        if not (folder/name).is_file():raise FileNotFoundError('필수 산출물 없음: '+str(folder/name))
    marker=verify_run_marker(folder)
    basic=read_source(folder/'오피스텔_기본정보_전국8.parquet');flats=read_source(folder/'오피스텔_평형정보_전국8.parquet');audit=read_source(folder/'오피스텔코드_연결발급_검수.csv')
    for df in (basic,flats,audit):
        for col in K:df[col]=df[col].map(clean)
    if basic.duplicated(K).any() or audit.duplicated(K).any():raise ValueError('산출 단지 또는 판정 원천키 중복')
    audit=audit[K+['오피스텔코드','코드판정']].rename(columns={'오피스텔코드':'_판정코드'})
    b=basic.merge(audit,on=K,how='left',validate='one_to_one')
    f=flats.merge(audit,on=K,how='left',validate='many_to_one')
    for label,df in [('기본',b),('평형',f)]:
        if df['_판정코드'].isna().any() or (df['오피스텔코드'].map(clean)!=df['_판정코드'].map(clean)).any():raise ValueError(label+'과 코드판정 불일치')
    b=b[b['코드판정'].isin(NEW)].copy();f=f[f['코드판정'].isin(NEW)].copy()
    output_root=folder/'DB인입파일';export=output_root/('검증중_'+stamp);export.mkdir(parents=True,exist_ok=False)
    hold=export/'검수보류';hold.mkdir();summary={'생성시각':stamp,'산출경로':str(folder),'DB쓰기':False,'파일은DB반영전후변동가능':'DB 적재 직전 중복과 회사 코드 발급 동시성을 다시 확인해야 합니다.','테이블':{}}
    with pymysql.connect(**preserving._db_connection_args(),connect_timeout=10,read_timeout=180,autocommit=False) as con:
      with con.cursor() as cur:
        cur.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ');cur.execute('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
      bm=load_meta(con,'moduintra','p_otel');fm=load_meta(con,'moduintra','p_otelsub')
      import 오피스텔코드_부여_전국8 as code_rules
      dbb=read_db(con,'moduintra','p_otel',code_rules.COMPANY_COMPARE_COLUMNS+['연면적']);dbf=read_db(con,'moduintra','p_otelsub',['오피스텔코드','평형','평형타입'])
      if not marker.get('회사DB_판정시점_지문') or code_rules.company_fingerprint(dbb)!=marker['회사DB_판정시점_지문']:
          raise ValueError('단지 판정 이후 회사 P_OTEL의 코드·주소·명칭·세대수 또는 승인일이 변경되어 재판정이 필요합니다.')
      import 오피스텔_신규중복_추가보류_전국9 as duplicate_guard
      if duplicate_guard.area_fingerprint(dbb)!=marker['신규중복재검사_DB연면적_SHA256']:
          raise ValueError('신규 중복 판정 이후 회사 P_OTEL 연면적이 변경되어 재판정이 필요합니다.')
      # 중복검사 후 승인된 신규 단지에만 대장 원천 지번·주소형 이름을 인입용으로 반영한다.
      import 오피스텔_POTEL_초과표기_전국9 as shorten_lists
      correction=read_source(folder/'신규원천지번_인입정정_검수.csv')
      required=set(K+['오피스텔코드','기존지번','원천지번','기존명칭','정정명칭','관련지번_축약전'])
      if not required.issubset(correction.columns) or correction.duplicated(K).any():raise ValueError('원천 지번 정정 검수파일 형식 오류')
      targets=correction.merge(b[K+['오피스텔코드','번지','오피스텔명']],on=K,how='inner',validate='one_to_one',suffixes=('_검수','_현재'))
      if not (targets['오피스텔코드_검수'].map(clean).eq(targets['오피스텔코드_현재'].map(clean)) & targets['기존지번'].map(clean).eq(targets['번지'].map(clean)) & targets['기존명칭'].map(clean).eq(targets['오피스텔명'].map(clean))).all():raise ValueError('지번 정정 검수 당시 단지 정보가 달라졌습니다.')
      index={tuple(clean(r[k]) for k in K):r for r in targets.to_dict('records')}
      for i,row in b.iterrows():
          change=index.get(tuple(clean(row[k]) for k in K))
          if change:
              b.at[i,'번지']=change['원천지번'];b.at[i,'오피스텔명']=change['정정명칭']
              b.at[i,'관련지번']=shorten_lists.shorten(change['관련지번_축약전'],40)[0]
      targets.to_csv(export/'P_OTEL_원천지번_정정검수.csv',index=False,encoding='utf-8-sig')
      summary['P_OTEL_원천지번정정']={'인입검증대상':len(targets),'검수파일':'P_OTEL_원천지번_정정검수.csv'}
      dbcodes=set(dbb['오피스텔코드'].map(clean));dbkeys=set(tuple(map(clean,r)) for r in dbf.itertuples(index=False,name=None))
      br=valid_schema(b,bm);fr=valid_schema(f,fm)
      codes=b['오피스텔코드'].map(clean)
      add_reason(br,~codes.str.fullmatch(r'G\d{14}'),'코드형식오류')
      add_reason(br,codes.duplicated(keep=False),'산출코드중복')
      add_reason(br,codes.isin(dbcodes),'현재P_OTEL코드존재')
      # 검수에서 발견한 기존 단지 중복 의심 건은 동일 코드의 후속 실행에서도 인입하지 않는다.
      manual_hold=Path(__file__).resolve().parent/'오피스텔_중복검수_인입보류.csv'
      if not manual_hold.is_file():raise FileNotFoundError('중복 검수 보류 목록이 없습니다: '+str(manual_hold))
      reviewed_hold=read_source(manual_hold)
      if not {'오피스텔코드','대조DB코드','보류사유','확인근거'}.issubset(reviewed_hold.columns):raise ValueError('중복 검수 보류 목록 칼럼 누락')
      hcodes=reviewed_hold['오피스텔코드'].map(clean)
      if hcodes.duplicated().any() or not hcodes.str.fullmatch(r'G\d{14}').all() or reviewed_hold['보류사유'].map(clean).eq('').any():raise ValueError('중복 검수 보류 목록 형식 오류')
      hold_reasons=dict(zip(hcodes,reviewed_hold['보류사유'].map(clean)))
      for code,reason in hold_reasons.items():add_reason(br,codes.eq(code),'추가중복검수:'+reason)
      summary['중복검수_인입보류목록']={'경로':str(manual_hold),'SHA256':_sha(manual_hold),'목록건수':len(reviewed_hold),'이번신규후보해당':int(codes.isin(set(hcodes)).sum())}
      if reference_dir:
        reserved=[('지도','moduwww.지도_기본정보좌표.csv','기본정보코드','물건분류코드'),
                  ('시세','moduintra.기본정보_시세조사구분.csv','기본정보코드','공통코드_물건분류'),
                  ('선도','moduwww.선도_p_otel.csv','오피스텔코드',None),
                  ('건설회사','moduintra.INFO_기본정보_건설회사.csv','기본코드','공통코드_코드'),
                  ('브랜드','moduintra.INFO_기본정보_건설회사브랜드_매핑.csv','기본코드','공통코드_코드')]
        for label,filename,col,product in reserved:
          path=reference_dir/filename
          if not path.is_file():raise FileNotFoundError('부속 코드 대조 파일 없음: '+str(path))
          ref=read_source(path)
          if col not in ref or (product and product not in ref):raise ValueError('부속 코드 대조 파일 필수 칼럼 없음: '+str(path))
          if product:ref=ref[ref[product].map(clean).eq('D')]
          add_reason(br,codes.isin(set(ref[col].map(clean))),'부속원천코드충돌:'+label)
      fc=f['오피스텔코드'].map(clean);key=f[['오피스텔코드','평형','평형타입']].apply(lambda x:x.map(clean))
      add_reason(fr,key['평형'].eq(''),'평형키공란')
      add_reason(fr,key.duplicated(keep=False),'산출평형키중복')
      add_reason(fr,pd.Series([tuple(r) in dbkeys for r in key.itertuples(index=False,name=None)],index=f.index),'현재P_OTELSUB키존재')
      add_reason(fr,~fc.isin(set(codes)),'신규단지부모없음')
      for col in ['토지총면적','건축면적','연면적','건폐율','용적률','총세대수','승강기수','주차대수']:
          add_reason(br,pd.to_numeric(b[col],errors='coerce').lt(0),'음수값:'+col)
      for col in ['전용면적','공용면적','공급면적','기타공용면적','주차장면적','계약면적','주택형','분양세대수']:
          add_reason(fr,pd.to_numeric(f[col],errors='coerce').lt(0),'음수값:'+col)
      add_reason(fr,pd.to_numeric(f['분양세대수'],errors='coerce').fillna(0).le(0),'평형세대수없음')
      area={c:pd.to_numeric(f[c],errors='coerce') for c in ['전용면적','공용면적','공급면적','기타공용면적','주차장면적','계약면적','주택형']}
      expected=area['전용면적']+area['공용면적']+area['기타공용면적']+area['주차장면적']
      add_reason(fr,(expected-area['계약면적']).abs().gt(.010000001),'계약면적구성불일치')
      add_reason(fr,(area['전용면적']+area['공용면적']-area['공급면적']).abs().gt(.000100001),'공급면적구성불일치')
      add_reason(fr,(area['주택형']-area['계약면적']).abs().gt(.010000001),'주택형계약면적불일치')
      # 평형이 없으면 기본정보만 허용하고, 존재하는 평형에 오류가 있으면 단지도 보류한다.
      bad_flat_codes=set(fc[fr.ne('')])
      add_reason(br,codes.isin(bad_flat_codes),'평형오류동반')
      approved=set(codes[br.eq('')]);add_reason(fr,~fc.isin(approved),'부모단지보류')
      readyb=b[br.eq('')].copy();readyf=f[fr.eq('')].copy()
      # 신규·보류 판정 이후 인입용 단지명만 보완한다. 원본과 중복 판정에는 사용하지 않는다.
      import 오피스텔_신규인입_동명표기_전국9 as dong_display
      name_spec=next((x for x in bm if x['name']=='오피스텔명'),None)
      if not name_spec or name_spec['type'].lower() not in {'char','varchar'}:raise ValueError('오피스텔명 DB 스키마를 확인할 수 없습니다')
      original_readyb=readyb.copy()
      readyb,dong_audit=dong_display.apply_dong_names(readyb,folder,name_spec['length'])
      if not original_readyb.drop(columns=['오피스텔명']).equals(readyb.drop(columns=['오피스텔명'])):raise ValueError('동명 표기 과정에서 단지명 외 자료가 변경되었습니다')
      if valid_schema(readyb,bm).ne('').any():raise ValueError('동명 표기 후 DB 형식 검증 실패')
      dong_audit.to_csv(export/'P_OTEL_동명표기_검수.csv',index=False,encoding='utf-8-sig')
      summary['P_OTEL_동명표기']={'검토행':len(dong_audit),'변경행':int(original_readyb['오피스텔명'].ne(readyb['오피스텔명']).sum()),'검수파일':'P_OTEL_동명표기_검수.csv','기준':'DB 중복 판정과 인입 검증 완료 후 신규 인입파일 단지명만 변경'}
      assert not(set(readyb['오피스텔코드'].map(clean))&dbcodes)
      assert set(readyf['오피스텔코드'].map(clean))<=set(readyb['오피스텔코드'].map(clean))
      for name,allrows,reasons,meta,ready in [('P_OTEL',b,br,bm,readyb),('P_OTELSUB',f,fr,fm,readyf)]:
        write_ready(ready,meta,export/(name+'.csv'))
        blocked=allrows[reasons.ne('')].copy();blocked.insert(0,'보류사유',reasons[reasons.ne('')]);blocked.to_csv(hold/(name+'_보류.csv'),index=False,encoding='utf-8-sig')
        summary['테이블'][name]={'신규판정후보':len(allrows),'인입파일':len(ready),'보류':len(blocked),'기준':'현재 DB 직접 조회 및 DB 스키마 검사'}
      # DB 인입 대상은 신규 P_OTEL에 연결된 부속 행으로 제한한다.
      permitted=approved
      specs={
       '지도_기본정보좌표':('moduwww','지도_기본정보좌표','기본정보코드',['물건분류코드','기본정보코드'],"`물건분류코드`='D'"),
       'INFO_기본정보_건설회사':('moduintra','info_기본정보_건설회사','기본코드',['기본코드','INFO_건설회사_순번','공통코드_코드'],"`공통코드_코드`='D'"),
       'INFO_기본정보_건설회사브랜드_매핑':('moduintra','info_기본정보_건설회사브랜드_매핑','기본코드',['기본코드','INFO_건설회사브랜드_순번','공통코드_코드'],"`공통코드_코드`='D'"),
       '교통소요시간정보':('moduintra','교통소요시간정보','기본정보코드',['매물분류','기본정보코드','노선번호','역번호','출구','이동수단'],"`매물분류`='D'"),
       '기본정보_시세조사구분':('moduintra','기본정보_시세조사구분','기본정보코드',['기본정보코드','공통코드_물건분류'],"`공통코드_물건분류`='D'"),
       '선도_P_OTEL':('moduwww','선도_p_otel','오피스텔코드',['오피스텔코드'],None),
      }
      for name,path in select_paths(folder).items():
        if path is None or not path.is_file():summary['테이블'][name]={'상태':'산출물 없음','인입파일':0};continue
        data=read_source(path);schema,table,parent,keys,where=specs[name]
        try:
          if name=='교통소요시간정보':verify_traffic_policy(path,data)
          meta=load_meta(con,schema,table);dbrows=read_db(con,schema,table,keys,where)
          if not set(keys+[parent]).issubset(data.columns):raise ValueError('산출 파일의 키 칼럼 누락')
          flags=valid_schema(data,meta);dd=data[keys].apply(lambda x:x.map(clean));existing=set(tuple(map(clean,r)) for r in dbrows.itertuples(index=False,name=None))
          add_reason(flags,~data[parent].map(clean).isin(permitted),'부모P_OTEL없음·보류')
          add_reason(flags,dd.duplicated(keep=False),'산출식별키중복')
          add_reason(flags,pd.Series([tuple(r) in existing for r in dd.itertuples(index=False,name=None)],index=data.index),'기존DB행')
          if name in {'INFO_기본정보_건설회사','INFO_기본정보_건설회사브랜드_매핑'}:
            # 기존 단지의 회사·브랜드 연결은 목록 전체를 보존하며 후보를 덧붙이지 않는다.
            add_reason(flags,data[parent].map(clean).isin(set(dbrows[parent].map(clean))),'기존단지연결유지')
          if name=='INFO_기본정보_건설회사브랜드_매핑':
            # 기존 연결이 없는 단지의 신규 브랜드는 사용자가 확정한 F만 인입 후보로 허용한다.
            no_previous=~data[parent].map(clean).isin(set(dbrows[parent].map(clean)))
            add_reason(flags,no_previous & data['작업구분'].map(clean).ne('F'),'신규브랜드작업구분F아님')
          if name=='지도_기본정보좌표':
            x=pd.to_numeric(data['구글좌표X'],errors='coerce');y=pd.to_numeric(data['구글좌표Y'],errors='coerce')
            add_reason(flags,~(x.between(124,132)&y.between(33,39)),'좌표없음·범위오류')
          if name=='선도_P_OTEL':
            x=pd.to_numeric(data['실제좌표X'],errors='coerce');y=pd.to_numeric(data['실제좌표Y'],errors='coerce')
            add_reason(flags,~(x.notna()&y.notna()&x.ne(0)&y.ne(0)),'좌표없음·형식오류')
          if name in {'INFO_기본정보_건설회사','INFO_기본정보_건설회사브랜드_매핑'}:
            master='info_건설회사' if name=='INFO_기본정보_건설회사' else 'info_건설회사브랜드'
            cid='INFO_건설회사_순번' if name=='INFO_기본정보_건설회사' else 'INFO_건설회사브랜드_순번'
            try:
              master_meta=load_meta(con,'moduintra',master);mc=next((v['name'] for v in master_meta if v['name'].lower()=='순번'),None)
              if not mc:raise ValueError('기준표 순번 칼럼 확인 불가')
              master_ids=set(read_db(con,'moduintra',master,[mc])[mc].map(clean));master_source='현재 DB'
            except (pymysql.MySQLError,PermissionError,ValueError):
              masterfile=reference_dir/('moduintra.INFO_건설회사.csv' if master=='info_건설회사' else 'moduintra.INFO_건설회사브랜드.csv') if reference_dir else None
              if masterfile is None or not masterfile.is_file():raise ValueError('기준표 DB 조회 불가 및 원천 파일 없음')
              master_data=read_source(masterfile)
              if '순번' not in master_data:raise ValueError('기준표 파일 순번 없음')
              master_ids=set(master_data['순번'].map(clean));master_source='CSV: '+str(masterfile)+'; 수정시각 '+datetime.fromtimestamp(masterfile.stat().st_mtime,ZoneInfo('Asia/Seoul')).isoformat(timespec='seconds')
            add_reason(flags,~data[cid].map(clean).isin(master_ids),'기준표순번없음')
          ready=data[flags.eq('')];blocked=data[flags.ne('')].copy();blocked.insert(0,'보류사유',flags[flags.ne('')])
          write_ready(ready,meta,export/(name+'.csv'));blocked.to_csv(hold/(name+'_제외및보류.csv'),index=False,encoding='utf-8-sig')
          summary['테이블'][name]={'산출행':len(data),'인입파일':len(ready),'제외및보류':len(blocked),'기준':'현재 DB 직접 조회·키 및 스키마 검증'}
          if name in {'INFO_기본정보_건설회사','INFO_기본정보_건설회사브랜드_매핑'}:summary['테이블'][name]['회사·브랜드 기준표']=master_source
          if name=='선도_P_OTEL':summary['테이블'][name]['좌표기준']='카카오 좌표를 기존 TM128 변환식으로 산출; 회사 공식 좌표계 미확인 상태를 수용'
        except (pymysql.MySQLError,PermissionError,ValueError,KeyError) as e:
          data.to_csv(hold/(name+'_검증불가.csv'),index=False,encoding='utf-8-sig')
          summary['테이블'][name]={'산출행':len(data),'인입파일':0,'상태':'현재 DB 또는 기준표 검증 불가','사유':str(e)}
          # 현재 DB 스키마가 보이지 않으면 최신 CSV와 중복만 대조한 후보를 별도 보류한다.
          fallback={'지도_기본정보좌표':'moduwww.지도_기본정보좌표.csv',
                    '기본정보_시세조사구분':'moduintra.기본정보_시세조사구분.csv',
                    '선도_P_OTEL':'moduwww.선도_p_otel.csv'}
          if reference_dir and name in fallback and (reference_dir/fallback[name]).is_file():
            try:
              snap=read_source(reference_dir/fallback[name]);snapkeys=keys
              if not set(snapkeys+[parent]).issubset(data.columns) or not set(snapkeys).issubset(snap.columns):raise ValueError('키 칼럼 없음')
              if name=='지도_기본정보좌표':snap=snap[snap['물건분류코드'].map(clean).eq('D')]
              if name=='기본정보_시세조사구분':snap=snap[snap['공통코드_물건분류'].map(clean).eq('D')]
              sk=set(tuple(map(clean,r)) for r in snap[snapkeys].itertuples(index=False,name=None))
              dk=data[keys].apply(lambda x:x.map(clean))
              take=data[parent].map(clean).isin(permitted)&~dk.duplicated(keep=False)
              take &= pd.Series([tuple(r) not in sk for r in dk.itertuples(index=False,name=None)],index=data.index)
              if name=='지도_기본정보좌표':
                x=pd.to_numeric(data['구글좌표X'],errors='coerce');y=pd.to_numeric(data['구글좌표Y'],errors='coerce')
                take &= x.between(124,132)&y.between(33,39)
              if name=='선도_P_OTEL':
                x=pd.to_numeric(data['실제좌표X'],errors='coerce');y=pd.to_numeric(data['실제좌표Y'],errors='coerce')
                take &= x.notna()&y.notna()&x.ne(0)&y.ne(0)
              candidate=data[take].copy();candidate.to_csv(hold/(name+'_최신CSV미중복_인입검토.csv'),index=False,encoding='utf-8-sig')
              summary['테이블'][name]['최신CSV_미중복_검토후보']=len(candidate)
              summary['테이블'][name]['주의']='최신 CSV 기준 중복만 대조. 현재 DB 스키마·시점 검증 전 적재 불가.'+(' 선도 좌표계 검증도 필요.' if name=='선도_P_OTEL' else '')
              summary['테이블'][name]['대조CSV_수정시각']=datetime.fromtimestamp((reference_dir/fallback[name]).stat().st_mtime,ZoneInfo('Asia/Seoul')).isoformat(timespec='seconds')
              ddl=reference_dir/'테이블정의.txt'
              if ddl.is_file() and name in {'지도_기본정보좌표','기본정보_시세조사구분','선도_P_OTEL'}:
                ddlkeys=(['기본정보코드','물건분류코드'] if name=='지도_기본정보좌표' else
                         ['기본정보코드','공통코드_물건분류'] if name=='기본정보_시세조사구분' else ['오피스텔코드'])
                snapnorm=snap[ddlkeys].apply(lambda x:x.map(clean))
                if snapnorm.duplicated().any():raise ValueError('최신 CSV 기본키가 중복됩니다')
                offline_meta=load_meta_from_ddl(ddl,table,ddlkeys)
                issues=valid_schema(candidate,offline_meta)
                # 제공된 테이블은 utf8mb3이므로 4바이트 문자는 별도 보류한다.
                for spec in offline_meta:
                  col=spec['name']
                  if col in candidate and spec['type'] in {'varchar','char','text'}:
                    bad=candidate[col].map(clean).map(lambda x:any(ord(ch)>0xffff for ch in x))
                    add_reason(issues,bad,'DB문자셋불가:'+col)
                ready=candidate[issues.eq('')].copy();badrows=candidate[issues.ne('')].copy()
                if len(badrows):badrows.insert(0,'보류사유',issues[issues.ne('')]);badrows.to_csv(hold/(name+'_DDL형식오류.csv'),index=False,encoding='utf-8-sig')
                write_ready(ready,offline_meta,export/(name+'.csv'))
                summary['테이블'][name].update({'인입파일':len(ready),'DDL검증보류':len(badrows),
                    '상태':'제공 DDL·최신 CSV 기준 인입 후보',
                    '주의':'현재 DB 직접 조회가 아니며 CSV 추출 이후 변경 가능. 적재 직전 최신 DB 중복 재확인 필요.',
                    '스키마원천':str(ddl),'스키마_SHA256':_sha(ddl),'대조CSV_SHA256':_sha(reference_dir/fallback[name])})
                if name=='선도_P_OTEL':summary['테이블'][name]['좌표기준']='카카오 좌표를 기존 TM128 변환식으로 산출; 회사 공식 좌표계 미확인 상태를 수용'
            except (ValueError,KeyError) as problem:summary['테이블'][name]['CSV대조오류']=str(problem)
      con.rollback()
    summary['테이블']['P_OTEL_이력']={'인입파일':0,'상태':'기존 P_OTEL 변경이 없으므로 이력 신규 생성 안 함'}
    (export/'검수결과.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2),encoding='utf-8')
    (export/'읽어주세요.txt').write_text('DB에 자동 적재하지 않습니다. CSV의 \\N은 SQL NULL입니다. 실제 적재 직전에 DB 최신 상태·코드 중복·인입 순서·트랜잭션과 누락 테이블을 다시 확인해야 합니다. 검수보류 폴더는 적재 대상이 아닙니다.\n',encoding='utf-8')
    final=output_root/('생성_'+stamp)
    for attempt in range(5):
        try:
            export.rename(final)
            break
        except PermissionError as exc:
            # Windows의 일시적인 파일 잠금만 재시도하고, 해소되지 않으면 실패를 유지한다.
            if getattr(exc,'winerror',None) not in (5,32,33) or attempt==4:raise
            time.sleep(.5*(attempt+1))
    return summary,final
