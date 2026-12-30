"""판정 완료된 신규 인입 후보에서 동일 이름·주소의 동을 구분한다."""
from pathlib import Path
import json
import re
import unicodedata

import pandas as pd
import pyarrow.parquet as pq

ADDRESS=['도시','구시군','구','읍면동','주소상세','번지']
GROUP=ADDRESS+['오피스텔명']

def normalized(value):
    text='' if value is None or pd.isna(value) else str(value)
    return re.sub(r'\s+','',unicodedata.normalize('NFKC',text)).casefold()

def dong_name(value):
    value=unicodedata.normalize('NFKC','' if value is None or pd.isna(value) else str(value)).strip()
    match=re.fullmatch(r'(?:주건축물\s*제\s*)?([0-9]{1,4}|[A-Za-z])\s*동',value,re.I)
    if not match:
        match=re.search(r'\s+([0-9]{1,4}|[A-Za-z])\s*동$',value,re.I)
    return match.group(1).upper()+'동' if match else ''

def apply_dong_names(ready, folder, max_length):
    """입력 데이터는 변경하지 않으며 (변환본, 검수표)를 반환한다."""
    result=ready.copy()
    cols=['오피스텔코드','오피스텔명','변경단지명','관리_건축물대장_pk','대장_동명','처리결과']
    missing=set(GROUP+['오피스텔코드','관리_건축물대장_pk','대장_종류_코드_명'])-set(result.columns)
    if missing:raise ValueError('동명 구분에 필요한 칼럼 없음: '+str(sorted(missing)))
    if not max_length or int(max_length)<1:raise ValueError('오피스텔명 DB 길이를 확인할 수 없습니다')
    temp=result.copy()
    groupcols=[]
    for col in GROUP:
        key='_동명그룹_'+col;temp[key]=temp[col].map(normalized);groupcols.append(key)
    # 주소 필수 요소가 빠진 경우 빈 문자열끼리 같은 주소로 취급하지 않는다.
    valid=temp[['_동명그룹_'+x for x in ['도시','구시군','읍면동','번지','오피스텔명']]].ne('').all(axis=1)
    is_group=temp.groupby(groupcols,dropna=False)['오피스텔코드'].transform('size').gt(1)&valid
    candidates=temp.loc[is_group].copy()
    if candidates.empty:return result,pd.DataFrame(columns=cols)
    candidates['_동원천']=''
    progress=Path(folder)/'진행현황.json'
    if progress.is_file():
        config=json.loads(progress.read_text(encoding='utf-8-sig'))
        for info in config:
            region=info.get('시도','')
            mask=candidates['도시'].map(normalized).eq(normalized(region)) & candidates['대장_종류_코드_명'].map(normalized).eq(normalized('표제부'))
            ids=candidates.loc[mask,'관리_건축물대장_pk'].map(str).tolist()
            if not ids:continue
            path=Path(info.get('대장원천경로',''))/'pyo.parquet'
            if not path.is_file():continue
            source=pq.read_table(path,columns=['관리_건축물대장_PK','동_명칭'],filters=[('관리_건축물대장_PK','in',ids)]).to_pandas().fillna('')
            if source['관리_건축물대장_PK'].duplicated().any():raise ValueError('동명 원천 대장 관리번호 중복')
            mapping=dict(zip(source['관리_건축물대장_PK'].map(str),source['동_명칭']))
            candidates.loc[mask,'_동원천']=candidates.loc[mask,'관리_건축물대장_pk'].map(lambda x:mapping.get(str(x),''))
    rows=[]
    for _, group in candidates.groupby(groupcols,dropna=False,sort=False):
        names=group['_동원천'].map(dong_name)
        status='변경'
        if names.eq('').any() or names.duplicated().any():status='동명 미확인 또는 중복'
        elif group['관리_건축물대장_pk'].map(str).duplicated().any():status='대장 관리번호 중복'
        proposed=[]
        for (_,row),dong in zip(group.iterrows(),names):
            original=str(row['오피스텔명']).strip()
            existing=re.search(r'(?:^|\s)([A-Za-z]|[0-9]{1,4})\s*동$',original,re.I)
            if existing and normalized(existing.group(0))!=normalized(dong):status='기존 동명 충돌'
            proposed.append(original if normalized(original).endswith(normalized(dong)) and dong else original+' '+dong)
        if status=='변경' and any(len(name)>int(max_length) for name in proposed):status='DB 이름 길이 초과'
        for ((idx,row),name) in zip(group.iterrows(),proposed):
            original=str(row['오피스텔명'])
            if status=='변경':result.at[idx,'오피스텔명']=name
            rows.append({'오피스텔코드':row['오피스텔코드'],'오피스텔명':original,'변경단지명':name if status=='변경' else original,'관리_건축물대장_pk':row['관리_건축물대장_pk'],'대장_동명':row['_동원천'],'처리결과':status})
    return result,pd.DataFrame(rows,columns=cols)
