"""기존 DB 단지의 추가 동 후보를 분류한다. DB 쓰기 또는 코드 발급은 하지 않는다."""
from decimal import Decimal, InvalidOperation
import re
import pandas as pd
import 오피스텔코드_부여_전국8 as m

KEYS=m.KEYS

def _base_name(value):
    return re.sub(r'(?:제?[0-9]+동|[a-z가-하]동|에이동|비동|씨동)$','',m.name(value))

def _dong(value):
    value=m.clean(value).replace(' ','')
    match=re.search(r'(?:제)?([0-9]+|[A-Za-z]|[가나다라마바사아자차카타파하]|에이|비|씨)동$',value)
    return match.group(1).lower() if match else ''

def _lots(row):
    values={m.lot(row['원천지번'])}
    # 블록명 등에 포함된 숫자를 지번으로 잘못 판정하지 않는다.
    for value in re.split(r'[,;/\s]+',m.clean(row['관련지번'])):values.add(m.lot(value))
    return values-{'','0'}

def _number(value):
    try:
        number=Decimal(m.clean(value).replace(',',''))
        return number if number.is_finite() and number>0 else None
    except (InvalidOperation,ValueError):return None

def classify(basic,audit,original):
    """근거가 강한 기존단지 추가 동은 제외, 약하거나 충돌하는 후보는 보류."""
    need=KEYS+['원천지번','동_명칭','도로명_대지_위치','관리_상위_건축물대장_PK']
    missing=set(need)-set(original.columns)
    if missing:raise ValueError('동별 검수용 대장 원천 누락: '+str(sorted(missing)))
    base=basic[KEYS+['관련지번']].copy().fillna('')
    a=audit.merge(original[need].drop(columns='원천지번'),on=KEYS,validate='one_to_one')
    a=a.merge(base,on=KEYS,validate='one_to_one').fillna('')
    a['_city']=a['도시'].map(m.city);a['_gu']=a['구시군'].map(m.compact);a['_dong']=a['읍면동'].map(m.compact)
    a['_name']=a['오피스텔명'].map(_base_name);a['_label']=a['동_명칭'].map(_dong)
    a['_road']=a['도로명_대지_위치'].map(m.compact);a['_lots']=[_lots(row) for _,row in a.iterrows()]
    eligible=a[a['_name'].str.len().ge(4)&a['_label'].ne('')].copy()
    rows=[]
    for _,g in eligible.groupby(['_city','_gu','_dong','_name'],dropna=False):
        db=g[g['코드판정'].eq('회사 DB 기존코드')]
        related_hold=g['코드판정'].eq('보류') & g['코드사유'].eq('관련지번 DB 후보 단지일치·일대일 추가확인')
        new=g[g['코드판정'].isin(['신규 발급','기발급 코드 재사용']) | related_hold]
        if db.empty or new.empty:continue
        for _,n in new.iterrows():
            matches=[]
            for _,d in db.iterrows():
                if n['_label']==d['_label']:continue
                same_parent=bool(n['관리_상위_건축물대장_PK'] and n['관리_상위_건축물대장_PK']==d['관리_상위_건축물대장_PK'])
                road=bool(n['_road'] and n['_road']==d['_road'])
                lots=bool(n['_lots'] & d['_lots'])
                month=m.approval_date_comparison(n['사용승인일_산출'],d['사용승인일_산출'])
                if not (same_parent or road or lots or month=='2개월 이내'):continue
                matches.append((d,same_parent,road,lots,month))
            if not matches:continue
            dbcodes={x[0]['오피스텔코드'] for x in matches}
            strong=[x for x in matches if any(x[1:4])]
            exclude=False
            if len(dbcodes)==1 and len(strong)==1:
                anchor=strong[0][0]
                # 여러 동의 합이 기존 DB 세대수와 같아야 자동 제외한다.
                related=[]
                for _,u in g.iterrows():
                    parent=bool(anchor['관리_상위_건축물대장_PK'] and anchor['관리_상위_건축물대장_PK']==u['관리_상위_건축물대장_PK'])
                    road=bool(anchor['_road'] and anchor['_road']==u['_road'])
                    lot=bool(anchor['_lots'] & u['_lots'])
                    if parent or road or lot:related.append(u)
                numbers=[_number(u['총세대수_산출']) for u in related]
                db_count=_number(anchor['총세대수_DB'])
                exclude=bool(len(related)>=2 and all(x is not None for x in numbers) and db_count is not None and sum(numbers)==db_count)
                if n['코드판정']=='보류':
                    # 기존 보류를 해제할 때는 관련지번 후보가 해당 단지 하나여야 한다.
                    exclude=exclude and m.clean(n['관련DB후보코드'])==m.clean(anchor['오피스텔코드'])
            if n['코드판정']=='보류' and not exclude:continue
            decision='기존 단지 포함·추가 제외' if exclude else '보류'
            names=' | '.join(sorted({m.clean(x[0]['오피스텔명'])+' '+m.clean(x[0]['동_명칭'])+' ('+m.clean(x[0]['오피스텔코드'])+')' for x in matches}))
            reason=('같은 단지 동 후보·동별 세대수 합계가 DB 세대수와 일치' if exclude else '같은 이름·다른 동 기존단지 후보로 단지 포함 여부 확인 필요')
            rows.append({**{k:n[k] for k in KEYS},'동별처리':decision,'동별사유':reason,'동별DB후보':names})
    return pd.DataFrame(rows,columns=KEYS+['동별처리','동별사유','동별DB후보'])
