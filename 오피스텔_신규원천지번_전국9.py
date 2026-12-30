"""신규 후보의 원천 지번·부속지번을 검토한다. 회사 DB에는 쓰지 않는다."""
from pathlib import Path
import pandas as pd
import 오피스텔코드_부여_전국8 as rules

K=rules.KEYS
NEW={'신규 발급','기발급 코드 재사용'}

def prepare(basic,audit,original,attached_path):
    """기존 판정은 유지한 채 추가 검사와 인입용 정정안을 만든다."""
    a=audit[K+['원천지번','코드판정']].copy()
    x=basic.merge(a,on=K,how='left',validate='one_to_one')
    x=x.merge(original[K+['관련지번_축약전']],on=K,how='left',validate='one_to_one')
    if x[['코드판정','관련지번_축약전']].isna().any().any():raise ValueError('원천 지번 또는 관련지번 검수자료 누락')
    active=x['코드판정'].isin(NEW)
    source=x['원천지번'].map(rules.lot).replace('0','')
    current=x['번지'].map(rules.lot).replace('0','')
    missing=active & source.eq('')
    changed=active & source.ne('') & source.ne(current)
    rows=x.loc[changed].copy()
    lookup={rules.clean(r['관리_건축물대장_pk']):r for r in rows.to_dict('records')}
    if len(lookup)!=len(rows):raise ValueError('지번 재검사 원천 PK 중복')
    accepted={};bad={}
    path=Path(attached_path)
    if not path.is_file():raise FileNotFoundError('건축물대장 부속지번 원천이 없습니다: '+str(path))
    with path.open(encoding='utf-8-sig',newline='') as stream:
        for number,line in enumerate(stream,1):
            fields=line.rstrip('\r\n').split('|')
            if len(fields)!=33:raise ValueError(f'부속지번 {number}행 필드 오류')
            pk=fields[0].strip()
            if pk not in lookup:continue
            row=lookup[pk];pnu=rules.clean(row['PNU']);kind=rules.clean(row['대장_종류_코드_명'])
            parent=''.join(fields[i].strip() for i in (8,9,10,11,12))
            sig,dong,typ,bun,ji=(fields[i].strip() for i in (23,24,25,26,27))
            reason=''
            if len(pnu)!=19 or not pnu.isdigit() or pnu[10] not in ('0','1'):reason='대표 PNU 불명확'
            elif rules.lot(row['원천지번']) != (('산' if pnu[10]=='1' else '')+str(int(pnu[11:15]))+('-'+str(int(pnu[15:19])) if int(pnu[15:19]) else '')):reason='원천 지번과 PNU 불일치'
            elif fields[4].strip()!=kind or parent!=pnu:reason='대장 종류 또는 대표 PNU 불일치'
            elif not(sig.isdigit() and dong.isdigit() and len(sig)==5 and len(dong)==5 and sig+dong==pnu[:10]):reason='부속지번 법정동 불명확'
            elif typ not in ('0','1') or any(fields[i].strip() for i in (28,29,30,31)):reason='부속지번 특수지·블록 확인 필요'
            elif not(bun.isdigit() and ji.isdigit() and 0<int(bun)<=9999 and 0<=int(ji)<=9999):reason='부속지번 본번·부번 불명확'
            else:
                parcel=(typ,int(bun),int(ji))
                if parcel!=(pnu[10],int(pnu[11:15]),int(pnu[15:19])):accepted.setdefault(pk,set()).add(parcel)
            if reason:bad.setdefault(pk,set()).add(reason)
    # 부속 행 자체가 없더라도 원천 지번이 PNU와 다르면 자동 정정하지 않는다.
    for pk,row in lookup.items():
        p=rules.clean(row['PNU']);s=rules.lot(row['원천지번'])
        if len(p)!=19 or not p.isdigit() or p[10] not in ('0','1') or s!=(('산' if p[10]=='1' else '')+str(int(p[11:15]))+('-'+str(int(p[15:19])) if int(p[15:19]) else '')):
            bad.setdefault(pk,set()).add('원천 지번과 대표 PNU 불일치')
    updated=basic.copy();original_new=original.copy(); corrections=[];holds=[]
    related_by_key={(rules.clean(r[K[0]]),rules.clean(r[K[1]])):rules.clean(r['관련지번_축약전']) for r in original.to_dict('records')}
    for row in x.loc[missing].to_dict('records'):
        holds.append({**{k:rules.clean(row[k]) for k in K},'보류사유':'대장 원천 지번 확인 불가(블록·로트 등)'})
    for row in rows.to_dict('records'):
        key=tuple(rules.clean(row[k]) for k in K);pk=key[0]
        if pk in bad:
            holds.append({**dict(zip(K,key)),'보류사유':'원천 부속지번 확인 필요: '+', '.join(sorted(bad[pk]))});continue
        vals=sorted(accepted.get(pk,set()))
        extra=[('산' if typ=='1' else '')+str(bun)+('-'+str(ji) if ji else '') for typ,bun,ji in vals]
        oldrel=related_by_key[key]
        rel=', '.join(([oldrel] if oldrel else [])+extra)
        oldname=rules.clean(row['오피스텔명']);name=oldname
        if rules.compact(oldname)==rules.compact(rules.clean(row['읍면동'])+rules.clean(row['번지'])):name=rules.clean(row['읍면동'])+rules.clean(row['원천지번'])
        mask=(updated[K[0]].map(rules.clean).eq(key[0]) & updated[K[1]].map(rules.clean).eq(key[1]))
        rmask=(original_new[K[0]].map(rules.clean).eq(key[0]) & original_new[K[1]].map(rules.clean).eq(key[1]))
        if mask.sum()!=1 or rmask.sum()!=1:raise ValueError('지번 정정 대상 키 불일치')
        updated.loc[mask,'오피스텔명']=name
        original_new.loc[rmask,'관련지번_축약전']=rel
        corrections.append({**dict(zip(K,key)),'오피스텔코드':rules.clean(row['오피스텔코드']),'기존지번':rules.clean(row['번지']),'원천지번':rules.clean(row['원천지번']),'기존명칭':oldname,'정정명칭':name,'관련지번_축약전':rel})
    columns=K+['오피스텔코드','기존지번','원천지번','기존명칭','정정명칭','관련지번_축약전']
    return updated,original_new,pd.DataFrame(corrections,columns=columns),pd.DataFrame(holds,columns=K+['보류사유'])
