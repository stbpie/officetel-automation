from pathlib import Path
import json
import sqlite3
import numpy as np
import pandas as pd
from pyproj import CRS, Transformer


def build_independent(folder):
    ROOT = Path(folder).resolve()
    OUT = ROOT / '선도_이력/카카오좌표_독립검수'
    OUT.mkdir(parents=True, exist_ok=True)
    keys = ['관리_건축물대장_pk', '대장_종류_코드_명']
    basic = pd.read_parquet(ROOT / '오피스텔_기본정보_전국8.parquet').fillna('')
    for c in keys:
        basic[c] = basic[c].astype(str).str.strip()
    if basic.duplicated(keys).any() or basic['오피스텔코드'].duplicated().any():
        raise ValueError('기본정보 단지키 또는 코드 중복')
    target = set(map(tuple, basic[keys].itertuples(index=False, name=None)))
    addresses = []
    for region in json.loads((ROOT / '진행현황.json').read_text(encoding='utf8')):
        folder = Path(region['대장원천경로'])
        for source, kind in [('pyo', '표제부'), ('chongpyo', '총괄표제부')]:
            df = pd.read_parquet(folder / (source + '.parquet'), columns=['관리_건축물대장_PK', '도로명_대지_위치', '대지_위치']).fillna('')
            df['관리_건축물대장_pk'] = df['관리_건축물대장_PK'].astype(str).str.strip()
            wanted = {p for p, k in target if k == kind}
            df = df[df['관리_건축물대장_pk'].isin(wanted)].copy()
            df['대장_종류_코드_명'] = kind
            road = df['도로명_대지_위치'].astype(str).str.strip()
            lot = df['대지_위치'].astype(str).str.strip()
            df['검색주소'] = road.where(road.ne(''), lot)
            addresses.append(df[keys + ['검색주소']])
        print('대장 주소 확인:', region['시도'], flush=True)
    addr = pd.concat(addresses, ignore_index=True).drop_duplicates()
    ambiguous = addr.groupby(keys)['검색주소'].nunique()
    bad = set(ambiguous[ambiguous.gt(1)].index)
    addr = addr[[tuple(x) not in bad for x in addr[keys].itertuples(index=False, name=None)]].drop_duplicates(keys)
    merged = basic[keys + ['오피스텔코드', '오피스텔명']].merge(addr, on=keys, how='left', validate='one_to_one').fillna('')
    with sqlite3.connect('file:' + str((ROOT / '카카오주소_조회캐시.sqlite3').resolve()).replace('\\', '/') + '?mode=ro', uri=True) as con:
        cache = {q: json.loads(p) for q, p in con.execute('SELECT query,payload FROM results')}
    payloads = [cache.get(x) or {} for x in merged['검색주소']]
    merged['카카오_경도'] = pd.to_numeric([v.get('x') for v in payloads], errors='coerce')
    merged['카카오_위도'] = pd.to_numeric([v.get('y') for v in payloads], errors='coerce')
    valid = merged['카카오_경도'].between(124, 132) & merged['카카오_위도'].between(33, 39)
    proj = '+proj=tmerc +lat_0=38 +lon_0=128 +k=0.9999 +x_0=400000 +y_0=600000 +ellps=bessel +towgs84=-115.80,474.99,674.11,1.16,-2.31,-1.63,6.43 +units=m +no_defs'
    t = Transformer.from_crs('EPSG:4326', CRS.from_proj4(proj), always_xy=True)
    x, y = t.transform(merged.loc[valid, '카카오_경도'].to_numpy(), merged.loc[valid, '카카오_위도'].to_numpy())
    merged['산출_X_실수'] = np.nan; merged['산출_Y_실수'] = np.nan
    merged.loc[valid, '산출_X_실수'] = x; merged.loc[valid, '산출_Y_실수'] = y
    merged['산출_X_정수'] = merged['산출_X_실수'].round().astype('Int64')
    merged['산출_Y_정수'] = merged['산출_Y_실수'].round().astype('Int64')
    merged['산출상태'] = np.where(valid, '카카오 좌표 변환 후보', '주소·카카오 좌표 미확보')
    lead = pd.read_excel(Path.home() / 'Downloads' / '선도_P_OTEL.xlsx', dtype=str).fillna('')
    lead = lead[lead['오피스텔코드'].str.fullmatch(r'G\d{14}')].copy()
    if lead['오피스텔코드'].duplicated().any():
        raise ValueError('선도 원천 코드 중복')
    result = merged.merge(lead, on='오피스텔코드', how='left', validate='one_to_one').fillna({'실제좌표X':'', '실제좌표Y':''})
    for c in ['실제좌표X', '실제좌표Y']:
        result['DB_' + c] = pd.to_numeric(result[c], errors='coerce')
    mask = valid & result['DB_실제좌표X'].notna() & result['DB_실제좌표Y'].notna()
    result['거리차이m'] = np.hypot(result['산출_X_실수'] - result['DB_실제좌표X'], result['산출_Y_실수'] - result['DB_실제좌표Y'])
    compare = result[mask].copy()
    result.to_csv(OUT / '단지별_카카오좌표_변환_독립검수.csv', index=False, encoding='utf-8-sig')
    metrics = {'산출대상단지': len(basic), '카카오좌표_확보': int(valid.sum()), '카카오좌표_미확보': int((~valid).sum()),
               '선도저장본_좌표양쪽비교': len(compare), '좌표1m이내': int(compare['거리차이m'].le(1).sum()),
               '좌표10m이내': int(compare['거리차이m'].le(10).sum()), '좌표50m이내': int(compare['거리차이m'].le(50).sum()),
               '좌표100m이내': int(compare['거리차이m'].le(100).sum()), '좌표500m이내': int(compare['거리차이m'].le(500).sum()),
               '거리중앙값m': float(compare['거리차이m'].median()) if len(compare) else None,
               '좌표계': 'TM128 Bessel 7매개변수 가설: 회사 공식 좌표계 확인 전 후보',
               '카카오원천': '10월 전국 산출시 카카오 주소 API 조회 응답 캐시; 기존 DB 좌표 미사용',
               '회사원천': '선도_P_OTEL.xlsx 2026-11-26 저장본; 최신 DB 직접 비교 아님'}
    (OUT / '검수요약.json').write_text(json.dumps(metrics, ensure_ascii=False, indent=2), encoding='utf8')
    print('검수요약', json.dumps(metrics, ensure_ascii=False), flush=True)
    return metrics

if __name__ == '__main__':
    import sys
    if len(sys.argv) != 2:
        raise SystemExit('사용법: python 오피스텔_선도_좌표_전국9.py <완료된 전국 실행 폴더>')
    build_independent(sys.argv[1])
