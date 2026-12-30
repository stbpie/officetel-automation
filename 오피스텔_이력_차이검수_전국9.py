"""산출물과 현재 DB 차이를 검수하고 기존 행을 이력 후보로 보존한다. DB에 쓰지 않는다."""
from pathlib import Path
from decimal import Decimal, InvalidOperation
from datetime import datetime
from zoneinfo import ZoneInfo
import json
import re
import unicodedata

import pandas as pd
import pymysql
import 오피스텔코드_부여_전국8 as codes

HISTORY_SOURCE = Path.home() / 'Downloads' / 'moduintra.`p_otel_이력`.csv'
NUMERIC = {'토지총면적','건축면적','연면적','건폐율','용적률','총세대수','승강기수','주차대수','평당관리비',
           'co1','co2','co3','co5','co6','단지수'}
KEYS = codes.KEYS


def load_company_full():
    n = json.loads((codes.ROOT / '오피스텔대체최종_인천6.ipynb').read_text(encoding='utf8'))
    s = ''.join(n['cells'][3]['source']); s = s[s.index('def read_mysql_table'):s.index('def filter_incheon_building_df')]
    args = {}
    for k in ('host','port','user','password','database','charset'):
        m = re.search(r'\b' + k + r'\s*=\s*(?:"([^"]*)"|\'(.*?)\'|(\d+))', s)
        if m: args[k] = next(x for x in m.groups() if x is not None)
    if 'port' in args: args['port'] = int(args['port'])
    with pymysql.connect(**args, connect_timeout=10, read_timeout=60, autocommit=False) as con:
        with con.cursor() as cur:
            cur.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ')
            cur.execute('START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY')
            cur.execute('SELECT * FROM `moduintra`.`p_otel`')
            df = pd.DataFrame(cur.fetchall(), columns=[x[0] for x in cur.description])
        con.rollback()
    return df


def normal(value, numeric=False):
    if value is None or pd.isna(value): return ''
    text = unicodedata.normalize('NFKC', str(value)).strip()
    if not text: return ''
    if numeric:
        try:
            v = Decimal(text.replace(',', ''))
            if v.is_finite(): return '0' if v == 0 else str(v.normalize())
        except InvalidOperation:
            pass
    return text


def build_for_run(folder, history_file=HISTORY_SOURCE):
    folder = Path(folder).resolve()
    basic = pd.read_parquet(folder / '오피스텔_기본정보_전국8.parquet')
    audit = pd.read_csv(folder / '오피스텔코드_연결발급_검수.csv', dtype=str, encoding='utf-8-sig', keep_default_na=False)
    previous = pd.read_csv(history_file, dtype=str, encoding='utf-8-sig', keep_default_na=False, low_memory=False)
    db = load_company_full()
    if list(previous.columns[:2]) != ['변경일시', '변경아이디'] or list(previous.columns[2:]) != list(db.columns):
        raise ValueError('현재 P_OTEL과 이력 원천의 스키마 또는 칼럼 순서가 다릅니다')
    if any(c not in basic.columns for c in db.columns):
        raise ValueError('산출물에 DB 칼럼이 없습니다')
    for x in (basic, audit, db): x['오피스텔코드'] = x['오피스텔코드'].map(codes.clean)
    if basic['오피스텔코드'].duplicated().any() or db['오피스텔코드'].duplicated().any():
        raise ValueError('기본정보 또는 DB 오피스텔코드가 중복됩니다')
    prior_codes = set(audit.loc[audit['코드판정'].eq('회사 DB 기존코드'), '오피스텔코드'])
    eligible = basic[basic['오피스텔코드'].isin(prior_codes)].copy()
    pairs = eligible.merge(db, on='오피스텔코드', suffixes=('_산출','_DB'), how='left', indicator=True, validate='one_to_one')
    missing = pairs[pairs['_merge'].eq('left_only')].copy()
    pairs = pairs[pairs['_merge'].eq('both')].copy()
    # 주소를 기준으로 연결했던 DB 행이 이후 다른 단지로 바뀐 경우 이력 후보에서 제외한다.
    def same_address(r):
        return (codes.city(r['도시_산출']) == codes.city(r['도시_DB']) and
                codes.compact(r['읍면동_산출']) == codes.compact(r['읍면동_DB']) and
                bool(codes.lot(r['번지_산출'])) and codes.lot(r['번지_산출']) == codes.lot(r['번지_DB']))
    address_ok = pairs.apply(same_address, axis=1)
    uncertain = pairs.loc[~address_ok].copy()
    pairs = pairs.loc[address_ok].copy()
    detail = []
    cols = [x for x in db.columns if x != '오피스텔코드']
    for col in cols:
        left = pairs[col+'_산출'].map(lambda x: normal(x, col in NUMERIC))
        right = pairs[col+'_DB'].map(lambda x: normal(x, col in NUMERIC))
        diff = left.ne(right)
        if not diff.any(): continue
        sub = pd.DataFrame({'오피스텔코드':pairs.loc[diff,'오피스텔코드'],
                            '오피스텔명_DB':pairs.loc[diff,'오피스텔명_DB'], '칼럼명':col,
                            'DB_기존값':pairs.loc[diff,col+'_DB'].map(codes.clean),
                            '산출값':pairs.loc[diff,col+'_산출'].map(codes.clean),
                            '차이구분': ['산출 결측' if not x and y else ('DB 결측' if x and not y else '양쪽 값 다름')
                                      for x,y in zip(left[diff],right[diff])]})
        detail.append(sub)
    changes = pd.concat(detail, ignore_index=True) if detail else pd.DataFrame(columns=['오피스텔코드','오피스텔명_DB','칼럼명','DB_기존값','산출값','차이구분'])
    selected = set(changes['오피스텔코드'])
    oldrows = db[db['오피스텔코드'].isin(selected)].copy()
    if len(oldrows) != len(selected): raise ValueError('이력 후보와 DB 행 개수가 다릅니다')
    # 실제 변경이 일어나지 않았으므로 변경일시·변경아이디를 생성하지 않는다.
    oldrows.insert(0, '변경아이디', '')
    oldrows.insert(0, '변경일시', '')
    combined = pd.concat([previous, oldrows], ignore_index=True)
    if len(combined) != len(previous) + len(oldrows): raise AssertionError('이력 행 수 불일치')
    out = folder / 'P_OTEL_이력_차이검수'; out.mkdir(parents=True, exist_ok=True)
    previous.to_csv(out/'01_기존이력_저장본.csv', index=False, encoding='utf-8-sig')
    oldrows.to_csv(out/'02_이력추가후보_변경전DB행.csv', index=False, encoding='utf-8-sig')
    combined.to_csv(out/'03_기존이력_및_추가후보_검수용.csv', index=False, encoding='utf-8-sig')
    changes.to_csv(out/'04_단지별_칼럼차이.csv', index=False, encoding='utf-8-sig')
    col_stats = changes.groupby(['칼럼명','차이구분']).size().rename('건수').reset_index() if len(changes) else pd.DataFrame(columns=['칼럼명','차이구분','건수'])
    col_stats.to_csv(out/'05_칼럼별_차이건수.csv', index=False, encoding='utf-8-sig')
    pd.concat([missing, uncertain], ignore_index=True).to_csv(out/'06_현재DB_연결보류.csv', index=False, encoding='utf-8-sig')
    summary={'P_OTEL_이력_저장본':len(previous), '산출_기존DB_연결판정':len(eligible), '현재DB와_주소확인_비교단지':len(pairs),
             '현재DB_미존재_보류':len(missing), '주소변경_연결보류':len(uncertain), '차이있는_단지':len(selected),
             '차이없는_단지':len(pairs)-len(selected), '차이칼럼_건수':len(changes),
             '차이구분':changes['차이구분'].value_counts().to_dict(), '기존이력과_후보_합계':len(combined),
             '이력원천':str(Path(history_file).resolve()), '이력원천_수정시각':datetime.fromtimestamp(Path(history_file).stat().st_mtime, ZoneInfo('Asia/Seoul')).isoformat(),
             '비교시점':datetime.now(ZoneInfo('Asia/Seoul')).isoformat(timespec='seconds'),
             '주의':'모든 DB 칼럼 대조. 결측 차이도 포함한 후보이며 DB 갱신 확정·수정 이력이 아님. 기존 이력 CSV는 최신 DB가 아닐 수 있음. 실제 수정 시점의 DB 행과 변경정보로 다시 만들어야 함.', 'DB쓰기':False}
    (out/'검수요약.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2),encoding='utf8')
    print('이력 차이검수:',json.dumps(summary,ensure_ascii=False),flush=True)
    return summary
