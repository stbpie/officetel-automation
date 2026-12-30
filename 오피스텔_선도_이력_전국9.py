"""선도 후보와 실제 수정 직전 기본정보 이력을 생성한다. DB 쓰기는 하지 않는다."""
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
import json
import re

import pandas as pd
import 오피스텔코드_부여_전국8 as codes

LEAD_SOURCE = Path.home() / 'Downloads' / '선도_P_OTEL.xlsx'
HISTORY_SOURCE = Path.home() / 'Downloads' / 'moduintra.`p_otel_이력`.csv'
LEAD_COLUMNS = ['오피스텔코드', '실제좌표X', '실제좌표Y']


def build_history_rows(current_rows, history_columns, update_codes=(), worker=None, changed_at=None):
    """수정이 확정된 기존 행만 변경 직전 값으로 복사한다. 신규 등록은 이력 0건."""
    wanted = list(dict.fromkeys(codes.clean(x) for x in update_codes))
    if any(not re.fullmatch(r'G\d{14}', x) for x in wanted):
        raise ValueError('수정 대상 오피스텔코드가 유효하지 않습니다')
    history_columns = list(history_columns)
    if history_columns[:2] != ['변경일시', '변경아이디']:
        raise ValueError('이력 선두 칼럼이 예상과 다릅니다')
    if not wanted:
        return pd.DataFrame(columns=history_columns)
    if not codes.clean(worker):
        raise ValueError('이력 변경아이디를 지정해야 합니다')
    required = history_columns[2:]
    if list(current_rows.columns) != required:
        raise ValueError('현재 P_OTEL 칼럼·순서와 이력 스키마가 다릅니다')
    current = current_rows.copy()
    current['오피스텔코드'] = current['오피스텔코드'].map(codes.clean)
    selected = current[current['오피스텔코드'].isin(wanted)].copy()
    if selected['오피스텔코드'].duplicated().any() or set(selected['오피스텔코드']) != set(wanted):
        raise ValueError('수정 대상이 P_OTEL에 없거나 코드가 중복됩니다')
    stamp = changed_at or datetime.now(ZoneInfo('Asia/Seoul')).strftime('%Y%m%d%H%M%S')
    if not re.fullmatch(r'\d{14}', stamp):
        raise ValueError('변경일시는 YYYYMMDDHHMMSS 형식이어야 합니다')
    selected.insert(0, '변경아이디', codes.clean(worker))
    selected.insert(0, '변경일시', stamp)
    return selected[history_columns]


def build_for_run(folder, lead_file=LEAD_SOURCE, history_file=HISTORY_SOURCE):
    """현재 DB 기존 단지에 대한 저장본과 산출 신규 코드를 구분한다."""
    folder = Path(folder).resolve()
    basic = pd.read_parquet(folder / '오피스텔_기본정보_전국8.parquet')
    audit = pd.read_csv(folder / '오피스텔코드_연결발급_검수.csv', dtype=str, encoding='utf-8-sig').fillna('')
    lead = pd.read_excel(lead_file, dtype=str).fillna('')
    history_cols = list(pd.read_csv(history_file, nrows=0, encoding='utf-8-sig').columns)
    if list(lead.columns) != LEAD_COLUMNS:
        raise ValueError('선도 원천 칼럼·순서가 예상과 다릅니다')
    db = codes.load_company().fillna('')
    db_codes = set(db['오피스텔코드'].map(codes.clean))
    lead['오피스텔코드'] = lead['오피스텔코드'].map(codes.clean)
    valid = lead['오피스텔코드'].str.fullmatch(r'G\d{14}')
    bad = lead.loc[~valid].copy()
    lead = lead.loc[valid].copy()
    if lead['오피스텔코드'].duplicated().any():
        raise ValueError('선도 원천의 오피스텔코드가 중복됩니다')
    orphan = lead.loc[~lead['오피스텔코드'].isin(db_codes)].copy()
    existing = lead.loc[lead['오피스텔코드'].isin(db_codes)].copy()
    output_codes = set(basic['오피스텔코드'].map(codes.clean))
    new = audit.loc[audit['코드판정'].isin(['기발급 코드 재사용', '신규 발급']), '오피스텔코드'].map(codes.clean)
    new = [x for x in new if x in output_codes]
    if len(set(new)) != len(new) or any(not re.fullmatch(r'G\d{14}', x) for x in new):
        raise ValueError('신규 후보 오피스텔코드 누락·중복')
    conflicts = sorted(set(new) & db_codes)
    if conflicts:
        raise ValueError(f'신규 후보 코드가 현재 P_OTEL에 존재합니다: {len(conflicts)}개')
    independent_file = folder / '선도_이력/카카오좌표_독립검수/단지별_카카오좌표_변환_독립검수.csv'
    if not independent_file.is_file():
        raise FileNotFoundError('카카오 좌표 독립 산출 및 검수를 먼저 실행해야 합니다: ' + str(independent_file))
    independent = pd.read_csv(independent_file, dtype=str, encoding='utf-8-sig').fillna('')
    if independent['오피스텔코드'].duplicated().any():
        raise ValueError('카카오 좌표 독립 산출의 오피스텔코드 중복')
    source_coordinates = independent.set_index('오피스텔코드')
    missing = set(new) - set(source_coordinates.index)
    if missing:
        raise ValueError(f'신규 단지의 카카오 좌표 검수 결과가 없습니다: {len(missing)}건')
    existing_lead_codes = set(existing['오피스텔코드'])
    # 회사 P_OTEL에 있더라도 선도 원천에 빠진 단지는 산출 좌표를 채운다.
    add_codes = [codes.clean(x) for x in basic['오피스텔코드'] if codes.clean(x) not in existing_lead_codes]
    missing = set(add_codes) - set(source_coordinates.index)
    if missing:
        raise ValueError(f'선도 미등록 단지의 카카오 좌표 검수 결과가 없습니다: {len(missing)}건')
    add = pd.DataFrame({'오피스텔코드': add_codes})
    add['실제좌표X'] = [source_coordinates.at[x, '산출_X_정수'] for x in add_codes]
    add['실제좌표Y'] = [source_coordinates.at[x, '산출_Y_정수'] for x in add_codes]
    new_add = add[add['오피스텔코드'].isin(new)].copy()
    existing_db_add = add[~add['오피스텔코드'].isin(new)].copy()
    if not set(existing_db_add['오피스텔코드']).issubset(db_codes):
        raise ValueError('선도 미등록 기존 단지 중 현재 P_OTEL에서 확인되지 않는 코드가 있습니다')
    combined = pd.concat([existing, add], ignore_index=True)
    if combined['오피스텔코드'].duplicated().any():
        raise ValueError('선도 최종 후보 코드 중복')
    out = folder / '선도_이력'; out.mkdir(parents=True, exist_ok=True)
    for df, name in ((combined, '선도_P_OTEL_전체후보.csv'), (add, '선도_P_OTEL_추가후보_전체.csv'),
                     (new_add, '선도_P_OTEL_신규후보.csv'), (existing_db_add, '선도_P_OTEL_기존단지_추가후보.csv'),
                     (orphan, '선도_P_OTEL_현재DB미존재_검수.csv'), (bad, '선도_P_OTEL_원천오류_검수.csv')):
        df.to_csv(out / name, index=False, encoding='utf-8-sig')
    # 실행 중 P_OTEL 변경은 없으므로 기존 행을 이력으로 임의 복사하지 않는다.
    history = build_history_rows(pd.DataFrame(), history_cols)
    history.to_csv(out / 'P_OTEL_이력_수정확정후보.csv', index=False, encoding='utf-8-sig')
    summary = {'선도_기존유지': len(existing), '선도_추가후보': len(add), '선도_기존단지_추가후보': len(existing_db_add),
               '선도_신규단지_추가후보': len(new_add), '선도_전체후보': len(combined),
               '선도_추가좌표_양쪽확보': int((add['실제좌표X'].ne('') & add['실제좌표Y'].ne('')).sum()),
               '선도_현재DB미존재_검수': len(orphan), '선도_원천오류_검수': len(bad), '이력_수정확정': len(history),
               '선도_기존DB_직접조회': False, '선도_원천': str(Path(lead_file).resolve()),
               '선도_원천수정시각': datetime.fromtimestamp(Path(lead_file).stat().st_mtime, ZoneInfo('Asia/Seoul')).isoformat(),
               '주의': '신규 좌표는 TM128 7매개변수 변환 가설. 회사 공식 좌표계 확인 필요. 선도 저장본은 최신 DB가 아닐 수 있어 등록 직전 최신 선도와 중복 검사 필요. 이력은 실제 수정 직전 생성.',
               'DB쓰기': False}
    (out / '실행요약.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf8')
    print('선도·이력 후보 생성:', summary, flush=True)
    return summary
