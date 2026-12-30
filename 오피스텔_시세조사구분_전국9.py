"""오피스텔 시세조사구분 후보 생성. CSV만 생성하며 DB는 변경하지 않는다."""
import csv
import json
import re
from collections import Counter
from datetime import datetime
from pathlib import Path


FIELDS = ['기본정보코드', '공통코드_물건분류', '매매구분', '전세구분', '월세구분', '등록자_사번', '등록일시']


def build(codes, source, output_dir, worker='538', now=None, new_codes=None):
    source = Path(source)
    if not source.is_file():
        raise FileNotFoundError(f'기존 시세조사구분 원천이 없습니다: {source}')
    with source.open(encoding='utf-8-sig', newline='') as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames or not set(FIELDS).issubset(reader.fieldnames):
            raise ValueError('시세조사구분 원천에 필수 칼럼이 없습니다.')
        existing = [row for row in reader if row['공통코드_물건분류'].strip() == 'D']
    counts = Counter(r['기본정보코드'].strip() for r in existing)
    duplicate = [k for k, v in counts.items() if v > 1]
    if duplicate:
        raise ValueError(f'기존 오피스텔코드 중복 {len(duplicate)}건. 원천 확인이 필요합니다.')
    existing_by_code = {r['기본정보코드'].strip(): r for r in existing}
    if new_codes is not None:
        conflicts = set(new_codes) & set(existing_by_code)
        if conflicts:
            raise ValueError(f'신규 단지 코드 {len(conflicts)}건이 시세조사구분 원천과 충돌합니다. 코드 발급부터 다시 실행하세요.')
    clean = [str(c).strip() if c is not None else '' for c in codes]
    invalid = [c for c in clean if not re.fullmatch(r'G\d{14}', c)]
    valid = [c for c in clean if re.fullmatch(r'G\d{14}', c)]
    dup_input = [k for k, v in Counter(valid).items() if v > 1]
    if dup_input:
        raise ValueError(f'산출 오피스텔코드 중복 {len(dup_input)}건. 코드 확정 후 실행하세요.')
    stamp = (now or datetime.now()).strftime('%Y%m%d%H%M%S')
    retained, added = [], []
    for code in valid:
        if code in existing_by_code:
            retained.append({k: existing_by_code[code][k] for k in FIELDS})
        else:
            added.append(dict(zip(FIELDS, [code, 'D', '0', '0', '0', str(worker), stamp])))
    directory = Path(output_dir)
    directory.mkdir(parents=True, exist_ok=True)
    for name, data in [('시세조사구분_전체.csv', retained + added), ('시세조사구분_신규후보.csv', added)]:
        with (directory / name).open('w', encoding='utf-8-sig', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=FIELDS)
            writer.writeheader()
            writer.writerows(data)
    summary = {'대상행': len(clean), '기존유지': len(retained), '신규후보_000': len(added), '코드미확정_보류': len(invalid), '원천파일': str(source.resolve()), 'DB반영': False}
    (directory / '시세조사구분_요약.json').write_text(json.dumps(summary, ensure_ascii=False, indent=2), encoding='utf-8')
    return summary
