"""전국 산출 평형의 최종 면적값을 회사 DB의 DECIMAL 자릿수에 맞춘다.

기존 DB를 수정하지 않는다. 평형은 계약면적 반올림 전에 산출된 값을 보존한다.
"""
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP, ROUND_FLOOR
import pandas as pd

AREA_SCALES={'전용면적':4,'공용면적':4,'공급면적':4,'기타공용면적':4,'주차장면적':4,'계약면적':2,'주택형':4}
BASIC_AREA_COLUMNS=('토지총면적','건축면적','연면적','건폐율','용적률')
KEYS=['관리_건축물대장_pk','대장_종류_코드_명','오피스텔코드','평형','평형타입']

def _decimal(value):
    if value is None or pd.isna(value) or str(value).strip()=='':return None
    try:result=Decimal(str(value).strip().replace(',',''))
    except (InvalidOperation,ValueError):raise ValueError('면적값을 숫자로 변환할 수 없습니다')
    if not result.is_finite():raise ValueError('유한하지 않은 면적값')
    return result

def _format_area(value,scale):
    number=_decimal(value)
    if number is None:return None
    try:rounded=number.quantize(Decimal(1).scaleb(-scale),rounding=ROUND_HALF_UP)
    except InvalidOperation as error:raise ValueError('DB 면적 저장 자릿수를 초과합니다') from error
    limit=Decimal(10)**(8 if scale==2 else 11)
    if abs(rounded)>=limit:raise ValueError('DB 면적 저장 범위를 초과합니다')
    return format(rounded,f'.{scale}f')

def _pyeong(value):
    number=_decimal(value)
    if number is None:return ''
    return str(int((number*Decimal(121)/Decimal(400)).to_integral_value(rounding=ROUND_FLOOR))).zfill(5)

def align_basic(basic):
    """P_OTEL의 DECIMAL(10,2) 면적·비율만 반올림한다."""
    missing=set(BASIC_AREA_COLUMNS)-set(basic.columns)
    if missing:raise ValueError('기본정보 DB 자릿수 변환에 필요한 칼럼 누락: '+str(sorted(missing)))
    out=basic.copy()
    for col in BASIC_AREA_COLUMNS:
        def convert(value):
            formatted=_format_area(value,2)
            return float(formatted) if formatted is not None else None
        try:out[col]=basic[col].map(convert)
        except ValueError as error:raise ValueError(f'{col} 자릿수 변환 실패: {error}') from error
    pd.testing.assert_frame_equal(basic.drop(columns=list(BASIC_AREA_COLUMNS)),out.drop(columns=list(BASIC_AREA_COLUMNS)))
    return out

def align(flats):
    required=set(AREA_SCALES)|set(KEYS)
    missing=required-set(flats.columns)
    if missing:raise ValueError('DB 면적 자릿수 변환에 필요한 칼럼 누락: '+str(sorted(missing)))
    out=flats.copy()
    audit=flats[KEYS].copy()
    audit['계약면적_변환전']=flats['계약면적'].copy()
    for col,scale in AREA_SCALES.items():
        try:out[col]=flats[col].map(lambda v:_format_area(v,scale))
        except ValueError as error:raise ValueError(f'{col} 자릿수 변환 실패: {error}') from error
    audit['계약면적_변환후']=out['계약면적']
    audit['저장계약면적기준_평형']=out['계약면적'].map(_pyeong)
    audit['평형차이']=[bool(expected and pd.notna(p) and str(p).strip() and str(p).strip().zfill(5)!=expected) for p,expected in zip(flats['평형'],audit['저장계약면적기준_평형'])]
    pd.testing.assert_frame_equal(flats.drop(columns=list(AREA_SCALES)),out.drop(columns=list(AREA_SCALES)))
    assert len(out)==len(flats)==len(audit)
    return out,audit
