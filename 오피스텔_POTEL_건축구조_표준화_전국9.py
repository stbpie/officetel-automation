"""P_OTEL 건축구조를 회사에서 사용하는 단일 구분값으로 정리한다.

건축물대장의 구조 코드명을 우선하며, 뒤에 붙은 기타구조는 판단 근거로
보존하되 주구조를 임의로 바꾸지 않는다. 분류 불명은 기타로 구분한다.
"""
import re
import pandas as pd

ALIASES={
 '철근콘크리트':'철근콘크리트','철근콘크리트구조':'철근콘크리트','철근콘크리트조':'철근콘크리트',
 '철골철근콘크리트':'철골철근콘크리트','철골철근콘크리트구조':'철골철근콘크리트','철골철근콘크리트조':'철골철근콘크리트',
 '철골':'철골','철골구조':'철골','철골조':'철골','일반철골구조':'철골','경량철골구조':'철골',
 '기타':'기타',
}
def classify(value):
 if value is None or pd.isna(value):return ''
 text=str(value).strip()
 if not text or text.lower() in {'none','nan','null','<na>'}:return ''
 # 슬래시 앞은 기존 산출 로직에서 구조_코드_명, 뒤는 기타_구조이다.
 # 다수 동의 주구조가 혼재하면 한 구조라고 단정하지 않는다.
 primary=text.split(' / ',1)[0].strip()
 return ALIASES.get(primary,'기타')

def apply(basic):
 if '건축구조' not in basic:raise ValueError('기본정보 건축구조 칼럼 누락')
 out=basic.copy();out['건축구조']=basic['건축구조'].map(classify)
 keys=[c for c in ['관리_건축물대장_pk','대장_종류_코드_명','오피스텔코드','오피스텔명'] if c in basic]
 audit=basic[keys].copy();audit['건축구조_표준화전']=basic['건축구조'];audit['건축구조_표준화후']=out['건축구조']
 audit['변경여부']=audit['건축구조_표준화전'].fillna('').astype(str).str.strip().ne(audit['건축구조_표준화후'])
 assert set(out['건축구조'].unique())<={'','철근콘크리트','철골철근콘크리트','철골','기타'}
 pd.testing.assert_frame_equal(basic.drop(columns=['건축구조']),out.drop(columns=['건축구조']))
 return out,audit
