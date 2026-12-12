# SPDX-License-Identifier: AGPL-3.0-only
"""License and safe public links shared by the Hugging Face card templates."""
import re

LICENSE_METADATA = 'license: agpl-3.0'
LICENSE_SCOPE = 'KAPANET-DEV의 수집·처리·스키마·매니페스트·카드는 AGPL-3.0-only입니다.'
# Frozen wording of already-published stats cards; only for byte-exact recovery/verify.
LICENSE_SCOPE_KAPA = 'KAPA의 수집·처리·스키마·매니페스트·카드는 AGPL-3.0-only입니다.'
MOLIT_TERMS = (
    '원본 국토교통부 실거래가 공공데이터는 원천 이용조건(공공데이터포털 이용허락범위 / 출처 표시)을 따릅니다. '
    '[공공데이터포털 이용정책](https://www.data.go.kr/ugs/selectPortalPolicyView.do)을 확인하세요.'
)
UNOFFICIAL_KO = (
    '> **비공식 프로젝트입니다.** 한국산업인력공단(Q-Net), 국토교통부, 한국감정평가사협회와 무관하며, '
    '이들 기관의 승인·후원을 받지 않았습니다. 공식 정답·법령 해석·감정평가 결과를 보증하지 않으니 '
    '중요한 판단은 원문과 공식 자료로 확인하세요.'
)
UNOFFICIAL_EN = (
    '> *Unofficial project — not affiliated with or endorsed by HRDK (Q-Net), the Ministry of Land, '
    'Infrastructure and Transport (MOLIT), or the Korea Association of Property Appraisers.*'
)


def public_market_repo_id(settings):
    namespace = getattr(settings, 'hf_namespace', None)
    if namespace and settings.hf_visibilities.get('market') == 'public':
        market = settings.hf_repos.get('market')
        if market:
            return f'{namespace}/{market}'
    return None


def market_card_link(repo_id):
    if isinstance(repo_id, str) and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9][A-Za-z0-9_.-]*', repo_id):
        return [f'공개 데이터셋: [{repo_id}](https://huggingface.co/datasets/{repo_id})', '']
    return []
