<!-- SPDX-License-Identifier: AGPL-3.0-only -->

- Python daily_run의 checkpoint_publication=True 옵션으로 Layout S 게시 직전 복구 원장을 상태 저장소에 기록한다. 기본값은 꺼짐이며 CLI와 Actions는 그대로다. 모의 staging 커밋 직후 중단해 새 루트에서 복원하고 같은 커밋을 다시 쓰지 않고 활성화하는 경로를 검증했다.
