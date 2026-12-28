# passroute-crawler

Python 3.12, AWS Lambda 기반 크롤러.

## 명령
- 준비: `pip install -r layers/shared/requirements.txt flake8 pytest`
- 린트: `flake8 src/ tests/`
- 테스트: `pytest tests/unit/ -q`

## 규칙
- Lambda 진입점은 `src/handlers`, 사이트별 크롤러는 `src/crawler/sites`, 저장은 `src/storage`, 공통 기능은 `src/core`에 둔다.
- 조정 가능한 값은 코드에 쓰지 않고 `src/config`의 YAML에 둔다.
- 크롤링 전 robots.txt 확인(`src/crawler/robots_check.py`)을 우회하거나 제거하지 않는다.
- 비밀값은 `src/core/secrets.py`를 통해 Secrets Manager에서 읽는다.

## 완료 기준
- 단위 테스트와 flake8이 통과해야 완료다.
- 기존 테스트를 삭제하거나 완화해서 통과시키지 않는다. 테스트 추가는 괜찮다.
- 버그는 재현하는 실패 테스트를 먼저 작성하고, 실패를 확인한 뒤 최소한으로 고친다.

## 테스트 작성
- 호출 여부보다 결과를 검증한다. 구현을 일부러 망가뜨렸을 때 실패해야 쓸모 있는 테스트다.
- 정상 경로 하나만 쓰지 않고 경계값, 잘못된 입력, 권한 없음, 중복 요청을 먼저 따져 본다.
- Mock은 외부 API처럼 직접 띄울 수 없는 것에만 쓴다.

## CI/CD
- CI(`ci.yml`)는 `main`·`develop` 푸시와 PR에서 자동으로 실행된다. 문서, `.claude/`, `Dockerfile.base`만 바꾼 푸시에서는 실행되지 않는다.
- 배포(`deploy.yml`)와 베이스 이미지 빌드(`build-base.yml`)는 수동으로 실행한다. 사용자가 요청하지 않으면 실행하지 않는다.
- `Dockerfile.base`나 `src/requirements-docker.txt`를 바꿨다면 배포 전에 `build-base.yml`을 먼저 실행해야 한다.

## 커밋
- 형식: `타입: 요약` (feat, fix, refactor, docs, test, chore, build, ci). 요약은 한국어로 쓴다.
- 본문 없이 제목 한 줄, 50자 이내. `Co-Authored-By` 줄과 em dash(—)는 넣지 않는다.

## 이슈와 PR
- 이슈를 먼저 만들고, 브랜치 이름은 `타입/#이슈번호`로 짓는다. (예: `fix/#8`)
- `.github/`의 템플릿을 따른다. 안내 문구는 지우고, 쓸 것이 없는 "(선택)" 항목은 뺀다.
- 라벨은 `bug`, `feature`, `refactor`, `docs`, `test`, `infra` 중에서 고른다.
- 이슈에는 무엇을 왜 하는지 배경 위주로 간단히 쓴다.
- PR에는 무엇을 바꿨고 왜 그렇게 설계했는지 쓴다. base는 `develop`이고 관련 이슈는 `Closes #번호`로 연결한다.

## 보안
- 비밀값, 계정 ID, 서버 주소, 개인 경로를 코드·문서·커밋에 넣지 않는다. 이 레포는 공개되어 있다.
- 개인 설정은 git에서 제외된 `CLAUDE.local.md`와 `.claude/settings.local.json`에 둔다.
