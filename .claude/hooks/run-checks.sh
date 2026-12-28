#!/bin/bash
# Stop 훅: 커밋하지 않은 코드 변경이 있으면 검사를 돌리고, 실패하면 한 번 되돌려 보낸다.
input=$(cat)
cd "$CLAUDE_PROJECT_DIR" || exit 0
# 이미 한 번 되돌려 보냈다면 종료를 허용한다.
grep -Eq '"stop_hook_active"[[:space:]]*:[[:space:]]*true' <<<"$input" && exit 0

paths=('*.py' src/config .flake8 layers/shared/requirements.txt)
[ -z "$(git status --porcelain -uall -- "${paths[@]}")" ] && exit 0

# 마지막으로 통과한 변경과 내용이 같으면 다시 돌리지 않는다.
stamp="$(git rev-parse --absolute-git-dir)/claude-checks-passed"
state=$({
  git rev-parse HEAD
  git diff HEAD -- "${paths[@]}"
  git ls-files -oz --exclude-standard -- "${paths[@]}" | while IFS= read -r -d '' f; do echo "$f"; git hash-object -- "$f"; done
} | git hash-object --stdin)
[ "$(cat "$stamp" 2>/dev/null)" = "$state" ] && exit 0

skip() { printf '{"systemMessage": "%s"}\n' "$1"; exit 0; }

# 필요한 패키지가 모두 있는 파이썬을 찾는다. Scripts는 Windows 가상환경의 경로다.
PY=
for p in .venv/bin/python .venv/Scripts/python.exe python3 python; do
  "$p" -c 'import flake8, pytest, boto3' 2>/dev/null && PY=$p && break
done
[ -n "$PY" ] || skip "검사에 필요한 파이썬 패키지가 없어 자동 검사를 건너뛰었습니다. CLAUDE.md의 준비 명령을 실행하세요."
run_checks() { "$PY" -m flake8 src/ tests/ && "$PY" -m pytest tests/unit/ -q --tb=short; }

if ! output=$(run_checks 2>&1); then
  {
    echo "검사가 실패했습니다. 원인을 확인하고 코드를 고치세요. 테스트는 삭제하거나 완화하지 마세요."
    tail -n 40 <<<"$output"
  } >&2
  exit 2
fi
echo "$state" > "$stamp"
