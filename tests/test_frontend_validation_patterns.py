import subprocess
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_frontend_validation_patterns():
    test_file = PROJECT_ROOT / "tests" / "js" / "validation_patterns.test.js"
    result = subprocess.run(
        ["node", "--test", str(test_file)],
        cwd=PROJECT_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        print(result.stdout)
        print(result.stderr)
    assert result.returncode == 0
