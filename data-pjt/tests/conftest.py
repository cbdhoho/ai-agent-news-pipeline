"""consumer 모듈은 Flink 컨테이너에서 PYTHONPATH=/opt/flink/consumer로 import됩니다. 테스트도 같게 맞춥니다."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "consumer"))
sys.path.insert(0, str(ROOT))
