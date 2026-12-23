"""Validate the offline question file and calculate honest structural coverage."""
import json
from collections import Counter
from pathlib import Path


def main() -> None:
    path = Path(__file__).parent / "golden" / "questions.jsonl"
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    ids = [row["questionId"] for row in rows]
    assert len(rows) >= 30 and len(ids) == len(set(ids))
    required = {"questionId", "split", "type", "difficulty", "question", "semantic", "requiredTables", "equivalentPaths", "keyColumns", "referenceSql", "expectedResult", "authorizedTables", "expectedBehavior"}
    for row in rows:
        assert required == set(row), row["questionId"]
        assert row["split"] in ("dev", "holdout")
        assert row["expectedBehavior"] in ("ANSWER", "CLARIFY", "DENY")
        if row["expectedBehavior"] == "ANSWER":
            assert row["referenceSql"] and row["expectedResult"] is not None
            assert set(row["requiredTables"]).issubset(row["authorizedTables"])
        else:
            assert row["referenceSql"] is None
    print(json.dumps({"count": len(rows), "splits": dict(Counter(row["split"] for row in rows)), "types": dict(Counter(row["type"] for row in rows)), "referenceSqlCount": sum(bool(row["referenceSql"]) for row in rows)}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
