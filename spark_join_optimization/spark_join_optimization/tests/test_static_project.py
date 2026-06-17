from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "src" / "join_optimization.py"


def test_required_files_exist():
    assert (ROOT / "README.md").exists()
    assert (ROOT / "requirements.txt").exists()
    assert (ROOT / "run_pipeline.sh").exists()
    assert SOURCE.exists()


def test_pipeline_contains_required_optimization_patterns():
    text = SOURCE.read_text(encoding="utf-8")
    required_patterns = [
        "SparkSession.builder",
        "broadcast(",
        ".repartition(",
        ".coalesce(1)",
        ".cache()",
        "queryExecution()",
        "spark.sql.adaptive.enabled",
    ]
    for pattern in required_patterns:
        assert pattern in text


def test_pipeline_defines_all_required_functions():
    text = SOURCE.read_text(encoding="utf-8")
    for function_name in [
        "create_spark",
        "create_datasets",
        "join_baseline",
        "join_with_broadcast",
        "join_with_repartition",
        "build_marts",
        "save_execution_plan",
        "run_pipeline",
    ]:
        assert f"def {function_name}" in text


def test_readme_documents_required_steps():
    text = (ROOT / "README.md").read_text(encoding="utf-8").lower()
    for phrase in [
        "create multiple datasets",
        "perform joins",
        "compare repartition vs coalesce",
        "cache transformed data",
        "analyze execution behavior",
    ]:
        assert phrase in text
