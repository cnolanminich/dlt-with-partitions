import dlt
from pathlib import Path


def create_sample_pipeline():
    """Create a sample DLT pipeline with DuckDB destination."""
    # Ensure the database directory exists
    db_path = Path("data/sample.duckdb")
    db_path.parent.mkdir(parents=True, exist_ok=True)
    
    return dlt.pipeline(
        pipeline_name="sample_partitioned_load",
        destination=dlt.destinations.duckdb("data/sample.duckdb"),
        dataset_name="sample_data"
    )


# Create the pipeline instance
sample_pipeline = create_sample_pipeline()