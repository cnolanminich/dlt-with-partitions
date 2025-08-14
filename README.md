# DLT Partitioned Load Component

A Dagster component that extends `DltLoadCollectionComponent` to add partitioning support for DLT assets.

## Features

- **Multiple Partition Types**: Supports daily, weekly, monthly, and hourly partitioning
- **Configurable Parameters**: Flexible configuration through YAML
- **Error Handling**: Robust error handling with fallback mechanisms  
- **Validation**: Built-in validation of configuration parameters
- **Clean API**: Follows official Dagster DLT partitioning patterns

## Configuration

```yaml
type: dlt_with_partitions.components.dlt_partitioned_loads.loads.DltPartitionedLoadComponent

attributes:
  # Partitioning configuration
  partition_type: "daily"          # daily, weekly, monthly, hourly
  start_date: "2025-01-01"         # Start date for partitions
  timezone: "UTC"                  # Timezone for partitions
  max_partitions_per_run: 1        # Max partitions to process per run
  partition_param_name: "partition_date"  # Parameter name for DLT source
  
  # DLT loads configuration (same as base component)
  loads:
    - pipeline: "your.pipeline.module.pipeline_instance"
      source: "your.source.module.source_instance"
```

## Usage

1. **Create a DLT source** with optional partition parameter:
```python
@dlt.source
def my_source(partition_date: Optional[str] = None):
    def data_generator():
        if partition_date:
            # Generate partition-specific data
            date_obj = datetime.strptime(partition_date, "%Y-%m-%d").date()
        else:
            # Generate all data
            date_obj = datetime.date.today()
        
        # Your data generation logic here
        yield {"date": date_obj.isoformat(), "data": "..."}
    
    return dlt.resource(data_generator, name="my_data")
```

2. **Configure the component** in YAML with your source and pipeline

3. **Materialize partitioned assets**:
```bash
dagster asset materialize --select my_data --partition 2025-01-15
```

## Improvements Made

- **Simplified asset creation** using proper Dagster APIs with fallback mechanisms
- **Generic and reusable** - works with any DLT source that accepts partition parameters
- **Better partition handling** with robust date parsing and validation
- **Comprehensive error handling** with helpful warning messages
- **Configuration validation** to catch errors early
- **Clean YAML configuration** with clear documentation

## Example Sources

See `examples/different_partitions.yaml` for examples of different partition types.