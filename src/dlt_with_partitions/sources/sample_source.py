import dlt
from typing import Any, Iterator, Optional
import datetime


@dlt.source
def sample_source(partition_date: Optional[str] = None, resource_name: str = "daily_records"):
    """DLT source that provides sample data with optional partitioning and configurable resource name."""
    
    def sample_data_generator() -> Iterator[dict[str, Any]]:
        """Generate sample data for the specified partition date."""
        # Use the provided partition date or default to today
        if partition_date:
            try:
                # Try to parse the partition date
                date_obj = datetime.datetime.strptime(partition_date, "%Y-%m-%d").date()
            except ValueError:
                # Fallback to today if parsing fails
                date_obj = datetime.date.today()
        else:
            date_obj = datetime.date.today()
        
        # Generate sample data for the partition date
        for i in range(10):
            yield {
                "id": f"{date_obj}_{i}",
                "date": date_obj.isoformat(),
                "value": i * 10,
                "category": f"category_{i % 3}",
                "timestamp": datetime.datetime.combine(date_obj, datetime.time(hour=i % 24))
            }
    
    return dlt.resource(
        sample_data_generator,
        name=resource_name,  # Use configurable resource name
        write_disposition="replace"
    )


# Create partition-specific source instances for different use cases
# Each instance has a resource name that matches its intended use

# For daily partitioned component
daily_source_instance = sample_source(resource_name="daily_records")

# For weekly partitioned component  
weekly_source_instance = sample_source(resource_name="weekly_records")

# Default instance for backward compatibility
sample_source_instance = daily_source_instance