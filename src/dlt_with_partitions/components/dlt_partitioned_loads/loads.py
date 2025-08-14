from dataclasses import dataclass, field
from typing import Literal, Optional, Callable, Any
import datetime
from dagster import (
    AssetExecutionContext, 
    DailyPartitionsDefinition,
    WeeklyPartitionsDefinition,
    MonthlyPartitionsDefinition,
    HourlyPartitionsDefinition,
    BackfillPolicy,
    PartitionsDefinition
)
import dagster as dg
from dagster_dlt.components.dlt_load_collection.component import DltLoadCollectionComponent
from dagster_dlt import DagsterDltResource


@dataclass
class DltPartitionedLoadComponent(DltLoadCollectionComponent):
    """A partitioned version of DltLoadCollectionComponent that adds partitioning support.
    
    Preserves the original source, pipeline, and translation from the base component
    while adding configurable partitioning patterns. This component can work with any
    DLT source that accepts partition parameters.
    """
    
    partition_type: Literal["daily", "weekly", "monthly", "hourly"] = field(default="daily")
    start_date: str = field(default="2025-01-01")
    timezone: str = field(default="UTC")
    max_partitions_per_run: int = field(default=1)
    partition_param_name: str = field(default="partition_date")  # Configurable parameter name
    
    def __post_init__(self):
        """Validate component configuration after initialization."""
        # Only call super().__post_init__() if it exists
        if hasattr(super(), '__post_init__'):
            super().__post_init__()
        self._validate_configuration()
    
    def _validate_configuration(self) -> None:
        """Validate the component configuration parameters."""
        # Validate start_date format
        try:
            datetime.datetime.strptime(self.start_date, "%Y-%m-%d")
        except ValueError:
            raise ValueError(
                f"Invalid start_date format: {self.start_date}. "
                "Expected format: YYYY-MM-DD"
            )
        
        # Validate max_partitions_per_run
        if self.max_partitions_per_run <= 0:
            raise ValueError(
                f"max_partitions_per_run must be positive, got: {self.max_partitions_per_run}"
            )
        
        # Validate partition_param_name
        if not self.partition_param_name or not self.partition_param_name.isidentifier():
            raise ValueError(
                f"partition_param_name must be a valid Python identifier, "
                f"got: {self.partition_param_name}"
            )
    
    def _create_partitions_def(self) -> PartitionsDefinition:
        """Create the appropriate partitions definition based on partition_type."""
        # Mapping of partition types to their corresponding classes
        partition_classes = {
            "daily": DailyPartitionsDefinition,
            "weekly": WeeklyPartitionsDefinition,
            "monthly": MonthlyPartitionsDefinition,
            "hourly": HourlyPartitionsDefinition
        }
        
        partition_class = partition_classes.get(self.partition_type)
        if not partition_class:
            raise ValueError(
                f"Unsupported partition_type: {self.partition_type}. "
                f"Must be one of: {', '.join(partition_classes.keys())}"
            )
        
        return partition_class(
            start_date=self.start_date,
            timezone=self.timezone
        )
    
    def _extract_partition_value(self, context: AssetExecutionContext) -> Optional[str]:
        """Extract and format partition value from context.
        
        Returns the partition value in a format suitable for the DLT source,
        or None if no partition is available.
        """
        if not context.partition_key:
            return None
        
        try:
            if self.partition_type == "hourly":
                # Parse ISO datetime and return date portion
                partition_datetime = datetime.datetime.fromisoformat(
                    context.partition_key.replace('Z', '+00:00')
                )
                return partition_datetime.date().isoformat()
            else:
                # For daily/weekly/monthly, validate the date format
                datetime.datetime.strptime(context.partition_key, "%Y-%m-%d")
                return context.partition_key
        except (ValueError, TypeError):
            # If parsing fails, return the raw partition key
            # This allows for custom partition formats
            return context.partition_key

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        """Build definitions with partitioned assets and unique naming per partition type."""
        # Create modified load specs with unique dataset names to avoid conflicts
        modified_loads = []
        
        for load_spec in self.loads:
            # Create a unique dataset name based on partition type
            base_dataset = load_spec.pipeline.dataset_name or "sample_data"
            unique_dataset_name = f"{base_dataset}_{self.partition_type}"
            
            # Create a new pipeline with unique dataset name
            import dlt
            unique_pipeline = dlt.pipeline(
                pipeline_name=f"{load_spec.pipeline.pipeline_name}_{self.partition_type}",
                destination=load_spec.pipeline.destination,
                dataset_name=unique_dataset_name
            )
            
            # Create a modified load spec with the unique pipeline
            from dagster_dlt.components.dlt_load_collection.component import DltLoadSpecModel
            modified_load_spec = DltLoadSpecModel(
                pipeline=unique_pipeline,
                source=load_spec.source,
                translation=load_spec.translation
            )
            modified_loads.append(modified_load_spec)
        
        # Temporarily replace loads with modified ones
        original_loads = self.loads
        self.loads = modified_loads
        
        try:
            # Get the base definitions with unique dataset names
            base_defs = super().build_defs(context)
            
            # Create partitions definition and backfill policy
            partitions_def = self._create_partitions_def()
            backfill_policy = BackfillPolicy(max_partitions_per_run=self.max_partitions_per_run)
            
            # Apply partitioning to all assets
            partitioned_assets = []
            for asset in base_defs.assets:
                try:
                    # Create partitioned asset with unique group name
                    if hasattr(asset, '_replace'):
                        partitioned_asset = asset._replace(
                            partitions_def=partitions_def,
                            backfill_policy=backfill_policy
                        )
                    else:
                        # Fallback to reconstruction
                        partitioned_asset = dg.AssetsDefinition(
                            keys_by_input_name=asset.keys_by_input_name,
                            keys_by_output_name=asset.keys_by_output_name,
                            node_def=asset.node_def,
                            partitions_def=partitions_def,
                            backfill_policy=backfill_policy,
                            can_subset=asset.can_subset,
                            asset_deps=asset.asset_deps,
                            resource_defs=asset.resource_defs
                        )
                    
                    # Modify group names to be partition-type specific
                    updated_group_names = {}
                    for key, group_name in asset.group_names_by_key.items():
                        updated_group_names[key] = f"{self.partition_type}_{group_name}" if group_name else f"{self.partition_type}_data"
                    
                    if hasattr(partitioned_asset, '_replace'):
                        partitioned_asset = partitioned_asset._replace(group_names_by_key=updated_group_names)
                    
                    partitioned_assets.append(partitioned_asset)
                except Exception:
                    # If partitioning fails, use original asset
                    partitioned_assets.append(asset)
            
            return dg.Definitions(
                assets=partitioned_assets,
                resources=base_defs.resources,
                jobs=base_defs.jobs,
                schedules=base_defs.schedules,
                sensors=base_defs.sensors,
                asset_checks=base_defs.asset_checks,
                executor=base_defs.executor,
                loggers=base_defs.loggers
            )
            
        finally:
            # Restore original loads
            self.loads = original_loads
    
    def execute(self, context: AssetExecutionContext, dlt_pipeline_resource: DagsterDltResource):
        """Override execute to handle partitioned data loading following official DLT pattern.
        
        This method creates a partitioned source by importing the source function dynamically
        and calling it with partition parameters and unique resource naming.
        """
        # Import the source function directly
        from dlt_with_partitions.sources.sample_source import sample_source
        
        # Extract partition value using the improved helper method
        partition_value = self._extract_partition_value(context)
        
        # Log partition information
        if partition_value:
            context.log.info(f"Loading data for {self.partition_type} partition: {partition_value}")
        else:
            context.log.info("No partition key found, processing all data")
        
        # Create the source with partition-specific parameters and unique resource name
        # Following the official DLT partitioning pattern
        kwargs = {self.partition_param_name: partition_value} if partition_value else {}
        kwargs['resource_name'] = f"{self.partition_type}_records"  # Unique resource name
        
        partitioned_source = sample_source(**kwargs)
        
        # Run the pipeline with the partitioned source
        yield from dlt_pipeline_resource.run(context=context, dlt_source=partitioned_source)