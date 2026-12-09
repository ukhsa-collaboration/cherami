import csv
import logging
from functools import cache
from pathlib import Path
import pandas as pd
import os

from onyx import OnyxClient, OnyxConfig

from cherami.config import CheramiConfig, GlobalConfig, PipelineConfig
from cherami.pipelines.pipeline import (
    PathCharPipeline,
    PipelineContext,
    get_context_from_record,
)
from cherami.pipelines.worker import Worker
from cherami.utils import init_onyx

logger = logging.getLogger(__name__)


@cache
def onyx_config() -> OnyxConfig:
    return init_onyx()


class FluSubPipeline(PathCharPipeline):
    def proc_names(self) -> dict[str, list[int]]:

        return {}
 
     def generate_samplesheet(...):
        rows = []
        fields = [
            "human_filtered_reads_1",
            "human_filtered_reads_2",
            "taxon_reports",
            "site",
            "sequence_purpose",
            "input_type",
            "sample_source",
            "classifier_calls",
        ]

        with OnyxClient(onyx_config()) as client:
            for sample_id in samples:
                sample_record = client.get(..., include=fields)

                if not sample_record:
                    raise ValueError(f"No record found for sample {sample_id}.")

                classifier_calls = sample_record.get("classifier_calls") or []

                unclassified_reads = ...
                root_reads = ...
                influenza_reads = ...
                influenza_percentage = ...

                row = {
                    "climb_id": sample_id,
                    "fastq_1": sample_record["human_filtered_reads_1"],
                    "fastq_2": sample_record["human_filtered_reads_2"],
                    "kraken_output": os.path.join(...),
                    "kraken_report": os.path.join(...),
                    "kraken_report_json": os.path.join(...),
                    "orange_box_version": context.orange_box_version,
                    "site": sample_record["site"],
                    "sequence_purpose": sample_record["sequence_purpose"],
                    "input_type": sample_record["input_type"],
                    "sample_source": sample_record["sample_source"],
                    "Total_reads": unclassified_reads  root_reads,
                    "Kraken_Alphainfluenzavirus_reads": influenza_reads,
                    "Percentage_Alphainfluenzavirus_reads": influenza_percentage,
                }
                rows.append(row)

        with output_filepath.open("w", newline="") as f:
            fieldnames = list(rows[0].keys())
             writer = csv.DictWriter(f, fieldnames=fieldnames)
             writer.writeheader()
             writer.writerows(rows)

        
    def should_run(self, context: PipelineContext) -> bool:
        """Determine whether the flu subtyping pipeline should run for the given
        sample.
        Query the kraken classifier outputs and determine if Alphainfluenzavirus 
        is present. When this returns False, the worker calls `on_skip()`
         instead of launching the pipeline.

        Arguments:
            context: PipleineContext object that contains key information like
            sample id and server.

        Returns:
            `True` when the pipeline should run, otherwise `False`."""
        if not super().should_run(context):
            return False

        influenza_species = {
            "Alphainfluenzavirus",
        }

        with OnyxClient(onyx_config()) as client:
            record = client.get(
                project=context.server,
                climb_id=context.climb_id,
                include=["classifier_calls"],
            )

        if not record:
            logger.debug(
                "No Onyx record found for sample %s. Decision: not run",
                context.climb_id,
            )
            return False

        classifier_calls = record.get("classifier_calls", [])
        for call in classifier_calls:
            if (
                call.get("human_readable") in influenza_species
                and int(call.get("count_descendants", 0)) >= 1
            ):
                logger.debug(
                    "Sample %s has at least one Kraken read for %s. Decision: run",
                    context.climb_id,
                    call["human_readable"],
                )
                return True

        logger.debug(
            "Sample %s has no Kraken reads for Alpha or Beta influenza. "
            "Decision: not run",
            context.climb_id,
        )
        return False

def build_worker(
    config: CheramiConfig,
    work_dir: Path,
    output_dir: Path,
    audit_db_path: Path,
) -> Worker:
    pipeline: PathCharPipeline = build_pipeline(
        config.pipeline_config, config.global_config
    )
    return Worker(
        config.worker_config,
        pipeline,
        work_dir,
        output_dir,
        audit_db_path=audit_db_path,
    )


def build_pipeline(
    pipeline_config: PipelineConfig, global_config: GlobalConfig
) -> PathCharPipeline:
    return FluSubPipeline(pipeline_config, global_config)
