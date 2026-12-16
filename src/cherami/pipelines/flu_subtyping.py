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
    def get_species_proportion(
        class_calls: pd.DataFrame,
        species: list[str],
    ) -> dict[str, int | float]:
        required_columns = {"human_readable", "count_descendants", "percentage"}
        missing_columns = required_columns - set(class_calls.columns)
        if missing_columns:
            raise ValueError(f"class_calls is missing columns: {sorted(missing_columns)}")

        def total_for(name: str, column: str) -> float:
            values = class_calls.loc[
                class_calls["human_readable"].eq(name), column
            ]
            return pd.to_numeric(values, errors="coerce").fillna(0).sum()

        total_reads = int(
            total_for("unclassified", "count_descendants")
            + total_for("root", "count_descendants")
        )
        result: dict[str, int | float] = {"Total_reads": total_reads}

        for name in species:
            result[f"Kraken_{name}_reads"] = int(
                total_for(name, "count_descendants")
            )
            result[f"Percentage_{name}_reads"] = total_for(name, "percentage")

        return result

    def proc_names(self) -> dict[str, list[int]]:

        return {}
 
    def generate_samplesheet(self,
        samples: list[str],
        job_id: str,
        output_filepath: Path,
        context: PipelineContext,
        ) -> None:
        """
        Custom samplesheet constructor. Includes the orange box version from
        the context object.

        Raises:
            ValueError - if climb id not found in onyx.
        """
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
            "taxon_reports",
        ]

        with OnyxClient(onyx_config()) as client:
            for sample_id in samples:
                sample_record = client.get(
                    project=context.server,
                    climb_id=sample_id,
                    include=fields,
                )
                taxon_reports_dir = sample_record["taxon_reports"]
                if not sample_record:
                    raise ValueError(f"No record found for sample {sample_id}.")
                try:
                    class_calls = pd.DataFrame(sample_record['classifier_calls'])
                    result = get_species_proportion(class_calls,["Alphainfluenzavirus"])


                    row = {
                        "climb_id": sample_id,
                        "fastq_1": sample_record["human_filtered_reads_1"],
                        "fastq_2": sample_record["human_filtered_reads_2"],
                        'taxon_reports_dir': taxon_reports_dir,
                        "kraken_output": os.path.join(...),
                        "kraken_assignments": os.path.join(
                        taxon_reports_dir,
                        str(id)+'_PlusPF.kraken_assignments.tsv'),
                        "kraken_report": os.path.join(
                    taxon_reports_dir, 
                    str(id)+'_PlusPF.kraken_report.json'),
                        "site": sample_record["site"],
                        "sequence_purpose": sample_record["sequence_purpose"],
                        "input_type": sample_record["input_type"],
                        "sample_source": sample_record["sample_source"],
                        "Total_reads":result["Total_reads"],
                        "Kraken_Alphainfluenzavirus_reads": result["Kraken_Alphainfluenzavirus_reads"],
                        "Percentage_Alphainfluenzavirus_reads": result["Percentage_Alphainfluenzavirus_reads"],
                    }
                except KeyError as e:
                    raise ValueError(f"Missing expected field: {e.args[0]}") from e
                rows.append(row)
        if not rows:
            raise ValueError(
                "Samplesheet generator found no records for sample."
            )

        with output_filepath.open("w", newline="") as f:
            fieldnames = list(rows[0].keys())
             writer = csv.DictWriter(f, fieldnames=fieldnames)
             writer.writeheader()
             writer.writerows(rows)
        
        logger.debug(
            "Generated Flu subtyping samplesheet at %s",
            output_filepath,
        )

        
    def should_run(self, context: PipelineContext) -> bool:
        """Determine whether the flu subtyping pipeline should run for the given sample.
        Query the kraken classifier outputs and determine if Alphainfluenzavirus then double check the viral aligner 
        table if not found in kraken. When this returns False, the 
        worker calls `on_skip()` instead of launching the pipeline.

        Arguments:
            context: PipleineContext object that contains key information like
            sample id and server.

        Returns:
            `True` when the pipeline should run, otherwise `False`."""  # noqa: E501
        flu_taxids = [197911, 2955291, 11320, 102793, 93838, 102796, 130760, 114727, 211044, 641809, 114729, 488241, 119210, 335341, 333278, 1332244]
        select_table_name = "claspar-viralaligner-virus"
        influenza_species = {
            "Alphainfluenzavirus",
        }
        # Has the pipeline with the current context been run before?
        first_should_run = super().should_run(context)

        if not first_should_run:
            # if we have run before with a valid table for the pipeline,
            # don't run
            return False

        # 1) collate the current context from context object
        current_context = (
            context.onyx_versions_hash,
            context.orange_box_version,
        )


        # 2) check kraken for flu first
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
        kraken_has_flu = any(
            call.get("human_readable") in influenza_species
            and int(call.get("count_descendants", 0)) >= 1
            for call in classifier_calls
        )

        if kraken_has_flu:
            logger.debug(
                "Sample %s has at least one Kraken read for Alphainfluenzavirus. "
                "Decision: run",
                context.climb_id,
            )
            return True
        else:
            # 3) get all the claspar analysis tables with name select_table_name
            # associated with the sample.
            from onyx_analysis_helper import onyx_analysis_helper_functions as oa

            analysis_tables: dict
            exitcode: int
            analysis_tables, exitcode = oa.get_analysis_records(
                sample_id=context.climb_id,
                server=context.server,
                fields=[
                    "methods",
                    "name",
                    "result_metrics",
                ],
            )

            # Get specific claspar tables using analysis_id (aid) as key
            claspar_tables = {
                aid: table
                for aid, table in analysis_tables.items()
                if table["name"] == select_table_name
            }

            # 3.) get the claspar table that matches the current context
            for analysis_id, table in claspar_tables.items():
                try:
                    onyx_versions_hash, orange_box_version = (
                        get_context_from_record(table, analysis_id)
                    )
                except KeyError:
                    # If get a table without onyx_versions_hash or
                    # orange_box_version, just ignore and check the next table.
                    continue

                if (onyx_versions_hash, orange_box_version) == current_context:
                    # check the results:
                    for result in table["result_metrics"].values():
                        if (
                            int(result["profile_taxon_id"])
                            in flu_taxids
                            and result["confidence"] == "high"
                        ):
                            logger.debug(
                                "Incoming sample %s has claspar "
                                "analysis table (id: %s) with 'high' alphainfluenza virus - "
                                "Decision: run",
                                context.climb_id,
                                analysis_id,
                            )
                            return True
                        elif (
                            int(result["profile_taxon_id"])
                            in  flu_taxids
                            and result["confidence"] == "low"
                        ):
                            logger.debug(
                                "Incoming sample %s has claspar "
                                "analysis table (id: %s) with 'low' alphainfluenza- "
                                "Decision: not run",
                                context.climb_id,
                                analysis_id,
                            )
                            return False
        logger.debug(
            "Incoming sample %s has %s claspar kraken tables and viral aligner "
            "(ids: %s) without Alphainfluenza virus. Decision: not run",
            context.climb_id,
            len(claspar_tables),
            list(claspar_tables.keys()),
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
