# Changelog

## v26.8.5 - Hot fix for orange box pipeline
Also drop taxa_files from samplesheet as that could become large - as seen in testing.

## Changed:
- generate samplesheet method for the Orange Box pipeline now drops the taxa_files column also.

---
---

## v26.8.4 - Hot Fix for orange box Pipeline
Nextflow cannot handle large csv fields. Drop large json fields from samplesheet.

## Changed:
- generate samplesheet method for the Orange Box pipeline now drops the three large fields.

---
---

## v26.8.3 - Update orange box pipeline
Update the generation samplesheet function in the orange box pipeline to take
the entire onyx row for the given sample(s).

## Changed:
- generation samplesheet function orange box pipeline
- unit test for this function to patch in two onyx records.
- bumped climb-onyx-client v4.8.2 -> v4.10.0

---
---

## v26.8.2 - Security update
- updated various python dependencies including certifi, virtualenv, urllib3.
- specified python version to >=3.12.16
- updated onyx analysis helper to v0.6.7
- updated varys-client to v1.3.0
- updated UV image in dockerfile.

---
---

## v26.8.1 - Hotfix for Strep pipeline

## Fixed:
- `generate_samplesheet` method in strep pipeline had hardcoded server. Replaced with `context.server` attribute.

---
---

## v26.8 "Dutch Beauty"

## Added:
* rich_click wraps around click for neatly formatted help. Version CLI arg updated.
* `get_message` method to base worker class that by default only receives messages from the `listen` queue.
* **breaking_change**: rerun queue and exchange to the worker config as optional.
* **breaking_change**: priority queue and exchange to the worker config as optional.
* Orange box `get_message` method overwritten to consume from priority and rerun queue.
* Unit tests for the orange box `get_message`.
* information to the docs to describe changes.
* onyx analysis helper library error log messages added to the cherami log file.

## Changed
* some fixtures were moved to conftest and called from there for unit tests.

## Security
Default functionality it to consume from the listening queue, irrelevant if the rerun or priority queues are defined. This is to prevent arbitary queue creation. Users must define the message consumption logic in the worker.


---
---
## v26.07.0 "Racing Homer"

### Added
- _breaking_: required to add 'server' to cherami global config files and parse this into GlobalConfig.

- _breaking_: PipelineContext - a new class to store the pipeline context.

- _breaking_: Pipeline method build_context that returns a PipelineContext object. This should be overwritten by the subclassed pipelines to populate the context.

- _breaking_: PathCharPipeline - a template that subclasses Pipeline for pathogen characterisation pipelines (pathchars). This provides some default methods such as build_context to add the current_onyx_hash and orange box version from the payload, as well as querying Onyx for the current versions hash to make sure cherami and the pipeline states match. Also adds some basic should_run functionality to check whether there are any existing analysis tables for the upstream context AND the current pipeline version.

- unittests for orange box should_run logic.

- conftest.py to tests with placeholders for env vars.

- Nextflow command is build with '-r' and takes the version from the pipeline config. All pipelines must now utilise releases in production.

- Samplesheet can be used to convey inforamtion between workers, for example the orange box version required for PathChar analysis records.

- Dev docs on versioning cherami.

- Cherami CLI now has version argument (--version or -V). Version and codename are stored in _version.py.

### Changed
- _breaking_: allow the user to explicitly set the number of attempts for a pipeline - this is validated at config parse time that this value is >=1. This is a breaking to change to all configs.

- Added the onyx analysis helper library version to the pyproject and pinned version.

- _breaking_: Orange box pipeline should_run logic has been enhanced. It was previously set to always True, and now will query the analysis tables AND query the current Onyx database upstream context and check:
    - whether the combination of the current orange box version AND the current onyx versions hash is present in a set of all analysis tables.
  Cherami expects Orange Box to uphold certain assumptions:
    - if the Orange Box runs, it will publish either all the analysis tables or none.
    - A set of analysis tables that are results of the same run will have the same upstream context hash.
    - Any downstream analyses tables can only be results of an upstream orange box analysis table, so taking a 'set' will group these together.

  - The Pipeline object stores GlobalConfig as an attribute global_config. Build_worker builds pipeline from CheramiConfig object (instead of GlobalConfig and PipelineConfig separately) and accesses the global and pipeline config attributes needed to give to build_worker.

- _breaking_: The version field in the pipeline config now must be used to specify a Git branch, tag, or commit. Docs updated to reflect this.

- Strep pneumo pipeline should_run now takes ClasPar outputs for pipeline kick off logic.



---
---


## [0.1.0]

### Added

- Initial release
