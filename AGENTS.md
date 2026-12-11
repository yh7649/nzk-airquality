# nzk-airquality Agent Instructions

Check these repository conventions before calling any task complete.

- Run `make format`, `make lint` and `make test` before finishing.
- Never hardcode an absolute or machine-specific path. Downloads and generated tables go
  under the workspace root from `nzk_airquality.config.paths`, which the caller sets with
  `NZK_AIRQUALITY_HOME`. The default QC settings ship as
  `src/nzk_airquality/config/qc.yaml`.
- Never delete or alter a source measurement (source row). Every step keeps every source
  row and `value_raw`. QC only adds flags, and it masks only `value_analysis`. Downloaded
  archives are never edited in place.
- Keep `DATA_GO_KR_API_KEY` out of Git, logs, error messages and metadata.
- Anything under `data/` is downloaded or generated and stays untracked.
- APHIAM reads the output for APHIAM (`aphiam/airquality-obs/2`, see `docs/handover.md`).
  Renaming a required column, or changing its type, unit or meaning, is a breaking change.
  Bump the schema version, update `docs/handover.md` and coordinate with APHIAM. Adding
  optional columns or manifest keys is not breaking. List them in `docs/handover.md`.
- QC masks `value_analysis` only for invalid (null) values and stuck instruments. Every
  other QC result is a flag. A new or changed masking rule is a modeling choice, so lay
  out the options for the project owner and record the choice in `docs/decisions.csv`.
- Bump a module's `*_STAGE_VERSION` whenever its output values can change, so stale
  partitions rebuild.
- Comparing InMAP with these monitor means, and any data fusion (an interpolated residual
  surface), belong in APHIAM. Keep model-grid code out of this package.
- Delete superseded scripts and outputs (Git keeps the history) instead of leaving them
  lying around, and say so in the summary.
- Every modeling choice is a row of `docs/decisions.csv`, with nzk-emissions' columns and
  an ID of `aq-`, a topic letter and the next number in that topic: S the output for
  APHIAM, Q QC, A annual means, L station locations and types, R the repository. A rule
  the code applies before the project owner confirms it has status `open`. Never record
  a decision in his name. Open work goes in `docs/roadmap.md`.
- Keep the docs in step with structure changes. New modules go in the README layout
  table, step changes in `docs/workflow.md`, and output columns and manifest keys in
  `docs/handover.md`.
- **Terminology.** Use the terms in APHIAM's `docs/glossary.md` (the shared glossary, with
  BibTeX in `docs/glossary.bib`), and cite the source it gives at first use. New terms go
  to APHIAM by pull request.
