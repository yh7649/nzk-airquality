# Roadmap

The open work on nzk-airquality, most urgent first. Delete an item when it is done (Git keeps
it). The modeling choices are in [`decisions.csv`](decisions.csv), and the rows with status
`open` wait for the project owner.

## 1. Release version 2 of the output

1. **Tag 0.3.0 and move APHIAM's pin.** 0.3.0 writes `aphiam/airquality-obs/2`
   ([`handover.md`](handover.md), Versions). APHIAM reads version 2 only from its release
   that renames the validate step to `compare`, so that release goes first. Then tag
   0.3.0 here and move `schema` and the pin in APHIAM's `configs/regions/korea.yaml`
   together. Each push and tag needs the project owner's OK.
2. **Rebuild the observations at the new pin**, on every machine that runs APHIAM
   (`aphiam install --role air_quality`). The renamed columns make every workspace rebuild
   its partitions once.

## 2. Method work

1. **Split annual means by address period.** Station-years with more than one identity in
   a year stay unlocated (`multiple_identities_within_year`, four analysis-ready PM2.5
   monitors in 2018 and 2025), because one point cannot stand for a station that moved.
2. **Confirm NIER's completeness rule** from the text of its monitoring network guideline
   (aq-A2). The 2021 comparison, from the rule as a review quoted it, is in
   [`workflow.md`](workflow.md) (Review of 2026-12-11).
3. **Transcribe the 2015-2020 PM2.5 coordinates** from the annual reports (aq-L4), only if
   a multi-year comparison is planned.

## 3. Names and layout

1. **The rest of the glossary's terms in code.** `handover` (module, folder and doc
   names), `contract`, `stage` for a step, `observation_start`, `hard_invalid` in
   identifiers, bare `PM` for PM10 and PM2.5, `region` for a province, and "finalized"
   without "final confirmed data (최종확정자료)".
2. **The NZK layout.** Move the ten loose modules into step folders, give every module a
   `Reads:`, `Writes:` and `Decisions:` header and every package folder a README, name
   the tests `test_<step>_<module>.py`, and add `docs/README.md`.
