# Visual Condition Pipeline

## Overview

The Visual Condition Pipeline is a Python/Jupyter notebook that extracts National Grid visual inspection records from Snowflake, processes civil-condition responses and calculates a weighted condition score (WCS) for each inspection. It produces an asset-health dataset for analysis in Excel and Power BI, alongside validation reports and an Outlook run notification.

The pipeline is intended to support condition assessment and asset lifecycle analysis. Its outputs should be reviewed alongside engineering judgement; a successful run does not independently validate every condition score.

## How it works

1. **Extract:** Authenticate to Snowflake using an external browser and retrieve visual inspection records.
2. **Prepare:** Standardise selected fields, identify civil-condition responses and classify unavailable/no-deterioration responses.
3. **Validate script versions:** Compare observed inspection form versions with the approved maximum versions in `Script_Versions.xlsx`. Exclude records whose version exceeds the approved version and export them for review.
4. **Apply importance scores:** Match inspection script/question descriptions to weightings in `Importance_Scores.xlsx` and report missing mappings.
5. **Calculate WCS:** For repeated answers to the same question within an inspection, retain the maximum response score. Calculate each question's weighted factor and combine factors to obtain inspection WCS.
6. **Prepare asset health:** Combine scored, unavailable and no-deterioration inspections. Where classifications overlap, prefer a calculated WCS and record the conflict for review. Check that the final output has one row per inspection ID.
7. **Export and report:** Write Excel and Parquet outputs, log validation findings and send an Outlook run summary.

### WCS calculation

For each unique question within an inspection:

`WCS_Element = 1 - (Importance score / 100) * (Maximum response score / 100)`

The inspection-level score is:

`WCS = 1 - product(WCS_Element)`

Scores are expressed on a 0–1 scale. A score of zero indicates no scored deterioration; a missing WCS can indicate an unavailable asset. The notebook also assigns broad asset groups (Switchgear, Buildings, Fences, Roads, Gantries, Tx, Misc and Trenches) for reporting. This grouping is separate from the WCS formula.

## Requirements

- Windows with Visual Studio Code, the Microsoft Python and Jupyter extensions, and a compatible Python installation.
- Access to the National Grid Snowflake environment and permission to query `AOCONC_PROD.DATASETS.VISUAL_INSPECTIONS_RESULTS_RS_V3`.
- Classic Outlook for Windows if email notifications are required (`win32com.client` automation).
- Python packages listed in `requirements.txt`.
- The two Excel reference files in the `Data` directory.

## Project layout

```text
Project/
  Visual Condition Pipeline.ipynb
  requirements.txt
  .env.example
  .gitignore
  README.md
  Data/
    Importance_Scores.xlsx
    Script_Versions.xlsx
  Outputs/       # generated locally; not tracked by Git
  Logs/          # generated locally; not tracked by Git
  Reports/       # generated locally; not tracked by Git
```

## First-time setup

1. Clone the repository and open its **Project** folder in VS Code.
2. In a **Command Prompt (CMD)** terminal in that folder, create and activate a local virtual environment:

   ```bat
   py -m venv RMEvenv
   RMEvenv\Scripts\activate.bat
   python -m pip install -r requirements.txt
   ```

   If `py` is unavailable, use `python -m venv RMEvenv`. CMD activation avoids PowerShell script-execution restrictions on some corporate devices.
3. In VS Code, open the notebook and select the interpreter/kernel at `RMEvenv\Scripts\python.exe`. The terminal environment and notebook kernel must both point to the intended environment.
4. Copy `.env.example` to `.env` in the project root and fill in the user-specific settings below.
5. Confirm that `Data/Importance_Scores.xlsx` and `Data/Script_Versions.xlsx` are present and contain the approved reference data.

## User configuration

The notebook loads settings from `.env` using `python-dotenv`. The template contains shared Snowflake connection values; each user normally needs to set only their own identity and notification address.

| Setting | Template/default | Action |
|---|---|---|
| `USER_NG_EMAIL` | blank | Enter your authorised National Grid Snowflake sign-in email. |
| `PIPELINE_EMAIL_RECIPIENT` | blank | Enter the address to receive run notifications. |
| `SNOWFLAKE_ACCOUNT` | `ng-etao.privatelink` | Normally leave unchanged. |
| `SNOWFLAKE_WAREHOUSE` | `AOCONC_REPORTER_WH_QA` | Normally leave unchanged if access is granted. |
| `SNOWFLAKE_DATABASE` | `AOCONC_PROD` | Keep for the production inspection source. |
| `SNOWFLAKE_SCHEMA` | `DATASETS` | Normally leave unchanged. |

The warehouse name includes `QA`, but the source table is in the `AOCONC_PROD` database. Warehouse and database serve different purposes in Snowflake. Configuration does **not** grant access; each user needs the appropriate Snowflake privileges.

**Security:** Do not commit `.env`, passwords, tokens, local virtual environments or sensitive generated data to Git. Only `.env.example` should be tracked. Confirm that the repository's visibility and permissions are appropriate before committing reference spreadsheets.

## Running the notebook

1. Open `Visual Condition Pipeline.ipynb` in VS Code and select `RMEvenv` as the kernel.
2. Confirm the notebook is running from the repository root. The central configuration uses `Path.cwd()` to locate `Data`, `Outputs` and `Logs`.
3. Restart the kernel and run cells in order (or **Run All**). Sign in through the Snowflake browser authentication window when prompted.
4. Review the validation messages and the output files. A run should not be considered fully validated solely because the Parquet export succeeds.
5. The notebook uses classic Outlook to send a run summary to `PIPELINE_EMAIL_RECIPIENT`. When testing changes, consider using `mail.Display()` instead of `mail.Send()`.

## Outputs

Outputs: Excel and Parquet datasets.
Reports: CSV files containing excluded script records and conflicting inspection classifications.
Logs: Execution logs.

| Location | Content |
|---|---|
| `Outputs/Full_VI_Data.parquet` | Raw Snowflake inspection extract. |
| `Outputs/WCS_Full.xlsx` | Scored inspection/question records. |
| `Outputs/WCS_Full_Asset_Health.xlsx` | Asset-health reporting dataset. |
| `Outputs/WCS_Full_Asset_Health.parquet` | Asset-health dataset for downstream reporting, including Power BI. |
| `Logs/log.txt` | Execution log. |
| `Logs/problematic_scripts.csv` | Records excluded for inspection form versions above the approved maximum. |
| `Logs/conflicting_inspection_records.csv` | Overlapping inspection classifications retained for investigation. |

The run-summary email reports source and output record counts, flagged scripts, excluded records, missing importance-score checks, duplicate inspection checks, classification conflicts and Parquet export status.

## Validation and interpretation

- **Script versions:** Earlier versions remain eligible; only versions greater than the approved maximum should be excluded. Review the excluded-record CSV when reference versions change.
- **Importance scores:** A passed check means no missing importance scores were detected in the validated scored dataset. It does not prove every weighting is correct.
- **Duplicates:** The final asset-health output is checked for duplicate `digital_work_management_id` values.
- **Classification conflicts:** Some inspections contain both no-deterioration responses and scored deterioration. The pipeline retains the calculated WCS where available and logs the conflicting classifications rather than silently treating them as clean source data.
- **WCS:** Confirm methodology and representative scores independently before using them to support engineering decisions.

## Maintaining the project

- Update `Data/Importance_Scores.xlsx` and `Data/Script_Versions.xlsx` together when inspection scripts or question weightings change; keep their filenames consistent with the central configuration.
- Review validation reports after each run and investigate unexpected increases in excluded records or classification conflicts.
- Generated outputs and logs should remain outside Git tracking via `.gitignore`.
- When updating code, run the notebook from a clean kernel, compare record counts and representative WCS results, then commit only intended changes.

## Current scope

The notebook currently prepares asset-health outputs and validation reports. Automated creation or incremental updating of ETIP entries is **not** part of the current working pipeline; it is a potential future enhancement. Geographical enrichment for Power BI is also a future item.
