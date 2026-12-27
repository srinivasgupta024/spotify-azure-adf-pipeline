# Spotify Azure ADF Incremental Ingestion Pipeline

An **Azure Data Factory (ADF)** pipeline that performs watermark-based **incremental ingestion (CDC)** from **Azure SQL Database** into **Azure Data Lake Storage Gen2 (ADLS Gen2)** as Snappy-compressed Parquet files, with automated watermark tracking and completion alerting.

---

## Architecture

```mermaid
flowchart LR
    subgraph Source["Source"]
        SQL["Azure SQL Database<br/>(AzureSqlDatabase1 / AzureSqlTable1)"]
    end

    subgraph ADF["Azure Data Factory (adf-projectsptify)"]
        LKP["Lookup: last_cdc<br/>Read bronze/&lt;table&gt;_cdc/cdc.json"]
        VAR["SetVariable: current<br/>utcNow()"]
        CPY["Copy: SzureSQL_to_ADLS<br/>WHERE cdc_col &gt; last_cdc"]
        COND{"IfCondition:<br/>dataRead &gt; 0?"}
        MAX["Script: max_cdc<br/>SELECT MAX(cdc_col)"]
        UPD["Copy: Copy data1<br/>Update cdc.json"]
        DEL["Delete: Delete1<br/>Remove empty Parquet"]
        ALT["WebActivity: Alerts<br/>POST webhook"]
    end

    subgraph Sink["ADLS Gen2 (AzureDataLakeStorage1)"]
        PRQ["bronze/&lt;table&gt;/&lt;table&gt;_&lt;ts&gt;.parquet<br/>(Snappy)"]
        CDC["bronze/&lt;table&gt;_cdc/cdc.json<br/>(Watermark state)"]
    end

    WEBHOOK["Alert Webhook<br/>(Azure Logic Apps)"]

    CDC --> LKP
    LKP --> CPY
    VAR --> CPY
    SQL --> CPY
    CPY --> PRQ
    CPY --> COND
    COND -- Yes --> MAX --> UPD --> CDC
    COND -- No --> DEL --> PRQ
    UPD --> ALT
    DEL --> ALT
    ALT --> WEBHOOK
```

---

## ADF Components

| Category | File | Description |
|----------|------|-------------|
| **Factory** | [`factory/adf-projectsptify.json`](factory/adf-projectsptify.json) | ADF factory definition in `eastus` with `SystemAssigned` managed identity. |
| **Linked Service** | [`linkedService/AzureSqlDatabase1.json`](linkedService/AzureSqlDatabase1.json) | Azure SQL Database connection (SQL authentication, encrypted credential reference). |
| **Linked Service** | [`linkedService/AzureDataLakeStorage1.json`](linkedService/AzureDataLakeStorage1.json) | ADLS Gen2 (`AzureBlobFS`) connection (encrypted credential reference). |
| **Dataset** | [`dataset/AzureSqlTable1.json`](dataset/AzureSqlTable1.json) | Generic Azure SQL table dataset used with dynamic `sqlReaderQuery`. |
| **Dataset** | [`dataset/Parquet1.json`](dataset/Parquet1.json) | Parameterized Parquet dataset (`container`, `folder`, `file`) with Snappy compression. |
| **Dataset** | [`dataset/Json1.json`](dataset/Json1.json) | Parameterized JSON dataset (`container`, `folder`, `file`) for CDC watermark state files. |
| **Pipeline** | [`pipeline/incremental_ingestion.json`](pipeline/incremental_ingestion.json) | Core incremental ingestion pipeline with CDC lookup, copy, conditional cleanup/watermark update, and webhook alert. |
| **Config** | [`publish_config.json`](publish_config.json) | ADF Git integration publish configuration targeting `adf_publish`. |

---

## Incremental Ingestion Pattern

The `incremental_ingestion` pipeline is parameterized so it can ingest any table incrementally:

| Parameter | Type | Purpose |
|-----------|------|---------|
| `schema` | `string` | Source schema name in Azure SQL Database. |
| `table` | `string` | Source table name (also drives ADLS folder and file naming). |
| `cdc_col` | `string` | Watermark/change-tracking column (e.g., timestamp or monotonically increasing key). |
| `from_date` | `string` | Optional override for backfill runs; when empty, falls back to `cdc.json`. |
| `alert_webhook_url` | `string` | HTTP trigger URL for the completion alert webhook (e.g., Azure Logic Apps). |

**Execution flow:**
1. **Read watermark (`last_cdc`)** — Reads `bronze/<table>_cdc/cdc.json` from ADLS Gen2 via a `Lookup` activity.
2. **Capture run timestamp (`current`)** — Stores `@utcNow()` in a pipeline variable for unique output file naming.
3. **Extract new rows (`SzureSQL_to_ADLS`)** — Queries `SELECT * FROM <schema>.<table> WHERE <cdc_col> > '<watermark>'` and writes Snappy-compressed Parquet to `bronze/<table>/<table>_<current>.parquet`.
4. **Branch on rows read (`If Condition1`)**:
   - **`dataRead > 0`**: Runs `max_cdc` (`SELECT MAX(<cdc_col>)`) on Azure SQL and writes the updated watermark from `Emptyjson.json` + additional column `cdc` back into `cdc.json`.
   - **`dataRead == 0`**: Deletes the empty Parquet file created by the run (`Delete1`) to keep the bronze container clean.
5. **Send notification (`Alerts`)** — Sends a `POST` request with `pipeline_name` and `pipeline_runid` to `alert_webhook_url`.

---

## Branch Structure

This repository uses standard Azure Data Factory Git integration branching:

- **`main`** — Collaboration branch containing raw ADF resource JSON definitions (`factory/`, `linkedService/`, `dataset/`, `pipeline/`) and documentation.
- **`adf_publish`** — Auto-generated publish branch managed by ADF Studio containing compiled ARM templates for CI/CD deployment. **Do not edit manually.**
- **`feature`** — Development branch for testing pipeline changes before merging into `main`.

---

## Configuration & Security Notes

- **Alert webhook URL**: The `Alerts` WebActivity is parameterized via `alert_webhook_url`. Supply your Azure Logic Apps HTTP trigger URL at runtime or via Azure Key Vault rather than hardcoding SAS tokens in Git.
- **Linked service credentials**: `AzureDataLakeStorage1.json` and `AzureSqlDatabase1.json` contain ADF-exported `encryptedCredential` references tied to the originating factory instance. When importing into a new factory, reconfigure authentication (prefer **Managed Identity** or **Azure Key Vault**).

---

## Future Improvements

- Replace SQL authentication and `encryptedCredential` references with **System-Assigned Managed Identity** and **Azure Key Vault**.
- Add a metadata-driven **ForEach** wrapper pipeline to orchestrate multiple tables in parallel.
- Add retry policies, failure-path webhook alerts, and `log` table run-auditing.
- Extend the pipeline downstream with **Bronze → Silver → Gold** transformations (e.g., Databricks / Delta Lake) and CI/CD deployment via GitHub Actions from `adf_publish`.

---

## License

Licensed under the [MIT License](LICENSE).
