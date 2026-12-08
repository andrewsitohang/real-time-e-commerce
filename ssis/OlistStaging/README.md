# Build the Olist staging package in Visual Studio

Use Windows x64, VS Community 2022 with Integration Services Projects, and a local x64 Microsoft OLE DB Driver for SQL Server. Microsoft's [extension guide](https://learn.microsoft.com/en-us/sql/ssdt/ssis-vs2022-troubleshooting-guide) and [OLE DB destination reference](https://learn.microsoft.com/en-us/sql/integration-services/data-flow/ole-db-destination) describe the designer components. This directory is a package authoring guide. The project-specific .dtproj and .dtsx are produced when you save the package in Visual Studio.

1. Run scripts/setup-ingestion.ps1. Download and extract the original six CSVs from [Olist on Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) into data/raw/olist/. Confirm each file has its header. The six stems are customers, sellers, products, orders, order_items and order_payments. Each filename is olist_<stem>_dataset.csv.
2. In Visual Studio create an **Integration Services Project** named OlistStaging. Target SQL Server 2022. Rename the package LoadOlist.dtsx. Set ProtectionLevel to DontSaveSensitive. Create a project string parameter InputDirectory. Use the absolute Windows path to the extracted CSV directory.
3. Add one OLE DB connection manager. Server is tcp:127.0.0.1,51433, database olist_stage, SQL authentication user sa. Supply the generated MSSQL_SA_PASSWORD from your local .env at execution time. Enable Trust Server Certificate for this loopback development connection. Test the connection. Do not save the password to project source.
4. For the package batch ID use the system variable System::ExecutionInstanceGUID. Use an Execute SQL Task named Begin batch with the OLE DB connection and SQL below. In Parameter Mapping, bind the system GUID as input of type GUID, positional parameter name 0. Reuse this mapping in the two final tasks.

   ```sql
   INSERT INTO stg.batches(batch_id,status) VALUES (?, 'loading');
   ```

5. Add six Data Flow Tasks with success precedence constraints, starting after Begin batch. For each stem create a flat-file connection manager using its own sample CSV. Set format Delimited, UTF-8 code page 65001, first row contains column names, comma delimiter and double-quote text qualifier. Inspect Preview and the row delimiter for LF/CRLF. Set source column widths explicitly (255 characters is sufficient for the staging contract) and redirect truncation.
6. In each data flow add Flat File Source → Data Conversion → Derived Column → OLE DB Destination. Convert source strings to Unicode DT_WSTR(255). Keep identifiers and timestamps as strings at this boundary to preserve leading zeros and original local times. Add batch_id as (DT_GUID)@[System::ExecutionInstanceGUID]. Map converted columns by original CSV header and batch_id to stg.<stem>. Leave identity row_id unmapped. Select fast load and enable Check constraints. Use the [mapping](../../docs/mapping.md) for the operational field names. Numeric, currency, date and ZIP validation runs in the typed loader before business rows commit.
7. For source/conversion error and truncation outputs select Redirect row. Connect each red path to a Derived Column adding batch_id, filename (the literal input filename), and detail (include ErrorCode, ErrorColumn and available source text). Send these three columns to stg.rejects. Configure destination failures to fail the task so partially inserted batches remain ineligible. Enable package logging to a local file beneath ignored logs/ and select OnError, OnWarning, OnTaskFailed, OnPreExecute and OnPostExecute. Configure a package OnError handler Execute SQL Task to mark its batch failed using the parameter mapping above.

   ```sql
   UPDATE stg.batches SET status='failed',finished_at=SYSUTCDATETIME() WHERE batch_id=?;
   ```

8. After all six green paths succeed, add Finish batch. Use one GUID parameter. This rejects incomplete batches even when SSIS successfully redirected problematic rows.

   ```sql
   DECLARE @id uniqueidentifier = ?;
   IF EXISTS(SELECT 1 FROM stg.rejects WHERE batch_id=@id)
      OR NOT EXISTS(SELECT 1 FROM stg.customers WHERE batch_id=@id)
      OR NOT EXISTS(SELECT 1 FROM stg.sellers WHERE batch_id=@id)
      OR NOT EXISTS(SELECT 1 FROM stg.products WHERE batch_id=@id)
      OR NOT EXISTS(SELECT 1 FROM stg.orders WHERE batch_id=@id)
      OR NOT EXISTS(SELECT 1 FROM stg.order_items WHERE batch_id=@id)
      OR NOT EXISTS(SELECT 1 FROM stg.order_payments WHERE batch_id=@id)
      THROW 51000,'Rejected rows or missing input. Inspect this batch.',1;
   UPDATE stg.batches SET status='ready',finished_at=SYSUTCDATETIME()
   WHERE batch_id=@id AND status='loading';
   ```

9. Run the package with F5. Compare each Data Flow row count to its source, inspect stg.rejects, and obtain the ready batch GUID using the query below. A retry creates a new batch, so partially loaded rows from a failed execution are isolated. Preserve original files and correct configuration or source issues before retry. Conflicting natural keys fail downstream validation, while exact duplicates collapse during typed staging.

   ```sql
   SELECT batch_id,status,started_at,finished_at FROM stg.batches ORDER BY started_at DESC;
   SELECT batch_id,filename,detail FROM stg.rejects ORDER BY logged_at DESC;
   ```

Designer metadata, driver connection, error outputs, runtime logs and an actual package execution require verification in Windows Visual Studio. Record the ready batch GUID and package log for portfolio evidence.
