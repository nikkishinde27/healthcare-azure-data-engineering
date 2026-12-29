**Problem statement**

A hospital group maintains its hospital, department, provider, patient,
insurance, appointment, encounter, prescription and laboratory records
in one Azure SQL Database.

The database supports daily hospital activities, but management needs a
consolidated report to answer questions such as:

- How many appointments were completed, cancelled or missed?

- How long did patients wait after checking in?

- How many patients were admitted, and how long did complete inpatient
  stays last?

- Which insurance claims are currently denied or awaiting a decision?

- What amounts were billed and reported as paid by insurers?

- How long did laboratories take to finalize results?

Staff currently run separate queries and prepare spreadsheets. Reports
take time to prepare, and teams sometimes use different calculation
rules.

Data entry problems also affect accuracy. For example, a discharge time
may precede admission, a claim may contain a negative amount, or a
completed appointment may have no clinician contact time. Running
repeated reporting queries against the operational database can also
compete with hospital application workloads.

The hospital needs an automated reporting pipeline that validates the
data and publishes consistent daily reports.

**Proposed solution**

Build a daily Azure data pipeline that copies the Azure SQL tables into
ADLS, processes them through Bronze, Silver and Gold, and refreshes
Power BI after successful validation.

| **Stage**      | **Implementation**                                                                        | **Business benefit**                                             |
|----------------|-------------------------------------------------------------------------------------------|------------------------------------------------------------------|
| **Extract**    | ADF copies all ten Azure SQL tables into a separate batch folder in ADLS.                 | Automates daily data collection.                                 |
| **Bronze**     | Databricks preserves the extracted records with batch ID, source file and ingestion time. | Provides evidence for investigation and reprocessing.            |
| **Validate**   | Check required fields, relationships, statuses, amounts and timestamp order.              | Detects records that could produce misleading reports.           |
| **Quarantine** | Store invalid records with their validation reasons in a restricted location.             | Helps the responsible team identify and correct source problems. |
| **Silver**     | Standardize approved values and publish the validated full snapshot.                      | Provides consistent, reliable tables for reporting.              |
| **Gold**       | Create reporting views and calculate agreed business measures.                            | Gives every dashboard the same calculation rules.                |
| **Power BI**   | Refresh dashboards after the entire batch succeeds.                                       | Makes approved daily information available to management.        |
| **Monitoring** | Notify support about failures and missed publication deadlines.                           | Reduces the time taken to discover reporting problems.           |

**User Stories**

| ID    | User story                                                                                                             | Description                                                                                         | Acceptance criteria                                                                                                                                                                                                                                                | Points |
|-------|------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------------------------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|--------|
| US-01 | As a data engineer, I want secure connections so the pipeline can access the required services.                        | Connect ADF to Azure SQL, ADLS and Databricks.                                                      | Connections work using approved identities or Key Vault credentials. No passwords are stored in pipeline code or notebooks.                                                                                                                                        | 3      |
| US-02 | As a data engineer, I want to load all tables so the pipeline receives complete source data.                           | Use an ADF pipeline to copy full snapshots from Azure SQL into ADLS.                                | All tables are copied successfully. Table names are configurable. If any copy fails, Bronze processing does not start.                                                                                                                                             | 5      |
| US-03 | As a data engineer, I want a separate folder for every load so I can identify each delivery.                           | Create a unique batch ID and store files under that batch folder.                                   | Every extraction has a unique batch ID. Each table has its own folder. New loads do not overwrite earlier batches.                                                                                                                                                 | 2      |
| US-04 | As a data engineer, I want to check delivered files and counts so incomplete loads are detected.                       | Compare extraction counts with the files delivered to ADLS.                                         | All ten table folders are present. Delivered row counts match the verified extraction counts. Missing files or count differences stop processing.                                                                                                                  | 5      |
| US-05 | As a data engineer, I want to store source records in Bronze so the original data is available for investigation.      | Load the delivered files into ten Bronze Delta tables.                                              | Source values are preserved. Every record includes batch ID, source file and ingestion time. Bronze counts match the delivered counts.                                                                                                                             | 5      |
| US-06 | As a data engineer, I want to check required fields and keys so incomplete records are detected.                       | Validate mandatory IDs, names and business keys.                                                    | Required IDs cannot be null. Required names cannot be empty or contain only spaces. Conflicting duplicate keys are reported.                                                                                                                                       | 3      |
| US-07 | As a data engineer, I want to check business values so incorrect data does not reach reports.                          | Validate dates, amounts, quantities and allowed statuses.                                           | Checks detect negative claim amounts, zero or negative prescription quantities, future birth dates, invalid statuses and incorrect time order.                                                                                                                     | 5      |
| US-8  | As a support engineer, I want invalid records stored separately so I can investigate them.                             | Write rejected records to a restricted quarantine location.                                         | Each rejected record includes its table, record ID, batch ID and validation reasons. A record with several errors is counted once in the rejected-record total.                                                                                                    | 5      |
| US-9  | As a report developer, I want consistent values in Silver so report filters work correctly.                            | Apply approved formatting rules before the final validation check.                                  | Extra spaces are removed from agreed fields. Statuses use consistent codes. For example, completed becomes COMPLETED. Valid null values remain null.                                                                                                               | 3      |
| US-10 | As a report developer, I want shared Gold dimension views so reports use consistent descriptive information.           | Create hospital, department, provider, patient and insurance plan views.                            | Five dimension views are available. Deleted records are excluded. Broad reporting views omit direct patient and clinician names and exact birth dates.                                                                                                             | 5      |
| US-11 | As a report developer, I want separate Gold fact views so counts and amounts remain accurate.                          | Create appointment, encounter, claim, prescription and lab reporting views.                         | Five fact views are available. Each view keeps its original record level. Hospital IDs are derived correctly, and joins do not multiply records.                                                                                                                   | 5      |
| US-12 | As a hospital manager, I want agreed reporting calculations so I can measure hospital performance.                     | Calculate waiting time, inpatient stay, no-show rate, current claim denial rate and lab turnaround. | Each calculation has a written definition. Results match manually checked examples. Claim amounts are reported separately by currency.                                                                                                                             | 5      |
| US-13 | As a support engineer, I want failure notifications so I can respond quickly.                                          | Send alerts when extraction, validation, transformation or report refresh fails.                    | The alert includes the batch ID, failed stage, error summary and investigation link. Patient details are excluded. A test failure produces an alert.                                                                                                               | 3      |
| US-14 | As a reporting owner, I want an alert when the daily report is late so missed runs are detected.                       | Check whether publication completed before an agreed deadline.                                      | The check uses the agreed hospital time zone. It alerts when publication is late, including when the pipeline never started. It does not alert when publication completed on time.                                                                                 | 3      |
| US-15 | As a hospital manager, I want an appointment summary so I can identify departments with more missed appointments.      | Prepare daily appointment totals by hospital and department.                                        | Show total appointments and counts for BOOKED, COMPLETED, CANCELLED and NO_SHOW. Calculate no-show rate as NO_SHOW ÷ (COMPLETED + NO_SHOW) × 100. Return blank when the denominator is zero. Counts match checked sample records.                                  | 5      |
| US-16 | As an operations manager, I want a patient waiting-time summary so I can identify departments with longer waits.       | Calculate the time between patient check-in and first clinician contact.                            | Use completed appointments with valid check-in and seen times. Show average waiting minutes by hospital, department and appointment date. Show how many appointments were included in the calculation.                                                             | 5      |
| US-17 | As a hospital manager, I want an inpatient stay summary so I can compare how long patients stay across departments.    | Prepare completed inpatient stay counts and average stay duration.                                  | Include only CLOSED INPATIENT encounters with valid admission and discharge times. Show completed stays and average stay in days by hospital, department and discharge month. Exclude open and cancelled encounters.                                               | 5      |
| US-18 | As an insurance manager, I want a claim summary so I can review current denials and payer-reported payments.           | Group current claims by hospital, payer and submission month.                                       | Show claim counts by status. Calculate denial rate as DENIED ÷ (DENIED + APPROVED + PAID) × 100. Show billed and paid amounts excluding DRAFT and VOID claims. Keep currencies separate and label results as current claim status.                                 | 5      |
| US-19 | As a laboratory manager, I want a lab turnaround summary so I can identify tests that take longer to finalize.         | Calculate the time from specimen collection to the first final result.                              | Include FINAL and CORRECTED observations with valid collection and first-final times. Show observation count and average turnaround minutes by hospital, test and collection date. A corrected result uses its original first-final time.                          | 5      |
| US-20 | As a hospital manager, I want a medication order summary so I can understand which medications are ordered most often. | Count medication orders by hospital, department and medication name.                                | Include ACTIVE and COMPLETED prescriptions. Exclude CANCELLED prescriptions. Show order counts and distinct patient counts by order month. Count each prescription once. Label the results as orders, because the data does not show medicines dispensed or taken. | 3      |
