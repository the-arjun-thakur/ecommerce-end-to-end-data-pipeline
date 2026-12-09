
# Pipeline Testing and Data Quality Report

## Objective

Validate the completeness, correctness, consistency
and repeatability of the end-to-end data pipeline.

## Testing Environment

- Databricks Free Edition
- PySpark
- Delta Lake
- Notebook: 06_pipeline_testing

## Test Coverage

| Test Category | Acceptance Criteria |
|---|---|
| Table existence | All required tables exist |
| Record counts | Counts reconcile across layers |
| Null validation | Required keys are not null |
| Duplicate validation | No duplicate product keys |
| Business rules | Product values satisfy defined rules |
| Schema validation | Column types match expected types |
| Referential integrity | No orphan fact records |
| Inventory calculation | Inventory value equals price times stock |
| Discount calculation | Discounted price matches expected value |
| Reconciliation | Silver and Gold product values match |
| Idempotency | Unchanged input produces unchanged business data |

## Repeat Execution Testing

1. Capture baseline record counts.
2. Capture unique key counts.
3. Capture business content fingerprints.
4. Execute the complete automated pipeline again.
5. Compare before and after results.
6. Verify that duplicate records are not introduced.

Operational timestamps are excluded from
business content fingerprint comparisons.

## Acceptance Criteria

- Required tables are available.
- Product keys remain unique.
- Required identifiers are not null.
- Fact records reference valid dimensions.
- Business calculations are correct.
- Silver and Gold values reconcile.
- Repeat processing does not introduce duplicates.

## Final Execution Evidence

The actual test counts, passed checks, failed checks
and success rate are available in the final output
of the pipeline testing notebook and the associated
assignment screenshots.

## Evidence References

- Screenshot 53: Schema validation
- Screenshot 54: Referential integrity
- Screenshot 55: Business calculation validation
- Screenshot 56: Silver and Gold reconciliation
- Screenshot 57: Baseline before rerun
- Screenshot 58: Repeat pipeline execution
- Screenshot 59: Idempotency testing
- Screenshot 60: Final data quality report

## Conclusion

The testing framework provides a repeatable
method for evaluating pipeline data quality.

The final execution report is the authoritative
record of actual test outcomes.
