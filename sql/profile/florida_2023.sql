CREATE TEMP TABLE claims AS
SELECT id, dateOfLoss, countyCode, asOfDate, amountPaidOnBuildingClaim,
       netBuildingPaymentAmount, netContentsPaymentAmount, netIccPaymentAmount,
       totalBldgClaimPmtRecovery, totalContentsClaimPmtRecovery, totalIccClaimPmtRecovery
FROM read_parquet('data/raw/NfipClaims.parquet')
WHERE state = 'FL' AND dateOfLoss >= DATE '2023-01-01' AND dateOfLoss < DATE '2024-01-01';

CREATE TEMP TABLE terms AS
SELECT id, policyEffectiveDate, policyTerminationDate, cancellationDateOfFloodPolicy,
       policyCount, totalBuildingInsuranceCoverage, totalContentsInsuranceCoverage, asOfDate
FROM read_parquet('data/raw/NfipPolicies.parquet')
WHERE propertyState = 'FL' AND policyEffectiveDate < DATE '2024-01-01'
  AND policyTerminationDate > DATE '2023-01-01';

CREATE TEMP TABLE months AS
SELECT last_day(day) AS month_end
FROM generate_series(DATE '2023-01-01', DATE '2023-12-01', INTERVAL 1 MONTH) AS t(day);

CREATE TEMP VIEW claim_profile AS
SELECT count(*) AS claim_rows, count(DISTINCT id) AS distinct_ids,
       count(*) FILTER (WHERE countyCode IS NULL) AS missing_county,
       count(*) FILTER (WHERE amountPaidOnBuildingClaim IS NULL) AS missing_building_payment,
       count(*) FILTER (WHERE amountPaidOnBuildingClaim = 0) AS zero_building_payment,
       count(*) FILTER (WHERE netBuildingPaymentAmount IS NULL OR netContentsPaymentAmount IS NULL
                         OR netIccPaymentAmount IS NULL) AS incomplete_net_payment,
       count(*) FILTER (WHERE totalBldgClaimPmtRecovery > 0 OR totalContentsClaimPmtRecovery > 0
                         OR totalIccClaimPmtRecovery > 0) AS records_with_recoveries
FROM claims;

CREATE TEMP VIEW policy_profile AS
SELECT count(*) AS term_rows, count(DISTINCT id) AS distinct_ids,
       count(*) FILTER (WHERE policyEffectiveDate < DATE '2023-01-01') AS carry_in_terms,
       count(*) FILTER (WHERE policyCount <> 1) AS multiple_or_zero_count,
       count(*) FILTER (WHERE policyCount IS NULL) AS missing_count,
       count(*) FILTER (WHERE policyTerminationDate <= policyEffectiveDate) AS empty_or_reversed_terms,
       count(*) FILTER (WHERE cancellationDateOfFloodPolicy IS NOT NULL) AS cancellations,
       count(*) FILTER (WHERE totalBuildingInsuranceCoverage IS NULL OR totalContentsInsuranceCoverage IS NULL) AS missing_coverage
FROM terms;

CREATE TEMP VIEW monthly_claims AS
SELECT m.month_end AS loss_month_end, count(c.id) AS claim_rows,
       sum(netBuildingPaymentAmount) AS net_building_paid,
       sum(netContentsPaymentAmount) AS net_contents_paid, sum(netIccPaymentAmount) AS net_icc_paid
FROM months m LEFT JOIN claims c ON last_day(c.dateOfLoss) = m.month_end
GROUP BY m.month_end ORDER BY m.month_end;

CREATE TEMP VIEW monthly_exposure AS
SELECT m.month_end, count(t.id) AS active_term_rows, sum(t.policyCount) AS policies_in_force,
       sum(t.totalBuildingInsuranceCoverage) AS building_coverage,
       sum(t.totalContentsInsuranceCoverage) AS contents_coverage
FROM months m LEFT JOIN terms t ON t.policyEffectiveDate <= m.month_end
                               AND t.policyTerminationDate > m.month_end
GROUP BY m.month_end ORDER BY m.month_end;
