CREATE TEMP TABLE claim_day AS
SELECT hex(COALESCE(NULLIF(TRIM(state), ''), 'UNKNOWN')) AS state_key,
       dateOfLoss AS loss_date, count(*) AS claim_rows,
       sum(netBuildingPaymentAmount) AS net_building,
       sum(netContentsPaymentAmount) AS net_contents,
       sum(netIccPaymentAmount) AS net_icc
FROM read_parquet('data/raw/NfipClaims.parquet')
WHERE dateOfLoss >= DATE '2023-01-01' AND dateOfLoss < DATE '2024-01-01'
GROUP BY 1, 2;

CREATE TEMP TABLE term_window AS
SELECT hex(COALESCE(NULLIF(TRIM(propertyState), ''), 'UNKNOWN')) AS state_key,
       greatest(policyEffectiveDate, DATE '2023-01-31') AS starts,
       least(policyTerminationDate, DATE '2024-01-01') AS ends,
       count(*) AS active_terms, sum(policyCount) AS policies,
       sum(totalBuildingInsuranceCoverage) AS building,
       sum(totalContentsInsuranceCoverage) AS contents
FROM read_parquet('data/raw/NfipPolicies.parquet')
WHERE policyEffectiveDate <= DATE '2023-12-31' AND policyTerminationDate > DATE '2023-01-31'
  AND policyEffectiveDate < policyTerminationDate
GROUP BY 1, 2, 3;
