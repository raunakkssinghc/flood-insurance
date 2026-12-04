WITH months AS (
    SELECT last_day(day) AS month_end
    FROM generate_series(DATE '2023-01-01', DATE '2023-12-01', INTERVAL 1 MONTH) AS t(day)
), claims AS (
    SELECT coalesce(NULLIF(TRIM(state), ''), 'UNKNOWN') AS state_code,
           dateOfLoss, netBuildingPaymentAmount, netContentsPaymentAmount, netIccPaymentAmount
    FROM read_parquet('data/raw/NfipClaims.parquet')
    WHERE dateOfLoss >= DATE '2023-01-01' AND dateOfLoss < DATE '2024-01-01'
), terms AS (
    SELECT coalesce(NULLIF(TRIM(propertyState), ''), 'UNKNOWN') AS state_code,
           policyEffectiveDate, policyTerminationDate, policyCount,
           totalBuildingInsuranceCoverage, totalContentsInsuranceCoverage
    FROM read_parquet('data/raw/NfipPolicies.parquet')
    WHERE policyEffectiveDate <= DATE '2023-12-31' AND policyTerminationDate > DATE '2023-01-31'
      AND policyEffectiveDate < policyTerminationDate
), states AS (
    SELECT state_code FROM claims UNION SELECT state_code FROM terms
), payouts AS (
    SELECT state_code, last_day(dateOfLoss) AS month_end, count(*) AS claim_rows,
           sum(netBuildingPaymentAmount) AS net_building,
           sum(netContentsPaymentAmount) AS net_contents, sum(netIccPaymentAmount) AS net_icc
    FROM claims GROUP BY 1, 2
), exposure AS (
    SELECT state_code, month_end, count(*) AS active_terms, sum(policyCount) AS policies,
           sum(totalBuildingInsuranceCoverage) AS building, sum(totalContentsInsuranceCoverage) AS contents
    FROM terms JOIN months ON policyEffectiveDate <= month_end AND policyTerminationDate > month_end
    GROUP BY 1, 2
)
SELECT hex(state_code) AS state_key, month_end, coalesce(claim_rows, 0),
       net_building, net_contents, net_icc, coalesce(active_terms, 0), policies, building, contents
FROM states CROSS JOIN months
LEFT JOIN payouts USING (state_code, month_end)
LEFT JOIN exposure USING (state_code, month_end)
ORDER BY state_key, month_end;
