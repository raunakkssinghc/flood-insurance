COPY (
    SELECT id, dateOfLoss, state, netBuildingPaymentAmount
    FROM read_parquet('data/raw/NfipClaims.parquet')
    WHERE state = 'FL' AND year(dateOfLoss) = 2023
    ORDER BY id LIMIT 200
) TO 'data/replay_claims.parquet' (FORMAT parquet);
