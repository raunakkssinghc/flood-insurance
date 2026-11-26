USE FloodInsurance;
SET NOCOUNT ON;
SET XACT_ABORT ON;
CREATE TABLE #claims (id bigint PRIMARY KEY, state_code char(2), loss_date date, building decimal(16,2), contents decimal(16,2), icc decimal(16,2));
CREATE TABLE #terms (id bigint PRIMARY KEY, state_code char(2), starts date, ends date, units int, building bigint, contents bigint);
BULK INSERT #claims FROM '/input/claims.csv' WITH (FORMAT='CSV', ROWTERMINATOR='0x0a', TABLOCK);
BULK INSERT #terms FROM '/input/policies.csv' WITH (FORMAT='CSV', ROWTERMINATOR='0x0a', TABLOCK);
IF (SELECT COUNT_BIG(*) FROM #claims) <> $(ClaimRows) OR (SELECT COUNT_BIG(*) FROM #terms) <> $(PolicyRows)
    THROW 50002, 'Incomplete input', 1;
BEGIN TRAN;
-- Each release is immutable. Import a new slice once; rerunning loads no duplicates.
IF NOT EXISTS (SELECT 1 FROM nfip.claim WITH (UPDLOCK,HOLDLOCK) WHERE release='$(Release)' AND state_code='FL')
    INSERT nfip.claim SELECT '$(Release)', * FROM #claims;
IF NOT EXISTS (SELECT 1 FROM nfip.policy_term WITH (UPDLOCK,HOLDLOCK) WHERE release='$(Release)' AND state_code='FL')
    INSERT nfip.policy_term SELECT '$(Release)', * FROM #terms;
IF (SELECT COUNT_BIG(*) FROM nfip.claim WHERE release='$(Release)' AND state_code='FL') <> $(ClaimRows)
    OR (SELECT COUNT_BIG(*) FROM nfip.policy_term WHERE release='$(Release)' AND state_code='FL') <> $(PolicyRows)
    THROW 50003, 'Loaded counts differ from inputs', 1;
COMMIT;
