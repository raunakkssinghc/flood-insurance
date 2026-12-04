USE FloodInsurance;
SET NOCOUNT ON;
SET XACT_ABORT ON;

CREATE TABLE #claims (
    state_hex varchar(256) NOT NULL, loss_date date NOT NULL, claim_rows bigint NOT NULL,
    net_building decimal(24,2), net_contents decimal(24,2), net_icc decimal(24,2)
);
CREATE TABLE #terms (
    state_hex varchar(256) NOT NULL, starts date NOT NULL, ends date NOT NULL,
    active_terms bigint NOT NULL, policies bigint, building bigint, contents bigint
);
BULK INSERT #claims FROM '/input/$(InputDir)/claims.csv'
    WITH (FORMAT = 'CSV', ROWTERMINATOR = '0x0a', KEEPNULLS, TABLOCK);
BULK INSERT #terms FROM '/input/$(InputDir)/terms.csv'
    WITH (FORMAT = 'CSV', ROWTERMINATOR = '0x0a', KEEPNULLS, TABLOCK);
IF (SELECT COUNT_BIG(*) FROM #claims) <> $(ClaimGroups)
    OR (SELECT COUNT_BIG(*) FROM #terms) <> $(TermGroups)
    OR (SELECT SUM(claim_rows) FROM #claims) <> $(SourceClaims)
    OR (SELECT SUM(active_terms) FROM #terms) <> $(SourceTerms)
    THROW 50104, 'Incomplete nationwide staging input', 1;

DECLARE @release char(16) = '$(Release)';
BEGIN TRAN;
IF NOT EXISTS (SELECT 1 FROM nfip_national.release WITH (UPDLOCK, HOLDLOCK) WHERE release = @release)
BEGIN
    INSERT nfip_national.release
        VALUES (@release, 2023, $(ClaimGroups), $(TermGroups), $(SourceClaims), $(SourceTerms));

    -- Assign bytes directly to the UTF-8 column to avoid a legacy code-page conversion.
    INSERT nfip_national.release_state
        SELECT @release, CONVERT(varbinary(128), state_hex, 2),
               CONVERT(varbinary(128), state_hex, 2)
        FROM (SELECT state_hex FROM #claims UNION SELECT state_hex FROM #terms) AS source_states;

    INSERT nfip_national.claim_day WITH (TABLOCK)
        SELECT @release, CONVERT(varbinary(128), state_hex, 2), loss_date, claim_rows, net_building, net_contents, net_icc
        FROM #claims;
    INSERT nfip_national.term_window WITH (TABLOCK)
        SELECT @release, CONVERT(varbinary(128), state_hex, 2), starts, ends, active_terms, policies, building, contents
        FROM #terms;
END;
ELSE IF NOT EXISTS (
    SELECT 1 FROM nfip_national.release
    WHERE release = @release AND report_year = 2023
      AND claim_day_groups = $(ClaimGroups) AND term_window_groups = $(TermGroups)
      AND source_claims = $(SourceClaims) AND source_terms = $(SourceTerms)
)
    THROW 50105, 'The nationwide release already exists with different totals', 1;
IF (SELECT COUNT_BIG(*) FROM nfip_national.claim_day WHERE release = @release) <> $(ClaimGroups)
    OR (SELECT COUNT_BIG(*) FROM nfip_national.term_window WHERE release = @release) <> $(TermGroups)
    OR EXISTS (
        SELECT 1 FROM nfip_national.release_state
        WHERE release = @release AND state_key <> CONVERT(varbinary(128), state_code)
    )
    THROW 50106, 'Stored nationwide aggregate groups or state bytes differ from staging', 1;
COMMIT;
