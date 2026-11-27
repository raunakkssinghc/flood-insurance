IF DB_ID('FloodInsurance') IS NULL CREATE DATABASE FloodInsurance;
GO
USE FloodInsurance;
GO
IF SCHEMA_ID('nfip') IS NULL EXEC('CREATE SCHEMA nfip');
GO
IF OBJECT_ID('nfip.state') IS NULL
    CREATE TABLE nfip.state (state_code char(2) PRIMARY KEY);
IF OBJECT_ID('nfip.calendar_month') IS NULL
    CREATE TABLE nfip.calendar_month (month_end date PRIMARY KEY, CHECK (month_end = EOMONTH(month_end)));
IF OBJECT_ID('nfip.claim') IS NULL
BEGIN
    CREATE TABLE nfip.claim (
        release char(16) NOT NULL, id bigint NOT NULL, state_code char(2) NOT NULL,
        loss_date date NOT NULL, building decimal(16,2), contents decimal(16,2), icc decimal(16,2),
        CONSTRAINT pk_claim PRIMARY KEY NONCLUSTERED (release, id)
    );
    CREATE CLUSTERED COLUMNSTORE INDEX cci_claim ON nfip.claim;
END;
IF OBJECT_ID('nfip.policy_term') IS NULL
BEGIN
    CREATE TABLE nfip.policy_term (
        release char(16) NOT NULL, id bigint NOT NULL, state_code char(2) NOT NULL,
        starts date NOT NULL, ends date NOT NULL, units int, building bigint, contents bigint,
        CONSTRAINT pk_term PRIMARY KEY NONCLUSTERED (release, id)
    );
    CREATE CLUSTERED COLUMNSTORE INDEX cci_term ON nfip.policy_term;
END;
IF OBJECT_ID('nfip.claim_payout_month') IS NULL
    CREATE TABLE nfip.claim_payout_month (
        release char(16), state_code char(2) REFERENCES nfip.state, month_end date REFERENCES nfip.calendar_month,
        claims bigint NOT NULL, net_building decimal(20,2), net_contents decimal(20,2), net_icc decimal(20,2),
        PRIMARY KEY (release, state_code, month_end)
    );
IF OBJECT_ID('nfip.exposure_month') IS NULL
    CREATE TABLE nfip.exposure_month (
        release char(16), state_code char(2) REFERENCES nfip.state, month_end date REFERENCES nfip.calendar_month,
        contracts bigint NOT NULL, policies bigint, building bigint, contents bigint,
        PRIMARY KEY (release, state_code, month_end)
    );
GO
CREATE OR ALTER PROCEDURE nfip.refresh_month
    @release char(16), @state char(2), @month_end date
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    IF @month_end IS NULL OR @month_end <> EOMONTH(@month_end) THROW 50001, 'Expected a month-end date', 1;
    IF @state IS NULL OR @state <> 'FL' OR YEAR(@month_end) <> 2023
        THROW 50008, 'The loaded pilot covers Florida month-ends in 2023', 1;
    IF NOT EXISTS (SELECT 1 FROM nfip.claim WHERE release=@release AND state_code=@state)
        OR NOT EXISTS (SELECT 1 FROM nfip.policy_term WHERE release=@release AND state_code=@state)
        THROW 50009, 'Load both sources for this release and state before refreshing', 1;
    BEGIN TRAN;
    IF NOT EXISTS (SELECT 1 FROM nfip.state WITH (UPDLOCK, HOLDLOCK) WHERE state_code = @state)
        INSERT nfip.state VALUES (@state);
    IF NOT EXISTS (SELECT 1 FROM nfip.calendar_month WITH (UPDLOCK, HOLDLOCK) WHERE month_end = @month_end)
        INSERT nfip.calendar_month VALUES (@month_end);

    DELETE FROM nfip.claim_payout_month WHERE release=@release AND state_code=@state AND month_end=@month_end;
    INSERT nfip.claim_payout_month
        SELECT @release, @state, @month_end, COUNT_BIG(*), SUM(building), SUM(contents), SUM(icc)
        FROM nfip.claim
        WHERE release=@release AND state_code=@state
          AND loss_date > EOMONTH(@month_end,-1) AND loss_date <= @month_end;

    DELETE FROM nfip.exposure_month WHERE release=@release AND state_code=@state AND month_end=@month_end;
    INSERT nfip.exposure_month
        SELECT @release, @state, @month_end, COUNT_BIG(*), SUM(CONVERT(bigint,units)), SUM(building), SUM(contents)
        FROM nfip.policy_term
        WHERE release=@release AND state_code=@state AND starts <= @month_end AND ends > @month_end;
    COMMIT;
END;
GO
