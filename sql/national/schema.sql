IF DB_ID('FloodInsurance') IS NULL CREATE DATABASE FloodInsurance;
GO
USE FloodInsurance;
GO
IF SCHEMA_ID('nfip_national') IS NULL EXEC('CREATE SCHEMA nfip_national');
GO
IF OBJECT_ID('nfip_national.release') IS NULL
    CREATE TABLE nfip_national.release (
        release char(16) NOT NULL PRIMARY KEY,
        report_year smallint NOT NULL CHECK (report_year = 2023),
        claim_day_groups bigint NOT NULL, term_window_groups bigint NOT NULL,
        source_claims bigint NOT NULL, source_terms bigint NOT NULL
    );
IF OBJECT_ID('nfip_national.release_state') IS NULL
    CREATE TABLE nfip_national.release_state (
        release char(16) NOT NULL REFERENCES nfip_national.release,
        state_key varbinary(128) NOT NULL,
        state_code varchar(128) COLLATE Latin1_General_100_BIN2_UTF8 NOT NULL,
        PRIMARY KEY (release, state_key)
    );
IF OBJECT_ID('nfip_national.calendar_month') IS NULL
    CREATE TABLE nfip_national.calendar_month (
        month_end date NOT NULL PRIMARY KEY CHECK (YEAR(month_end) = 2023 AND month_end = EOMONTH(month_end))
    );
IF OBJECT_ID('nfip_national.claim_day') IS NULL
BEGIN
    CREATE TABLE nfip_national.claim_day (
        release char(16) NOT NULL, state_key varbinary(128) NOT NULL, loss_date date NOT NULL,
        claim_rows bigint NOT NULL, net_building decimal(24,2), net_contents decimal(24,2), net_icc decimal(24,2)
    );
    CREATE CLUSTERED COLUMNSTORE INDEX cci_claim_day ON nfip_national.claim_day;
END;
IF OBJECT_ID('nfip_national.term_window') IS NULL
BEGIN
    CREATE TABLE nfip_national.term_window (
        release char(16) NOT NULL, state_key varbinary(128) NOT NULL, starts date NOT NULL, ends date NOT NULL,
        active_terms bigint NOT NULL, policies bigint, building bigint, contents bigint
    );
    CREATE CLUSTERED COLUMNSTORE INDEX cci_term_window ON nfip_national.term_window;
END;
IF OBJECT_ID('nfip_national.claim_payout_month') IS NULL
    CREATE TABLE nfip_national.claim_payout_month (
        release char(16) NOT NULL, state_key varbinary(128) NOT NULL,
        month_end date NOT NULL REFERENCES nfip_national.calendar_month, claim_rows bigint NOT NULL,
        net_building decimal(24,2), net_contents decimal(24,2), net_icc decimal(24,2),
        PRIMARY KEY (release, state_key, month_end),
        FOREIGN KEY (release, state_key) REFERENCES nfip_national.release_state
    );
IF OBJECT_ID('nfip_national.exposure_month') IS NULL
    CREATE TABLE nfip_national.exposure_month (
        release char(16) NOT NULL, state_key varbinary(128) NOT NULL,
        month_end date NOT NULL REFERENCES nfip_national.calendar_month, active_terms bigint NOT NULL,
        policies bigint, building bigint, contents bigint,
        PRIMARY KEY (release, state_key, month_end),
        FOREIGN KEY (release, state_key) REFERENCES nfip_national.release_state
    );
GO
CREATE OR ALTER PROCEDURE nfip_national.refresh_month
    @release varchar(128), @month_end date
AS
BEGIN
    SET NOCOUNT ON;
    SET XACT_ABORT ON;
    IF @month_end IS NULL OR YEAR(@month_end) <> 2023 OR @month_end <> EOMONTH(@month_end)
        THROW 50101, 'Expected a 2023 month-end date', 1;
    IF @release IS NULL OR DATALENGTH(@release) <> 16
       OR @release COLLATE Latin1_General_100_BIN2 LIKE '%[^0-9a-f]%'
        THROW 50102, 'Expected a 16-character release key', 1;
    BEGIN TRAN;
    IF NOT EXISTS (
        SELECT 1 FROM nfip_national.release WITH (UPDLOCK, HOLDLOCK)
        WHERE release = @release AND report_year = 2023
    )
        THROW 50103, 'Load the nationwide release before refreshing marts', 1;
    IF NOT EXISTS (SELECT 1 FROM nfip_national.calendar_month WITH (UPDLOCK, HOLDLOCK) WHERE month_end = @month_end)
        INSERT nfip_national.calendar_month VALUES (@month_end);

    DELETE FROM nfip_national.claim_payout_month WHERE release = @release AND month_end = @month_end;
    INSERT nfip_national.claim_payout_month
        SELECT @release, s.state_key, @month_end, COALESCE(c.claim_rows, 0),
               c.net_building, c.net_contents, c.net_icc
        FROM nfip_national.release_state AS s
        LEFT JOIN (
            SELECT state_key, SUM(claim_rows) AS claim_rows, SUM(net_building) AS net_building,
                   SUM(net_contents) AS net_contents, SUM(net_icc) AS net_icc
            FROM nfip_national.claim_day
            WHERE release = @release AND loss_date > EOMONTH(@month_end, -1) AND loss_date <= @month_end
            GROUP BY state_key
        ) AS c ON c.state_key = s.state_key
        WHERE s.release = @release;

    DELETE FROM nfip_national.exposure_month WHERE release = @release AND month_end = @month_end;
    INSERT nfip_national.exposure_month
        SELECT @release, s.state_key, @month_end, COALESCE(p.active_terms, 0),
               p.policies, p.building, p.contents
        FROM nfip_national.release_state AS s
        LEFT JOIN (
            SELECT state_key, SUM(active_terms) AS active_terms, SUM(policies) AS policies,
                   SUM(building) AS building, SUM(contents) AS contents
            FROM nfip_national.term_window
            WHERE release = @release AND starts <= @month_end AND ends > @month_end
            GROUP BY state_key
        ) AS p ON p.state_key = s.state_key
        WHERE s.release = @release;
    COMMIT;
END;
GO
