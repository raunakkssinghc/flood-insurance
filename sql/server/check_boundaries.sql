USE FloodInsurance;
SET NOCOUNT ON;
SET XACT_ABORT ON;
BEGIN TRAN;
DECLARE @release char(16) = LEFT(REPLACE(CONVERT(char(36),NEWID()),'-',''),16);
INSERT nfip.policy_term VALUES
    (@release, 1, 'FL', '20221201', '20230131', 1, 1000, 100),
    (@release, 2, 'FL', '20230131', '20230228', 3, 2000, 200),
    (@release, 3, 'FL', '20230228', '20230331', 3, 2100, 220);
INSERT nfip.claim VALUES
    (@release, 11, 'FL', '20230131', 200, 20, 0),
    (@release, 12, 'FL', '20230201', 300, 0, 5);
EXEC nfip.refresh_month @release, 'FL', '20230131';
EXEC nfip.refresh_month @release, 'FL', '20230228';
IF NOT EXISTS (SELECT 1 FROM nfip.exposure_month WHERE release=@release AND month_end='20230131'
               AND contracts=1 AND policies=3 AND building=2000 AND contents=200)
    THROW 50004, 'January boundary failed', 1;
IF NOT EXISTS (SELECT 1 FROM nfip.exposure_month WHERE release=@release AND month_end='20230228'
               AND contracts=1 AND policies=3 AND building=2100 AND contents=220)
    THROW 50005, 'Renewal boundary failed', 1;

UPDATE nfip.claim SET building=150 WHERE release=@release AND id=11;
EXEC nfip.refresh_month @release, 'FL', '20230131';
IF NOT EXISTS (SELECT 1 FROM nfip.claim_payout_month WHERE release=@release AND month_end='20230131'
               AND claims=1 AND net_building=150 AND net_contents=20 AND net_icc=0)
    THROW 50006, 'Corrected payment failed', 1;
IF NOT EXISTS (SELECT 1 FROM nfip.claim_payout_month WHERE release=@release AND month_end='20230228'
               AND claims=1 AND net_building=300 AND net_contents=0 AND net_icc=5)
    THROW 50007, 'February changed during January refresh', 1;
ROLLBACK;

BEGIN TRY
    EXEC nfip.refresh_month @release, 'FL', '20240131';
    THROW 50010, 'Refresh accepted a month outside the extract', 1;
END TRY
BEGIN CATCH
    IF ERROR_NUMBER() <> 50008 THROW;
END CATCH;
BEGIN TRY
    EXEC nfip.refresh_month @release, 'FL', '20230131';
    THROW 50011, 'Refresh accepted a release with no input', 1;
END TRY
BEGIN CATCH
    IF ERROR_NUMBER() <> 50009 THROW;
END CATCH;
