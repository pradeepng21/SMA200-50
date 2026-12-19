-- 0007: store raw prices as traded, keeping the vendor's values beside them.
--
-- Yahoo's Close is split-adjusted as of the moment it is downloaded, so the same date
-- downloaded before and after a split comes back with different numbers. The loader
-- multiplies those splits back out (each response lists the splits it applied), so raw
-- prices are what actually traded and are identical whenever they are fetched.
-- vendor_close and split_multiplier keep the conversion auditable:
--     close = vendor_close * split_multiplier

ALTER TABLE bar_daily_raw
    ADD COLUMN vendor_close     DOUBLE PRECISION,
    ADD COLUMN split_multiplier DOUBLE PRECISION NOT NULL DEFAULT 1;

ALTER TABLE bar_daily_raw
    ADD CONSTRAINT bar_daily_raw_split_multiplier CHECK (split_multiplier > 0);

ALTER TABLE bar_daily_raw_revision
    ADD COLUMN vendor_close     DOUBLE PRECISION,
    ADD COLUMN split_multiplier DOUBLE PRECISION;

-- The dividend as the vendor reported it (split-adjusted like its prices), next to
-- cash_amount, the per-share amount actually paid at the time.
ALTER TABLE corporate_action
    ADD COLUMN vendor_amount DOUBLE PRECISION;

COMMENT ON TABLE bar_daily_raw IS
    'As-traded daily bars per vendor. Insert-only. close = vendor_close * split_multiplier.';
COMMENT ON COLUMN bar_daily_raw.split_multiplier IS
    'Product of split ratios after trade_date known to the vendor response; undoes vendor split adjustment.';
