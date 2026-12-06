-- Migration 0051: Give existing issues a holder lineage (0050) and every new
-- issue a fresh one.
--
-- The backfill keeps updated_at. The INSERT trigger always replaces a
-- caller-supplied lineage.
--
-- Each step is idempotent. CREATE TRIGGER must stay the final statement: Dolt
-- mis-slices a trigger body that another statement follows in a
-- multi-statement query.

UPDATE issues SET holder_lineage = UUID(), updated_at = updated_at WHERE holder_lineage IS NULL;

DROP TRIGGER IF EXISTS issues_holder_lineage_insert;
CREATE TRIGGER issues_holder_lineage_insert BEFORE INSERT ON issues FOR EACH ROW
SET NEW.holder_lineage = UUID();
