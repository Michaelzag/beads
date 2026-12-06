-- Migration 0050: Per-issue holder lineage.
--
-- issues.holder_lineage is an opaque UUID that the database replaces whenever
-- the row's assignee changes, including a change away and back to the same
-- value. Any other edit keeps it. A seat claim receipt records the lineage it
-- saw, so a matching lineage later proves the assignment was never broken.
--
-- This migration's UPDATE trigger keeps the lineage only while the assignee
-- is bytewise unchanged, so a change of case, of trailing spaces, or between
-- NULL and the empty string counts. It ignores a caller-supplied lineage and
-- gives a row without one a new lineage on its next update. 0051 backfills
-- existing rows and adds the INSERT trigger. Until then rows have no lineage,
-- which seat claims refuse. Dolt does not fire UPDATE triggers on the
-- duplicate-key path of INSERT ... ON DUPLICATE KEY UPDATE, so upserts lead
-- with issueops.HolderLineageUpsertAssignment.
--
-- Each step is idempotent. CREATE TRIGGER must stay the final statement: Dolt
-- mis-slices a trigger body that another statement follows in a
-- multi-statement query.

SET @needs_add = (
    SELECT IF(COUNT(*) = 0, 1, 0)
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'issues'
      AND COLUMN_NAME = 'holder_lineage'
);
SET @sql = IF(@needs_add = 1,
    'ALTER TABLE issues ADD COLUMN holder_lineage CHAR(36) NULL',
    'SELECT 1');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;

DROP TRIGGER IF EXISTS issues_holder_lineage_update;
CREATE TRIGGER issues_holder_lineage_update BEFORE UPDATE ON issues FOR EACH ROW
SET NEW.holder_lineage = IF(OLD.holder_lineage IS NOT NULL AND CAST(OLD.assignee AS BINARY) <=> CAST(NEW.assignee AS BINARY), OLD.holder_lineage, UUID());
