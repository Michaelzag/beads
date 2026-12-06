SET @needs_drop = (
    SELECT IF(COUNT(*) = 1, 1, 0)
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'events'
      AND COLUMN_NAME = 'provenance_issue_id'
);
SET @sql = IF(@needs_drop = 1,
    'ALTER TABLE events DROP COLUMN provenance_issue_id',
    'SELECT 1');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @needs_drop = (
    SELECT IF(COUNT(*) = 1, 1, 0)
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'events'
      AND COLUMN_NAME = 'provenance_signature'
);
SET @sql = IF(@needs_drop = 1,
    'ALTER TABLE events DROP COLUMN provenance_signature',
    'SELECT 1');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @needs_drop = (
    SELECT IF(COUNT(*) = 1, 1, 0)
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'events'
      AND COLUMN_NAME = 'provenance_version'
);
SET @sql = IF(@needs_drop = 1,
    'ALTER TABLE events DROP COLUMN provenance_version',
    'SELECT 1');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @needs_drop = (
    SELECT IF(COUNT(*) = 1, 1, 0)
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'events'
      AND COLUMN_NAME = 'project_id'
);
SET @sql = IF(@needs_drop = 1,
    'ALTER TABLE events DROP COLUMN project_id',
    'SELECT 1');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @needs_drop = (
    SELECT IF(COUNT(*) = 1, 1, 0)
    FROM INFORMATION_SCHEMA.COLUMNS
    WHERE TABLE_SCHEMA = DATABASE()
      AND TABLE_NAME = 'events'
      AND COLUMN_NAME = 'repository_id'
);
SET @sql = IF(@needs_drop = 1,
    'ALTER TABLE events DROP COLUMN repository_id',
    'SELECT 1');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;
