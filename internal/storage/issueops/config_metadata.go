package issueops

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
)

// SetConfigInTx sets a configuration value within an existing transaction.
// Normalizes issue_prefix by stripping trailing hyphens.
func SetConfigInTx(ctx context.Context, tx *sql.Tx, key, value string) error {
	if key == "issue_prefix" {
		value = strings.TrimSuffix(value, "-")
	}
	_, err := tx.ExecContext(ctx, "REPLACE INTO config (`key`, value) VALUES (?, ?)", key, value)
	if err != nil {
		return fmt.Errorf("set config %s: %w", key, err)
	}
	return nil
}

// PublishConfigInTx publishes a KV mutation (nil value means delete), or
// initializes issue_prefix if absent. Dolt stages entire tables and commits
// the entire staged root, so refuse any pre-existing config diff or staged
// change before performing the mutation. The transaction pins the snapshot
// through staging and publication.
func PublishConfigInTx(ctx context.Context, tx *sql.Tx, key string, value *string, message, author string) error {
	if key != "issue_prefix" && !strings.HasPrefix(key, "kv.") {
		return fmt.Errorf("unsupported operation-local config key %q", key)
	}
	if key == "issue_prefix" {
		existing, err := GetConfigInTx(ctx, tx, key)
		if err != nil {
			return err
		}
		if existing != "" {
			return nil
		}
	}
	var count int
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM dolt_status WHERE table_name = 'config'").Scan(&count); err != nil {
		return fmt.Errorf("check config status: %w", err)
	}
	if count != 0 {
		return fmt.Errorf("pre-existing uncommitted config changes; run bd dolt commit explicitly")
	}
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM dolt_status WHERE staged = 1").Scan(&count); err != nil {
		return fmt.Errorf("check staged status: %w", err)
	}
	if count != 0 {
		return fmt.Errorf("pre-existing staged changes; run bd dolt commit explicitly")
	}
	if value == nil {
		if err := DeleteConfigInTx(ctx, tx, key); err != nil {
			return err
		}
	} else if err := SetConfigInTx(ctx, tx, key, *value); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM dolt_status WHERE table_name = 'config'").Scan(&count); err != nil {
		return fmt.Errorf("check config mutation: %w", err)
	}
	if count == 0 {
		return nil // Idempotent write or delete of an absent key.
	}
	if _, err := tx.ExecContext(ctx, "CALL DOLT_ADD('config')"); err != nil {
		return fmt.Errorf("stage config: %w", err)
	}
	if author == "" {
		_, err := tx.ExecContext(ctx, "CALL DOLT_COMMIT('-m', ?)", message)
		return err
	}
	_, err := tx.ExecContext(ctx, "CALL DOLT_COMMIT('-m', ?, '--author', ?)", message, author)
	return err
}

// CommitAllInTx returns the actual hash from DOLT_COMMIT on this connection,
// or an empty hash for a clean no-op. An uncommitted config change must not
// be reported as a successful no-op.
func CommitAllInTx(ctx context.Context, tx *sql.Tx, message, author string) (string, error) {
	var hash string
	var err error
	if author == "" {
		err = tx.QueryRowContext(ctx, "CALL DOLT_COMMIT('-Am', ?)", message).Scan(&hash)
	} else {
		err = tx.QueryRowContext(ctx, "CALL DOLT_COMMIT('-Am', ?, '--author', ?)", message, author).Scan(&hash)
	}
	if IsNothingToCommitError(err) {
		var count int
		if statusErr := tx.QueryRowContext(ctx, "SELECT COUNT(*) FROM dolt_status WHERE table_name = 'config'").Scan(&count); statusErr != nil {
			return "", statusErr
		}
		if count == 0 {
			return "", nil
		}
	}
	if err != nil {
		return "", fmt.Errorf("dolt commit: %w", err)
	}
	return hash, nil
}

// GetConfigInTx retrieves a configuration value within an existing transaction.
// Returns ("", nil) if the key does not exist.
func GetConfigInTx(ctx context.Context, tx *sql.Tx, key string) (string, error) {
	var value string
	err := tx.QueryRowContext(ctx, "SELECT value FROM config WHERE `key` = ?", key).Scan(&value)
	if err == sql.ErrNoRows {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("get config %s: %w", key, err)
	}
	return value, nil
}

// GetAllConfigInTx retrieves all configuration key-value pairs within an existing transaction.
func GetAllConfigInTx(ctx context.Context, tx *sql.Tx) (map[string]string, error) {
	rows, err := tx.QueryContext(ctx, "SELECT `key`, value FROM config")
	if err != nil {
		return nil, fmt.Errorf("get all config: %w", err)
	}
	defer rows.Close()

	result := make(map[string]string)
	for rows.Next() {
		var k, v string
		if err := rows.Scan(&k, &v); err != nil {
			return nil, fmt.Errorf("get all config: scan: %w", err)
		}
		result[k] = v
	}
	return result, rows.Err()
}

// SetMetadataInTx sets a metadata value within an existing transaction.
func SetMetadataInTx(ctx context.Context, tx closeGuardWriter, key, value string) error {
	_, err := tx.ExecContext(ctx, "REPLACE INTO metadata (`key`, value) VALUES (?, ?)", key, value)
	if err != nil {
		return fmt.Errorf("set metadata %s: %w", key, err)
	}
	return nil
}

// GetMetadataInTx retrieves a metadata value within an existing transaction.
// Returns ("", nil) if the key does not exist.
func GetMetadataInTx(ctx context.Context, tx *sql.Tx, key string) (string, error) {
	var value string
	err := tx.QueryRowContext(ctx, "SELECT value FROM metadata WHERE `key` = ?", key).Scan(&value)
	if err == sql.ErrNoRows {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("get metadata %s: %w", key, err)
	}
	return value, nil
}

// SetLocalMetadataInTx sets a value in the dolt-ignored local_metadata table
// within an existing transaction. Used for clone-local state that should not
// generate merge conflicts (tip timestamps, version stamps, sync cursors).
func SetLocalMetadataInTx(ctx context.Context, tx *sql.Tx, key, value string) error {
	_, err := tx.ExecContext(ctx, "REPLACE INTO local_metadata (`key`, value) VALUES (?, ?)", key, value)
	if err != nil {
		return fmt.Errorf("set local metadata %s: %w", key, err)
	}
	return nil
}

// GetLocalMetadataInTx retrieves a value from the dolt-ignored local_metadata
// table within an existing transaction. Returns ("", nil) if the key does not exist.
func GetLocalMetadataInTx(ctx context.Context, tx *sql.Tx, key string) (string, error) {
	var value string
	err := tx.QueryRowContext(ctx, "SELECT value FROM local_metadata WHERE `key` = ?", key).Scan(&value)
	if err == sql.ErrNoRows {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("get local metadata %s: %w", key, err)
	}
	return value, nil
}
