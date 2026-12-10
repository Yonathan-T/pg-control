package postgres

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

func (i *Instance) CreateStandby(ctx context.Context, primaryHost string, primaryPort int, slotName, user string) error {
	pgVersionPath := filepath.Join(i.cfg.DataDir, "PG_VERSION")

	if _, err := os.Stat(pgVersionPath); err == nil {
		return nil
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("failed to check data directory: %w", err)
	}

	if err := os.MkdirAll(i.cfg.DataDir, 0700); err != nil {
		return fmt.Errorf("failed to create data directory: %w", err)
	}
	_ = os.Chmod(i.cfg.DataDir, 0700)

	if user == "" {
		user = "postgres"
	}

	if slotName == "" {
		slotName = fmt.Sprintf("slot_%d", i.cfg.Port)
	}

	args := []string{
		"-h", primaryHost,
		"-p", strconv.Itoa(primaryPort),
		"-D", i.cfg.DataDir,
		"-U", user,
		"-Fp",
		"-Xs",
		"--checkpoint", "fast",
		"-R",
		"--slot", slotName,
	}

	cmd := exec.CommandContext(ctx, i.binaryPath("pg_basebackup"), args...)
	output, err := cmd.CombinedOutput()
	if err != nil {
		_ = os.RemoveAll(i.cfg.DataDir)
		return fmt.Errorf("pg_basebackup failed: %w (output: %s)", err, string(output))
	}

	return nil
}

// ArchiveDataDir preserves the current data directory before a destructive
// re-clone. The caller must explicitly opt in to this operation.
func (i *Instance) ArchiveDataDir() (string, error) {
	dataDir := filepath.Clean(i.cfg.DataDir)
	archiveDir := fmt.Sprintf("%s.recovery-%s", dataDir, time.Now().UTC().Format("20060102T150405.000000000Z"))

	if _, err := os.Stat(dataDir); err != nil {
		return "", fmt.Errorf("failed to inspect data directory: %w", err)
	}
	if _, err := os.Stat(archiveDir); err == nil {
		return "", fmt.Errorf("recovery directory already exists: %s", archiveDir)
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("failed to inspect recovery directory: %w", err)
	}
	if err := os.Rename(dataDir, archiveDir); err != nil {
		return "", fmt.Errorf("failed to archive data directory to %s: %w", archiveDir, err)
	}

	return archiveDir, nil
}

func (i *Instance) Rewind(ctx context.Context, targetHost string, targetPort int, user string) error {
	if user == "" {
		user = "postgres"
	}

	// Remove standby.signal before pg_rewind in case pg_rewind needs to run
	// single-user crash recovery (which rejects standby.signal).
	// If pg_rewind fails, restore standby.signal so a standby is never left looking like a primary.
	standbySignal := filepath.Join(i.cfg.DataDir, "standby.signal")
	_, statErr := os.Stat(standbySignal)
	hadStandbySignal := statErr == nil
	_ = os.Remove(standbySignal)

	connStr := fmt.Sprintf("host=%s port=%d user=%s", targetHost, targetPort, user)

	cmd := exec.CommandContext(ctx,
		i.binaryPath("pg_rewind"),
		"-D", i.cfg.DataDir,
		fmt.Sprintf("--source-server=%s", connStr),
	)

	output, err := cmd.CombinedOutput()
	if err != nil {
		if hadStandbySignal {
			_ = os.WriteFile(standbySignal, []byte(""), 0600)
		}
		return fmt.Errorf("pg_rewind failed: %w (output: %s)", err, string(output))
	}

	if err := os.WriteFile(standbySignal, []byte(""), 0600); err != nil {
		return fmt.Errorf("failed to write standby.signal: %w", err)
	}

	autoConf := filepath.Join(i.cfg.DataDir, "postgresql.auto.conf")
	if err := upsertAutoConfSetting(autoConf, "primary_conninfo", fmt.Sprintf("'host=%s port=%d user=%s'", targetHost, targetPort, user)); err != nil {
		return fmt.Errorf("failed to update postgresql.auto.conf: %w", err)
	}
	return nil
}

func upsertAutoConfSetting(path, key, value string) error {
	existing, err := os.ReadFile(path)
	if err != nil && !os.IsNotExist(err) {
		return err
	}

	var lines []string
	prefix := key + " ="
	for _, line := range strings.Split(string(existing), "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, prefix) || strings.HasPrefix(trimmed, key+"=") {
			continue
		}
		lines = append(lines, line)
	}

	for len(lines) > 0 && strings.TrimSpace(lines[len(lines)-1]) == "" {
		lines = lines[:len(lines)-1]
	}
	lines = append(lines, fmt.Sprintf("%s = %s", key, value), "")
	return os.WriteFile(path, []byte(strings.Join(lines, "\n")), 0600)
}
