package postgres

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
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
		"-C",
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

func (i *Instance) Rewind(ctx context.Context, targetHost string, targetPort int, user string) error {
	if user == "" {
		user = "postgres"
	}

	connStr := fmt.Sprintf("host=%s port=%d user=%s", targetHost, targetPort, user)

	cmd := exec.CommandContext(ctx,
		i.binaryPath("pg_rewind"),
		"-D", i.cfg.DataDir,
		fmt.Sprintf("--source-server=%s", connStr),
	)

	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("pg_rewind failed: %w (output: %s)", err, string(output))
	}

	standbySignal := filepath.Join(i.cfg.DataDir, "standby.signal")
	if err := os.WriteFile(standbySignal, []byte(""), 0600); err != nil {
		return fmt.Errorf("failed to write standby.signal: %w", err)
	}

	autConf := filepath.Join(i.cfg.DataDir, "postgresql.auto.conf")
	connInfoLine := fmt.Sprintf("\nprimary_conninfo = 'host=%s port=%d user=%s'\n", targetHost, targetPort, user)

	file, err := os.OpenFile(autConf, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return fmt.Errorf("failed to update postgresql.auto.conf: %w", err)
	}
	defer file.Close()

	if _, err := file.WriteString(connInfoLine); err != nil {
		return fmt.Errorf("failed to write postgres.conninfo: %w", err)

	}
	return nil
}
