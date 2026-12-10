package postgres

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
)

type Config struct {
	DataDir string
	Port    int
	BinDir  string
}

type Instance struct {
	cfg Config
}

func NewInstance(cfg Config) *Instance {
	return &Instance{cfg: cfg}
}

func (i *Instance) binaryPath(name string) string {
	if i.cfg.BinDir != "" {
		return filepath.Join(i.cfg.BinDir, name)
	}
	return name
}

func (i *Instance) InitDB(ctx context.Context) error {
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

	cmd := exec.CommandContext(ctx, i.binaryPath("initdb"),
		"-D", i.cfg.DataDir,
		"-U", "postgres",
		"-A", "trust",
		"--encoding=UTF8",
		"--locale=C",
	)
	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("initdb failed: %w (output: %s)", err, string(output))
	}

	autoConf := filepath.Join(i.cfg.DataDir, "postgresql.auto.conf")
	f, err := os.OpenFile(autoConf, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return fmt.Errorf("failed to open postgresql.auto.conf: %w", err)
	}
	defer f.Close()

	walConfig := "\nwal_keep_size = '256MB'\nwal_log_hints = on\n"
	if _, err := f.WriteString(walConfig); err != nil {
		return fmt.Errorf("failed to write WAL config: %w", err)
	}

	return nil
}

func (i *Instance) Start(ctx context.Context) error {
	logFile := filepath.Join(i.cfg.DataDir, "postgresql.log")

	cmd := exec.CommandContext(ctx, i.binaryPath("pg_ctl"), "start",
		"-D", i.cfg.DataDir,
		"-l", logFile,
		"-o", fmt.Sprintf("-p %d", i.cfg.Port),
		"-w",
		"-t", "60",
	)
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("pg_ctl start failed: %w (check %s for details)", err, logFile)
	}

	return nil
}

func (i *Instance) Stop(ctx context.Context, mode string) error {
	pidFile := filepath.Join(i.cfg.DataDir, "postmaster.pid")

	if _, err := os.Stat(pidFile); os.IsNotExist(err) {
		return nil
	}

	if mode == "" {
		mode = "fast"
	}
	cmd := exec.CommandContext(ctx, i.binaryPath("pg_ctl"), "stop",
		"-D", i.cfg.DataDir,
		"-m", mode,
		"-w",
		"-t", "60",
	)
	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("pg_ctl stop failed: %w (output: %s)", err, string(output))
	}
	return nil
}

func (i *Instance) Promote(ctx context.Context) error {
	standbySignal := filepath.Join(i.cfg.DataDir, "standby.signal")

	if _, err := os.Stat(standbySignal); os.IsNotExist(err) {
		return fmt.Errorf("instance is not in standby mode (standby.signal not found)")
	}

	cmd := exec.CommandContext(ctx, i.binaryPath("pg_ctl"), "promote",
		"-D", i.cfg.DataDir,
		"-w",
		"-t", "60",
	)
	output, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("pg_ctl promote failed: %w (output: %s)", err, string(output))
	}
	return nil
}

func (i *Instance) IsReady(ctx context.Context) (bool, error) {
	cmd := exec.CommandContext(ctx, i.binaryPath("pg_isready"),
		"-h", "127.0.0.1",
		"-p", strconv.Itoa(i.cfg.Port),
	)
	output, err := cmd.CombinedOutput()
	if err == nil {
		return true, nil
	}

	exitErr, ok := errors.AsType[*exec.ExitError](err)
	if ok {
		switch exitErr.ExitCode() {
		case 1, 2:
			return false, nil
		case 3:
			return false, fmt.Errorf("pg_isready invalid parameters: %s", string(output))
		}
	}
	return false, fmt.Errorf("failed to run pg_isready: %w", err)
}
