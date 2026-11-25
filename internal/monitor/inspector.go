package monitor

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

type WalReceiverStatus struct {
	Connected          bool
	Status             string
	FlushedLSN         string
	LastMsgReceiptTime time.Time
}

type NodeState struct {
	IsReady    bool
	IsRecovery bool
	CurrentLSN string
	TimelineID int
}

type Inspector struct {
	connString string
}

func NewInspector(connString string) *Inspector {
	return &Inspector{
		connString: connString,
	}
}

func (i *Inspector) GetState(ctx context.Context) (*NodeState, error) {
	conn, err := pgx.Connect(ctx, i.connString)
	if err != nil {
		return nil, fmt.Errorf("unable to connect to database: %w", err)
	}
	defer conn.Close(context.Background())
	state := &NodeState{}

	err = conn.QueryRow(ctx, "SELECT pg_is_in_recovery()").Scan(&state.IsRecovery)
	if err != nil {
		return nil, fmt.Errorf("failed to check recovery status: %w", err)
	}

	state.IsReady = true
	if !state.IsRecovery {
		err = conn.QueryRow(ctx, "SELECT pg_current_wal_lsn()::text").Scan(&state.CurrentLSN)
		if err != nil {
			return nil, fmt.Errorf("failed to get current LSN: %w", err)
		}
	} else {
		err = conn.QueryRow(ctx, "SELECT coalesce(pg_last_wal_replay_lsn()::text, '')").Scan(&state.CurrentLSN)
		if err != nil {
			return nil, fmt.Errorf("failed to get replay LSN: %w", err)
		}

	}
	err = conn.QueryRow(ctx, "SELECT timeline_id FROM pg_control_checkpoint()").Scan(&state.TimelineID)
	if err != nil {
		return nil, fmt.Errorf("failed to get timeline ID: %w", err)
	}
	return state, nil
}

func (i *Inspector) GetReceiverStatus(ctx context.Context) (*WalReceiverStatus, error) {
	conn, err := pgx.Connect(ctx, i.connString)
	if err != nil {
		return nil, fmt.Errorf("unable to connect to database: %w", err)
	}
	defer conn.Close(context.Background())

	status := &WalReceiverStatus{}
	err = conn.QueryRow(ctx, "SELECT status, flushed_lsn::text, last_msg_receipt_time FROM pg_stat_wal_receiver").Scan(&status.Status, &status.FlushedLSN, &status.LastMsgReceiptTime)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return &WalReceiverStatus{Connected: false, Status: "disconnected"}, nil
		}
		return nil, fmt.Errorf("failed to query wal receiver status: %w", err)
	}
	status.Connected = true
	return status, nil
}
