package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Yonathan-T/pgcontrol/internal/monitor"
	"github.com/Yonathan-T/pgcontrol/internal/postgres"
)

type DiscoveryResult struct {
	PrimaryFound    bool
	PrimaryPort     int
	TimelineID      int
	PrimaryPorts    []int
	PrimaryConflict bool
}

func main() {
	dataDir := flag.String("data-dir", "", "Path to Postgres data directory (defaults to ./tmp/node_<port>)")
	port := flag.Int("port", 5432, "Postgres port for this node")
	peersFlag := flag.String("peers", "5432,5433,5434", "Comma-separated list of all cluster peer ports")
	forceReclone := flag.Bool("force-reclone", false, "On pg_rewind failure, preserve the local data directory and re-clone from the primary")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var peers []int
	for _, pStr := range strings.Split(*peersFlag, ",") {
		p, err := strconv.Atoi(strings.TrimSpace(pStr))
		if err == nil {
			peers = append(peers, p)
		}
	}

	if *dataDir == "" {
		*dataDir = fmt.Sprintf("./tmp/node_%d", *port)
	}

	log.Printf("Starting pg-agent for port %d (data: %s)...", *port, *dataDir)

	inst := postgres.NewInstance(postgres.Config{
		DataDir: *dataDir,
		Port:    *port,
	})

	log.Printf("[Discovery] Scanning peers: %v...", peers)
	discovery := discoverPeers(ctx, *port, peers)
	if discovery.PrimaryConflict {
		log.Fatalf("[Discovery] Multiple primaries detected on ports %v. Refusing to join a split-brain cluster.", discovery.PrimaryPorts)
	}

	dataExists := false
	if _, err := os.Stat(filepath.Join(*dataDir, "PG_VERSION")); err == nil {
		dataExists = true
	}

	if discovery.PrimaryFound {
		log.Printf("[Discovery] Active PRIMARY found on port %d (Timeline %d)!", discovery.PrimaryPort, discovery.TimelineID)

		if dataExists {
			_, standbyErr := os.Stat(filepath.Join(*dataDir, "standby.signal"))
			if os.IsNotExist(standbyErr) {
				log.Println("[Bootstrap] Local node was previously a PRIMARY. Running pg_rewind...")
				if err := inst.Rewind(ctx, "127.0.0.1", discovery.PrimaryPort, "postgres"); err != nil {
					if !*forceReclone {
						log.Fatalf("Rewind error: %v\n[Bootstrap] Local data was preserved. Resolve the WAL issue or rerun with --force-reclone to archive this directory and clone from the current primary.", err)
					}
					archiveDir, archiveErr := inst.ArchiveDataDir()
					if archiveErr != nil {
						log.Fatalf("[Bootstrap] Could not archive local data before re-cloning: %v", archiveErr)
					}
					log.Printf("[Bootstrap] pg_rewind unavailable; preserved old data at %s", archiveDir)
					if err := cloneStandby(ctx, inst, *port, discovery.PrimaryPort); err != nil {
						log.Fatalf("[Bootstrap] Re-clone error: %v", err)
					}
					log.Println("[Bootstrap] Re-clone complete! Standby ready.")
				} else {
					log.Println("Rewind complete! Converted to STANDBY.")
				}
			} else {
				log.Println("[Bootstrap] Local node is already configured as a STANDBY. Skipping rewind.")
			}
		} else {
			log.Println("[Bootstrap] Fresh node. Running pg_basebackup...")
			if err := cloneStandby(ctx, inst, *port, discovery.PrimaryPort); err != nil {
				log.Fatalf("CreateStandby error: %v", err)
			}
			log.Println("Clone complete! Standby ready.")
		}
	} else {
		minPort := peers[0]
		for _, p := range peers {
			if p < minPort {
				minPort = p
			}
		}

		if *port == minPort {
			log.Printf("[Bootstrap] No primary found. I am the lowest port (%d). Bootstrapping as initial PRIMARY...", *port)
			if err := inst.InitDB(ctx); err != nil {
				log.Fatalf("InitDB error: %v", err)
			}
		} else {
			log.Fatalf("[Bootstrap] No primary found and I am not the bootstrap node (port %d != %d). Start port %d first!", *port, minPort, minPort)
		}
	}

	log.Printf("Starting PostgreSQL on port %d...", *port)
	if err := inst.Start(ctx); err != nil {
		log.Fatalf("Start error: %v", err)
	}

	connStr := fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres", *port)
	insp := monitor.NewInspector(connStr)

	time.Sleep(500 * time.Millisecond)
	state, err := insp.GetState(ctx)
	if err != nil {
		log.Printf("Inspector error: %v", err)
	} else {
		role := "PRIMARY"
		if state.IsRecovery {
			role = "REPLICA"
			go runFailoverWatcher(ctx, *port, peers, inst, insp, *forceReclone)
		} else {
			go runPrimaryFencingWatcher(ctx, *port, peers, inst)
		}
		log.Printf("Node Online! Role: %s | LSN: %s | Timeline: %d", role, state.CurrentLSN, state.TimelineID)
	}

	log.Printf("pg-agent on port %d running. Press Ctrl+C to stop.", *port)
	<-ctx.Done()

	log.Println("Shutting down gracefully...")
	cleanupCtx := context.Background()
	if err := inst.Stop(cleanupCtx, "fast"); err != nil {
		log.Printf("Error stopping postgres: %v", err)
	} else {
		log.Println("PostgreSQL stopped cleanly.")
	}
}

func runFailoverWatcher(ctx context.Context, selfPort int, peers []int, inst *postgres.Instance, insp *monitor.Inspector, forceReclone bool) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	consecutiveFailures := 0
	failoverThreshold := 5

	log.Println("[Watcher] Monitoring replication stream for Primary...")

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			status, err := insp.GetReceiverStatus(ctx)
			if err != nil {
				log.Printf("[Watcher] Error checking receiver status: %v", err)
				continue
			}

			if status.Connected && status.Status == "streaming" {
				if consecutiveFailures > 0 {
					log.Println("[Watcher] Connection to primary restored.")
					consecutiveFailures = 0
				}
				continue
			}

			consecutiveFailures++
			log.Printf("[Watcher] Primary disconnected! (%d/%d seconds)", consecutiveFailures, failoverThreshold)

			if consecutiveFailures >= failoverThreshold {
				log.Println("[Election] Primary dead. Running peer election among surviving replicas...")
				won, winnerPort := shouldIPromote(ctx, selfPort, peers, insp)

				if won {
					log.Println("[FAILOVER] Won election! Promoting this node to PRIMARY...")
					if err := inst.Promote(ctx); err != nil {
						log.Fatalf("[FAILOVER ERROR] Failed to promote instance: %v", err)
					}

					time.Sleep(500 * time.Millisecond)
					for _, peerPort := range peers {
						if peerPort == selfPort {
							continue
						}
						slotName := fmt.Sprintf("slot_%d", peerPort)
						if err := insp.EnsureReplicationSlot(ctx, slotName); err != nil {
							log.Printf("[FAILOVER WARN] Could not pre-create slot %s: %v", slotName, err)
						}
					}

					newState, err := insp.GetState(ctx)
					if err == nil {
						log.Printf("[FAILOVER COMPLETE] Node is now PRIMARY! Timeline: %d | LSN: %s", newState.TimelineID, newState.CurrentLSN)
					}
					go runPrimaryFencingWatcher(ctx, selfPort, peers, inst)
					return
				}
				if winnerPort == 0 {
					// No quorum means there is no safe failover or reparenting action.
					consecutiveFailures = 0
					continue
				}

				log.Printf("[Election] Lost election to port %d. Waiting for winner to promote...", winnerPort)
				if err := waitForWinnerPromotion(ctx, winnerPort, 10*time.Second); err != nil {
					log.Printf("[Reparent WARN] Winner %d promotion check failed: %v", winnerPort, err)
					consecutiveFailures = 0
					continue
				}

				log.Printf("[Reparent] Stopping local standby and rewinding to new primary on port %d...", winnerPort)
				if err := inst.Stop(ctx, "fast"); err != nil {
					log.Fatalf("[Reparent] Stop error: %v", err)
				}
				if err := inst.Rewind(ctx, "127.0.0.1", winnerPort, "postgres"); err != nil {
					if !forceReclone {
						log.Printf("[Reparent] Rewind error: %v. Local data was preserved; rerun with --force-reclone to archive and re-clone it.", err)
						return
					}
					archiveDir, archiveErr := inst.ArchiveDataDir()
					if archiveErr != nil {
						log.Printf("[Reparent] Could not archive local data before re-cloning: %v", archiveErr)
						return
					}
					log.Printf("[Reparent] pg_rewind unavailable; preserved old data at %s", archiveDir)
					if err := cloneStandby(ctx, inst, selfPort, winnerPort); err != nil {
						log.Printf("[Reparent] Re-clone error: %v", err)
						return
					}
				}

				winnerInsp := monitor.NewInspector(fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres", winnerPort))
				slotName := fmt.Sprintf("slot_%d", selfPort)
				if err := winnerInsp.EnsureReplicationSlot(ctx, slotName); err != nil {
					log.Printf("[Reparent WARN] Could not ensure slot %s on new primary: %v", slotName, err)
				}

				if err := inst.Start(ctx); err != nil {
					log.Fatalf("[Reparent] Start error: %v", err)
				}

				streaming := false
				for attempt := 0; attempt < 10; attempt++ {
					time.Sleep(500 * time.Millisecond)
					recStatus, err := insp.GetReceiverStatus(ctx)
					if err == nil && recStatus.Connected && recStatus.Status == "streaming" {
						streaming = true
						break
					}
				}
				if streaming {
					log.Printf("[Reparent] Verified streaming from new PRIMARY on port %d!", winnerPort)
				} else {
					log.Printf("[Reparent WARN] Started, but walreceiver is not streaming from port %d yet.", winnerPort)
				}
				consecutiveFailures = 0
			}
		}
	}
}

func cloneStandby(ctx context.Context, inst *postgres.Instance, selfPort, primaryPort int) error {
	slotName := fmt.Sprintf("slot_%d", selfPort)
	primaryInsp := monitor.NewInspector(fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres", primaryPort))
	if err := primaryInsp.EnsureReplicationSlot(ctx, slotName); err != nil {
		return fmt.Errorf("failed to ensure replication slot %s: %w", slotName, err)
	}
	if err := inst.CreateStandby(ctx, "127.0.0.1", primaryPort, slotName, "postgres"); err != nil {
		return err
	}
	return nil
}

func shouldIPromote(ctx context.Context, selfPort int, peers []int, insp *monitor.Inspector) (bool, int) {
	myState, err := insp.GetState(ctx)
	if err != nil {
		log.Printf("[Election] Unable to read local state: %v", err)
		return false, 0
	}
	myLSN, err := parseLSN(myState.CurrentLSN)
	if err != nil {
		log.Printf("[Election] Invalid local LSN %q: %v. Refusing to promote!", myState.CurrentLSN, err)
		return false, 0
	}

	bestPort := selfPort
	bestLSN := myLSN
	reachable := 1

	for _, peerPort := range peers {
		if peerPort == selfPort {
			continue
		}

		checkCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		peerInsp := monitor.NewInspector(fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres", peerPort))
		peerState, err := peerInsp.GetState(checkCtx)
		cancel()

		if err != nil || !peerState.IsReady {
			continue
		}
		reachable++

		if !peerState.IsRecovery {
			if peerState.TimelineID > myState.TimelineID {
				// A peer has already promoted on a newer timeline, so follow it.
				return false, peerPort
			}
			log.Printf("[Election] Reachable PRIMARY detected on port %d (timeline %d). Refusing automatic promotion.", peerPort, peerState.TimelineID)
			return false, 0
		}

		peerLSN, err := parseLSN(peerState.CurrentLSN)
		if err != nil {
			log.Printf("[Election] Invalid LSN %q from peer %d: %v. Refusing to promote!", peerState.CurrentLSN, peerPort, err)
			return false, 0
		}
		if peerLSN > bestLSN || (peerLSN == bestLSN && peerPort < bestPort) {
			bestLSN = peerLSN
			bestPort = peerPort
		}
	}

	quorum := (len(peers) / 2) + 1
	if reachable < quorum {
		log.Printf("[Election] Quorum not met (%d/%d reachable). Refusing to promote!", reachable, quorum)
		return false, 0
	}

	return bestPort == selfPort, bestPort
}

func waitForWinnerPromotion(ctx context.Context, winnerPort int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	winnerInsp := monitor.NewInspector(fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres", winnerPort))

	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		checkCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		state, err := winnerInsp.GetState(checkCtx)
		cancel()

		if err == nil && state.IsReady && !state.IsRecovery {
			return nil
		}
		time.Sleep(250 * time.Millisecond)
	}
	return fmt.Errorf("timed out waiting for port %d to finish promotion", winnerPort)
}

// runPrimaryFencingWatcher acts as a dead-man's switch for the Primary.
// Once cluster quorum has been observed at least once, losing quorum for 5 consecutive
// seconds causes the Primary to self-fence (stop immediately) to prevent split-brain writes.
func runPrimaryFencingWatcher(ctx context.Context, selfPort int, peers []int, inst *postgres.Instance) {
	quorum := (len(peers) / 2) + 1
	if quorum <= 1 {
		return
	}

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	seenQuorum := false
	lostQuorumSeconds := 0
	fencingThreshold := 5

	log.Printf("[Fencing] Primary self-fencing armed (requires %d/%d peers once cluster forms)...", quorum, len(peers))

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			reachable := 1
			for _, peerPort := range peers {
				if peerPort == selfPort {
					continue
				}
				checkCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
				peerInsp := monitor.NewInspector(fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres", peerPort))
				state, err := peerInsp.GetState(checkCtx)
				cancel()

				if err == nil && state.IsReady {
					reachable++
				}
			}

			if reachable >= quorum {
				if !seenQuorum {
					log.Printf("[Fencing] Cluster quorum observed (%d/%d). Dead-man switch active.", reachable, len(peers))
				}
				seenQuorum = true
				lostQuorumSeconds = 0
				continue
			}

			if !seenQuorum {
				continue // Still waiting for initial replicas to join on cold boot
			}

			lostQuorumSeconds++
			log.Printf("[Fencing] Lost cluster quorum (%d/%d reachable, %d/%ds)!", reachable, quorum, lostQuorumSeconds, fencingThreshold)

			if lostQuorumSeconds >= fencingThreshold {
				log.Println("[FENCING] Quorum lost! Stopping local PRIMARY immediately to prevent split-brain...")
				if err := inst.Stop(context.Background(), "immediate"); err != nil {
					log.Printf("[FENCING ERROR] Failed to stop primary: %v", err)
				}
				return
			}
		}
	}
}

func parseLSN(lsn string) (uint64, error) {
	parts := strings.Split(lsn, "/")
	if len(parts) != 2 {
		return 0, fmt.Errorf("invalid LSN format: %s", lsn)
	}
	high, err := strconv.ParseUint(parts[0], 16, 32)
	if err != nil {
		return 0, err
	}
	low, err := strconv.ParseUint(parts[1], 16, 32)
	if err != nil {
		return 0, err
	}
	return (high << 32) | low, nil
}

func discoverPeers(ctx context.Context, selfPort int, peers []int) DiscoveryResult {
	result := DiscoveryResult{}

	for _, peerPort := range peers {
		if peerPort == selfPort {
			continue
		}

		connStr := fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres", peerPort)
		insp := monitor.NewInspector(connStr)

		checkCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
		state, err := insp.GetState(checkCtx)
		cancel()
		if err == nil && state.IsReady && !state.IsRecovery {
			result.PrimaryPorts = append(result.PrimaryPorts, peerPort)
			if !result.PrimaryFound {
				result.PrimaryFound = true
				result.PrimaryPort = peerPort
				result.TimelineID = state.TimelineID
				continue
			}
			result.PrimaryConflict = true
		}
	}
	return result
}
