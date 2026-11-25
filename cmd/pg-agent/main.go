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
	PrimaryFound bool
	PrimaryPort  int
	TimelineID   int
}

func main() {
	dataDir := flag.String("data-dir", "", "Path to Postgres data directory (defaults to ./tmp/node_<port>)")
	port := flag.Int("port", 5432, "Postgres port for this node")
	peersFlag := flag.String("peers", "5432,5433,5434", "Comma-separated list of all cluster peer ports")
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

	dataExists := false
	if _, err := os.Stat(filepath.Join(*dataDir, "PG_VERSION")); err == nil {
		dataExists = true
	}

	if discovery.PrimaryFound {
		log.Printf("[Discovery] Active PRIMARY found on port %d (Timeline %d)!", discovery.PrimaryPort, discovery.TimelineID)

		if dataExists {
			log.Println("[Bootstrap] Local data directory exists. Running pg_rewind...")
			if err := inst.Rewind(ctx, "127.0.0.1", discovery.PrimaryPort, "postgres"); err != nil {
				log.Fatalf("Rewind error: %v", err)
			}
			log.Println("Rewind complete! Converted to STANDBY.")
		} else {
			log.Println("[Bootstrap] Fresh node. Running pg_basebackup...")
			if err := inst.CreateStandby(ctx, "127.0.0.1", discovery.PrimaryPort, "", "postgres"); err != nil {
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
			go runFailoverWatcher(ctx, inst, insp)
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

func runFailoverWatcher(ctx context.Context, inst *postgres.Instance, insp *monitor.Inspector) {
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
				log.Println("[FAILOVER] Primary Declared DEAD! Promoting this node to Primary... 🚨")

				if err := inst.Promote(ctx); err != nil {
					log.Fatalf("[FAILOVER ERROR] Failed to promote instance: %v", err)
				}

				time.Sleep(500 * time.Millisecond)
				newState, err := insp.GetState(ctx)
				if err == nil {
					log.Printf("[FAILOVER COMPLETE] Node is now PRIMARY! Timeline: %d | LSN: %s", newState.TimelineID, newState.CurrentLSN)
				}
				return
			}
		}
	}
}

func discoverPeers(ctx context.Context, selfPort int, peers []int) DiscoveryResult {
	result := DiscoveryResult{}

	for _, peerPort := range peers {
		if peerPort == selfPort {
			continue
		}

		connStr := fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres", peerPort)
		insp := monitor.NewInspector(connStr)

		state, err := insp.GetState(ctx)
		if err == nil && state.IsReady && !state.IsRecovery {
			result.PrimaryFound = true
			result.PrimaryPort = peerPort
			result.TimelineID = state.TimelineID
			return result
		}
	}
	return result
}
