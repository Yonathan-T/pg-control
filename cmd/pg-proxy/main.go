package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Yonathan-T/pgcontrol/internal/monitor"
)

func main() {
	listenPort := flag.Int("port", 6432, "Port for pg-proxy to listen on")
	peersFlag := flag.String("peers", "5432,5433,5434", "Comma-separated list of cluseter peer ports")

	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var peers []int
	for _, pStr := range strings.Split(*peersFlag, ",") {
		if p, err := strconv.Atoi(strings.TrimSpace(pStr)); err == nil {
			peers = append(peers, p)
		}
	}

	var activePrimary atomic.Int64
	go watchTopology(ctx, peers, &activePrimary)

	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", *listenPort))
	if err != nil {
		log.Fatalf("Failed to listen on port %d: %v", *listenPort, err)
	}
	defer ln.Close()

	go func() {
		<-ctx.Done()
		ln.Close()
	}()
	log.Printf("pg=proxy listening on 127.0.0.1:%d (watching peers %v)...", *listenPort, peers)

	for {
		clientConn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			log.Printf("Accept error: %v", err)
			continue
		}
		go handleConnection(clientConn, int(activePrimary.Load()))
	}
}

func watchTopology(ctx context.Context, peers []int, activePrimary *atomic.Int64) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	check := func() {
		for _, p := range peers {
			checkCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			insp := monitor.NewInspector(fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres", p))
			state, err := insp.GetState(checkCtx)
			cancel()

			if err == nil && state.IsReady && !state.IsRecovery {
				if activePrimary.Swap(int64(p)) != int64(p) {
					log.Printf("[Topology] Active PRIMARY is now port %d (Timeline %d)", p, state.TimelineID)
				}
				return
			}
		}
		if activePrimary.Swap(0) != 0 {
			log.Println("[Topology] No active PRIMARY found!")
		}
	}

	check()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			check()
		}
	}
}
func handleConnection(clientConn net.Conn, primaryPort int) {
	defer clientConn.Close()

	if primaryPort == 0 {
		log.Println("[Proxy] Rejecting client: no active primary available")
		return
	}

	backendConn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", primaryPort), 2*time.Second)
	if err != nil {
		log.Printf("[Proxy] Failed to connect to primary on %d: %v", primaryPort, err)
		return
	}
	defer backendConn.Close()

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		_, _ = io.Copy(backendConn, clientConn)
		if tcpConn, ok := backendConn.(*net.TCPConn); ok {
			_ = tcpConn.CloseWrite()
		}
	}()

	go func() {
		defer wg.Done()
		_, _ = io.Copy(clientConn, backendConn)
		if tcpConn, ok := clientConn.(*net.TCPConn); ok {
			_ = tcpConn.CloseWrite()
		}
	}()

	wg.Wait()
}
