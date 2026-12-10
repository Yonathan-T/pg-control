package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/Yonathan-T/pgcontrol/internal/monitor"
	"github.com/Yonathan-T/pgcontrol/internal/proxy"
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
		go handleConnection(ctx, clientConn, &activePrimary)
	}
}

func watchTopology(ctx context.Context, peers []int, activePrimary *atomic.Int64) {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	check := func() {
		type primaryCandidate struct {
			port       int
			timelineID int
		}
		var primaries []primaryCandidate

		for _, p := range peers {
			checkCtx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			insp := monitor.NewInspector(fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres", p))
			state, err := insp.GetState(checkCtx)
			cancel()

			if err == nil && state.IsReady && !state.IsRecovery {
				primaries = append(primaries, primaryCandidate{
					port:       p,
					timelineID: state.TimelineID,
				})
			}
		}

		if len(primaries) == 0 {
			if activePrimary.Swap(0) != 0 {
				log.Println("[Topology] No active PRIMARY found!")
			}
			return
		}

		if len(primaries) > 1 {
			ports := make([]int, len(primaries))
			for i, c := range primaries {
				ports[i] = c.port
			}
			log.Printf("[Topology CRITICAL] Multiple primaries detected on ports %v! Selecting highest timeline.", ports)
		}

		best := primaries[0]
		for _, c := range primaries[1:] {
			if c.timelineID > best.timelineID || (c.timelineID == best.timelineID && c.port < best.port) {
				best = c
			}
		}

		if activePrimary.Swap(int64(best.port)) != int64(best.port) {
			log.Printf("[Topology] Active PRIMARY is now port %d (Timeline %d)", best.port, best.timelineID)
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
func dialAndHandshake(primaryPort int, startupPkt []byte, forwardToClient net.Conn) (net.Conn, error) {
	backendConn, err := net.DialTimeout("tcp", fmt.Sprintf("127.0.0.1:%d", primaryPort), 2*time.Second)
	if err != nil {
		return nil, err
	}

	if _, err := backendConn.Write(startupPkt); err != nil {
		backendConn.Close()
		return nil, err
	}

	for {
		msg, err := proxy.ReadMessage(backendConn)
		if err != nil {
			backendConn.Close()
			return nil, err
		}
		if forwardToClient != nil {
			if err := msg.WriteTo(forwardToClient); err != nil {
				backendConn.Close()
				return nil, err
			}
		}
		if msg.Type == 'Z' || msg.Type == 'E' {
			break
		}
	}
	return backendConn, nil
}

func waitForNewPrimary(ctx context.Context, activePrimary *atomic.Int64, failedPort int, startupPkt []byte) (net.Conn, int, error) {
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return nil, 0, ctx.Err()
		}
		port := int(activePrimary.Load())
		if port > 0 && port != failedPort {
			conn, err := dialAndHandshake(port, startupPkt, nil)
			if err == nil {
				return conn, port, nil
			}
		}
		time.Sleep(250 * time.Millisecond)
	}
	return nil, 0, fmt.Errorf("timed out waiting for new primary")
}

func handleConnection(ctx context.Context, clientConn net.Conn, activePrimary *atomic.Int64) {
	defer clientConn.Close()

	pkt, code, err := proxy.ReadStartupPacket(clientConn)
	if err != nil {
		return
	}
	if code == proxy.SSLRequestCode {
		if _, err := clientConn.Write([]byte{'N'}); err != nil {
			return
		}
		pkt, code, err = proxy.ReadStartupPacket(clientConn)
		if err != nil {
			return
		}
	}
	if code != proxy.ProtocolVersion {
		log.Printf("[Proxy] Unsupported protocol code: %d", code)
		return
	}
	startupPkt := pkt

	port := int(activePrimary.Load())
	if port == 0 {
		log.Println("[Proxy] Rejecting client: no active primary available")
		return
	}
	backendConn, err := dialAndHandshake(port, startupPkt, clientConn)
	if err != nil {
		log.Printf("[Proxy] Initial handshake to %d failed: %v", port, err)
		return
	}
	defer func() {
		if backendConn != nil {
			backendConn.Close()
		}
	}()

	for {
		msg, err := proxy.ReadMessage(clientConn)
		if err != nil {
			return
		}
		if msg.Type == 'X' {
			_ = msg.WriteTo(backendConn)
			return
		}

		if err := forwardQuery(backendConn, clientConn, msg); err != nil {
			log.Printf("[Proxy] Backend %d dropped mid-query (%v). Buffering query for failover...", port, err)
			backendConn.Close()

			newConn, newPort, waitErr := waitForNewPrimary(ctx, activePrimary, port, startupPkt)
			if waitErr != nil {
				log.Printf("[Proxy] Failover recovery failed: %v", waitErr)
				return
			}
			backendConn = newConn
			port = newPort
			log.Printf("[Proxy] Reconnected to new primary %d! Replaying buffered query...", port)

			if err := forwardQuery(backendConn, clientConn, msg); err != nil {
				log.Printf("[Proxy] Replay to %d failed: %v", port, err)
				return
			}
		}
	}
}

func forwardQuery(backendConn, clientConn net.Conn, msg *proxy.Message) error {
	if err := msg.WriteTo(backendConn); err != nil {
		return err
	}
	for {
		resp, err := proxy.ReadMessage(backendConn)
		if err != nil {
			return err
		}
		if err := resp.WriteTo(clientConn); err != nil {
			return err
		}
		if resp.Type == 'Z' {
			return nil
		}
	}
}
