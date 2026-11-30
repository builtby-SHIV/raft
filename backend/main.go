package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"raft/httpapi"
	"raft/proto"
	"raft/raft"
	"raft/storage"
)

type ServerConfig struct {
	NodeID   uint64
	HTTPAddr string
	TCPAddr  string
	Role     string
}

func parseRole(s string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "leader":
		return raft.RoleLeader, nil
	case "follower":
		return raft.RoleFollower, nil
	case "candidate":
		return raft.RoleCandidate, nil
	case "observer":
		return raft.RoleFollower, nil
	case "unknown", "":
		return raft.RoleUnknown, nil
	default:
		return raft.RoleUnknown, fmt.Errorf("unknown role %q: must be one of leader, follower, observer", s)
	}
}

func normalizeAddr(addr string) (string, string, error) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return "", "", errors.New("empty address")
	}
	if p, err := strconv.Atoi(addr); err == nil && p > 0 && p <= 65535 {
		return ":" + addr, addr, nil
	}
	if strings.Contains(addr, ":") {
		host, port, err := net.SplitHostPort(addr)
		if err == nil && port != "" {
			if p, err := strconv.Atoi(port); err == nil && p > 0 && p <= 65535 {
				if host == "" {
					return ":" + port, port, nil
				}
				return addr, port, nil
			}
		}
		last := strings.LastIndex(addr, ":")
		if last != -1 && last < len(addr)-1 {
			candidate := addr[last+1:]
			if p, err := strconv.Atoi(candidate); err == nil && p > 0 && p <= 65535 {
				return addr, candidate, nil
			}
		}
	}
	return "", "", fmt.Errorf("invalid address or port %q", addr)
}

func extractPort(addr string) (string, error) {
	_, port, err := normalizeAddr(addr)
	return port, err
}

func parsePort(addr string) (int, error) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return 0, nil
	}
	portStr, err := extractPort(addr)
	if err != nil {
		return 0, err
	}
	p, err := strconv.Atoi(portStr)
	if err != nil {
		return 0, err
	}
	return p, nil
}

func resolveConfig(
	idFlag,
	httpFlag,
	tcpFlag,
	roleFlag string) (*ServerConfig, error) {
	if strings.TrimSpace(idFlag) == "" {
		return nil, errors.New("--id is required")
	}
	nodeID, err := strconv.ParseUint(strings.TrimSpace(idFlag), 10, 64)
	if err != nil || nodeID == 0 {
		return nil, fmt.Errorf("invalid --id=%q: must be a positive integer", idFlag)
	}

	if strings.TrimSpace(httpFlag) == "" {
		return nil, errors.New("--http is required")
	}
	normHTTP, _, err := normalizeAddr(httpFlag)
	if err != nil {
		return nil, fmt.Errorf("invalid --http=%q: %w", httpFlag, err)
	}

	if strings.TrimSpace(tcpFlag) == "" {
		return nil, errors.New("--tcp is required")
	}
	normTCP, _, err := normalizeAddr(tcpFlag)
	if err != nil {
		return nil, fmt.Errorf("invalid --tcp=%q: %w", tcpFlag, err)
	}

	if strings.TrimSpace(roleFlag) == "" {
		return nil, errors.New("--role is required")
	}
	role, err := parseRole(roleFlag)
	if err != nil {
		return nil, fmt.Errorf("invalid --role=%q: %w", roleFlag, err)
	}

	return &ServerConfig{
		NodeID:   nodeID,
		HTTPAddr: normHTTP,
		TCPAddr:  normTCP,
		Role:     role,
	}, nil
}

func main() {
	idFlag := flag.String("id", "", "Node identifier")
	httpFlag := flag.String("http", "", "HTTP listen address")
	tcpFlag := flag.String("tcp", "", "TCP listen address")
	roleFlag := flag.String("role", "", "Node role: leader | follower | observer")
	flag.Parse()

	cfg, err := resolveConfig(*idFlag, *httpFlag, *tcpFlag, *roleFlag)
	if err != nil {
		log.Fatalf("[startup] %v", err)
	}

	baseDir := storage.DefaultStorageBaseDir()
	processDir, err := storage.ProcessStorageDir(baseDir, cfg.NodeID, cfg.TCPAddr)
	if err != nil {
		log.Fatalf("[startup] resolve storage directory: %v", err)
	}
	layout := storage.NewStorageLayout(processDir)
	if err := layout.Ensure(); err != nil {
		log.Fatalf("[startup] %v", err)
	}

	procCfg, err := storage.LoadOrInitProcessConfig(layout.Root, *httpFlag, *tcpFlag)
	if err != nil {
		log.Fatalf("[startup] load or init process config: %v", err)
	}

	log.Printf("[node] id=%d  role=%s  http=%s  tcp=%s  term=%d  votedFor=%s  storage=%s",
		cfg.NodeID, cfg.Role, cfg.HTTPAddr, cfg.TCPAddr, procCfg.CurrentTerm, procCfg.VotedFor, layout.Root)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	raftState := &proto.RaftState{Term: procCfg.CurrentTerm}
	if votedFor := strings.TrimSpace(procCfg.VotedFor); votedFor != "" && votedFor != "-1" && votedFor != "0" {
		raftState.VotedFor = votedFor
	}

	ns := raft.NewNodeState(cfg.NodeID, cfg.HTTPAddr, cfg.TCPAddr, layout.Root, cfg.Role, ctx, raftState)
	if ns == nil {
		log.Fatalf("[startup] failed to initialize node state in %s", layout.Root)
	}
	go ns.Start()
	defer func() {
		if err := ns.Close(); err != nil {
			log.Printf("[node] close: %v", err)
		}
	}()

	var httpServer *http.Server

	if cfg.HTTPAddr != "" {
		srv := httpapi.NewServer(ns)
		httpServer = &http.Server{Addr: cfg.HTTPAddr, Handler: srv.Handler()}
		go func() {
			if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Fatalf("[http] %v", err)
			}
		}()
		log.Printf("[http] listening on %s", cfg.HTTPAddr)
	}

	<-ctx.Done()

	log.Println("[node] shutting down…")
	if httpServer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = httpServer.Shutdown(ctx)
	}
}
