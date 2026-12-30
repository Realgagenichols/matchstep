/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Command service is a tiny service for trying matchstep. It has two modes.
//
//	service serve   answers with its own name and version plus the answers of the services it calls
//	service load    calls targets continuously and counts failed answers and answers that mix versions
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/cookiejar"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Hop is one service that took part in an answer.
type Hop struct {
	Service string `json:"service"`
	Version string `json:"version"`
}

const (
	// callerVersion tells a strict service which contract its caller speaks.
	callerVersion = "X-Demo-Version"
	// mismatch marks an answer that failed because two versions met. It survives being passed up the chain.
	mismatch = "version mismatch"
)

func main() {
	mode := ""
	if len(os.Args) > 1 {
		mode = os.Args[1]
	}
	var err error
	switch mode {
	case "serve":
		err = serve()
	case "load":
		err = load()
	default:
		err = fmt.Errorf("usage: service serve|load")
	}
	if err != nil {
		slog.Error("stopped", "error", err)
		os.Exit(1)
	}
}

type server struct {
	self  Hop
	calls []string
	// strict makes versions incompatible: a caller from another version is refused.
	strict bool
	// unreadyAfter makes /ready fail that long after the first request, to stand in for a release that
	// breaks once it gets traffic.
	unreadyAfter time.Duration
}

// serve reads NAME, VERSION, CALLS (comma separated URLs), STRICT and UNREADY_AFTER.
func serve() error {
	s := server{self: Hop{os.Getenv("NAME"), os.Getenv("VERSION")}, strict: os.Getenv("STRICT") == "true"}
	if v := os.Getenv("CALLS"); v != "" {
		s.calls = strings.Split(v, ",")
	}
	if v := os.Getenv("UNREADY_AFTER"); v != "" {
		var err error
		if s.unreadyAfter, err = time.ParseDuration(v); err != nil {
			return err
		}
	}
	slog.Info("serving", "name", s.self.Service, "version", s.self.Version, "calls", s.calls, "strict", s.strict)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	web := &http.Server{Addr: ":8080", Handler: s.handler(), ReadHeaderTimeout: 5 * time.Second}
	done := make(chan error, 1)
	go func() {
		<-ctx.Done()
		last, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		done <- web.Shutdown(last) // let requests in progress finish
	}()
	if err := web.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return <-done
}

func (s server) handler() http.Handler {
	var first sync.Once
	broken := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
		select {
		case <-broken:
			http.Error(w, "broken", http.StatusServiceUnavailable)
		default:
		}
	})
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		if s.unreadyAfter > 0 {
			first.Do(func() { time.AfterFunc(s.unreadyAfter, func() { close(broken) }) })
		}
		if v := r.Header.Get(callerVersion); s.strict && v != "" && v != s.self.Version {
			why := fmt.Sprintf("%s: %s %s cannot answer a %s caller", mismatch, s.self.Service, s.self.Version, v)
			http.Error(w, why, http.StatusConflict)
			return
		}
		hops := []Hop{s.self}
		for _, url := range s.calls {
			more, err := ask(r.Context(), plain, url, "", s.self.Version)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadGateway)
				return
			}
			hops = append(hops, more...)
		}
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(hops); err != nil {
			slog.Error("writing answer", "error", err)
		}
	})
	return mux
}

var plain = &http.Client{Timeout: 5 * time.Second}

// ask calls url. version is the caller's own, or empty for a customer.
func ask(ctx context.Context, client *http.Client, url, host, version string) ([]Hop, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Host = host
	if version != "" {
		req.Header.Set(callerVersion, version)
	}
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = res.Body.Close() }()
	body, err := io.ReadAll(io.LimitReader(res.Body, 1<<16))
	if err != nil {
		return nil, err
	}
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%s answered %d: %.200s", url, res.StatusCode, body)
	}
	var hops []Hop
	if err := json.Unmarshal(body, &hops); err != nil {
		return nil, fmt.Errorf("%s sent an unreadable answer: %w", url, err)
	}
	return hops, nil
}

// Stats is what load has seen from one target so far.
type Stats struct {
	Total int `json:"total"`
	// Failed counts answers that failed for any reason other than a version mismatch.
	Failed int `json:"failed"`
	// Mixed counts requests in which two versions met, whether or not they got along.
	Mixed int `json:"mixed"`
	// Versions counts unmixed answers by version.
	Versions map[string]int `json:"versions"`
	// Customers and Returned count finished visits, and those that went back to a version they had left.
	Customers int `json:"customers"`
	Returned  int `json:"returned"`
	// Example is the latest failed or mixed answer.
	Example string `json:"example,omitempty"`
}

// load reads TARGETS (comma separated name=url or name=url|host) and serves Stats by name on :9090.
// With COOKIES=true, customers keep the cookies they are given for the length of their visit. CUSTOMERS is
// how many visit each target at a time, VISIT how many requests each makes, and PAUSE the time between them.
func load() error {
	customers, visit, pause := 4, 10, 40*time.Millisecond
	var errs [3]error
	if v := os.Getenv("CUSTOMERS"); v != "" {
		customers, errs[0] = strconv.Atoi(v)
	}
	if v := os.Getenv("VISIT"); v != "" {
		visit, errs[1] = strconv.Atoi(v)
	}
	if v := os.Getenv("PAUSE"); v != "" {
		pause, errs[2] = time.ParseDuration(v)
	}
	if err := errors.Join(errs[:]...); err != nil {
		return err
	}
	if visit < 1 || pause <= 0 {
		return errors.New("VISIT and PAUSE must be positive")
	}
	var mu sync.Mutex
	stats := map[string]*Stats{}
	for target := range strings.SplitSeq(os.Getenv("TARGETS"), ",") {
		name, address, ok := strings.Cut(target, "=")
		if !ok {
			return fmt.Errorf("TARGETS entry %q is not name=url", target)
		}
		url, host, _ := strings.Cut(address, "|")
		s := &Stats{Versions: map[string]int{}}
		stats[name] = s
		for range customers {
			go func() {
				tick := time.Tick(pause)
				for {
					customer := *plain
					if os.Getenv("COOKIES") == "true" {
						customer.Jar, _ = cookiejar.New(nil) // cannot fail without options
					}
					var seen []string
					for range visit {
						<-tick
						hops, err := ask(context.Background(), &customer, url, host, "")
						if err == nil && len(hops) > 0 {
							seen = append(seen, hops[0].Version)
						}
						mu.Lock()
						s.add(hops, err)
						mu.Unlock()
					}
					mu.Lock()
					s.leave(seen)
					mu.Unlock()
				}
			}()
		}
	}
	http.HandleFunc("GET /stats", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if err := json.NewEncoder(w).Encode(stats); err != nil {
			slog.Error("writing stats", "error", err)
		}
	})
	slog.Info("loading", "targets", slices.Sorted(maps.Keys(stats)))
	return http.ListenAndServe(":9090", nil)
}

func (s *Stats) add(hops []Hop, err error) {
	if s.Total == 0 && err != nil {
		return // a new Service takes a moment to lead anywhere; count from the first good answer
	}
	s.Total++
	if err != nil && strings.Contains(err.Error(), mismatch) {
		s.Mixed++
		s.Example = fmt.Sprint(time.Now().Format(time.TimeOnly), " ", err)
		return
	}
	if err != nil || len(hops) == 0 {
		s.Failed++
		s.Example = fmt.Sprint(time.Now().Format(time.TimeOnly), " ", err)
		return
	}
	for _, h := range hops {
		if h.Version != hops[0].Version {
			s.Mixed++
			s.Example = fmt.Sprint(time.Now().Format(time.TimeOnly), " ", hops)
			return
		}
	}
	s.Versions[hops[0].Version]++
}

// leave records the versions one customer was served by, in order.
func (s *Stats) leave(seen []string) {
	s.Customers++
	stays := slices.Compact(slices.Clone(seen))
	slices.Sort(stays)
	if len(slices.Compact(slices.Clone(stays))) < len(stays) {
		s.Returned++ // some version appears in two separate stays
	}
}
