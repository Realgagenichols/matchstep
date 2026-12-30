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

// Command service is a tiny service for trying podmap. It has two modes.
//
//	service serve   answers with its own name and version plus the answers of the services it calls
//	service load    calls targets continuously and counts failed answers and answers that mix versions
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
)

// Hop is one service that took part in an answer.
type Hop struct {
	Service string `json:"service"`
	Version string `json:"version"`
}

var client = &http.Client{Timeout: 5 * time.Second}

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

// serve reads NAME, VERSION and CALLS (comma separated URLs). With UNREADY_AFTER, /ready starts failing
// that long after the first request, to stand in for a release that breaks once it gets traffic.
func serve() error {
	self := Hop{os.Getenv("NAME"), os.Getenv("VERSION")}
	var calls []string
	if v := os.Getenv("CALLS"); v != "" {
		calls = strings.Split(v, ",")
	}
	var unreadyAfter time.Duration
	if v := os.Getenv("UNREADY_AFTER"); v != "" {
		var err error
		if unreadyAfter, err = time.ParseDuration(v); err != nil {
			return err
		}
	}
	var first sync.Once
	broken := make(chan struct{})

	http.HandleFunc("GET /ready", func(w http.ResponseWriter, _ *http.Request) {
		select {
		case <-broken:
			http.Error(w, "broken", http.StatusServiceUnavailable)
		default:
		}
	})
	http.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		if unreadyAfter > 0 {
			first.Do(func() { time.AfterFunc(unreadyAfter, func() { close(broken) }) })
		}
		hops := []Hop{self}
		for _, url := range calls {
			more, err := ask(r.Context(), url, "")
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
	slog.Info("serving", "name", self.Service, "version", self.Version, "calls", calls)
	return http.ListenAndServe(":8080", nil)
}

func ask(ctx context.Context, url, host string) ([]Hop, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Host = host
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
	Total  int `json:"total"`
	Failed int `json:"failed"`
	// Mixed counts answers whose hops had more than one version.
	Mixed int `json:"mixed"`
	// Versions counts unmixed answers by version.
	Versions map[string]int `json:"versions"`
	// Example is the latest failed or mixed answer.
	Example string `json:"example,omitempty"`
}

// load reads TARGETS (comma separated name=url or name=url|host) and serves Stats by name on :9090.
func load() error {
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
		for range 4 {
			go func() {
				for range time.Tick(40 * time.Millisecond) {
					hops, err := ask(context.Background(), url, host)
					mu.Lock()
					s.add(hops, err)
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
