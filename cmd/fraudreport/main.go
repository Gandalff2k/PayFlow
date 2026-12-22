// Command fraudreport prints precision, recall and the false-positive rate of every antifraud
// rule version, active and shadow, for the payments trafficgen made (make fraud-report).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"time"

	"github.com/Gandalff2k/PayFlow/internal/fraudreport"
)

func main() {
	antifraudURL := flag.String("antifraud", "http://localhost:18092", "antifraud base URL")
	trafficgenURL := flag.String("trafficgen", "http://localhost:18094", "trafficgen base URL")
	since := flag.String("since", "", "only checks from this RFC 3339 time on")
	flag.Parse()
	if err := run(*antifraudURL, *trafficgenURL, *since); err != nil {
		fmt.Fprintln(os.Stderr, "fraudreport:", err)
		os.Exit(1)
	}
}

func run(antifraudURL, trafficgenURL, since string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	client := &http.Client{Timeout: 30 * time.Second}
	var labels struct {
		Labels []fraudreport.Label `json:"labels"`
	}
	if err := get(ctx, client, trafficgenURL+"/v1/labels", &labels); err != nil {
		return err
	}
	var all []fraudreport.Decision
	query := url.Values{"since": {since}}
	for {
		var page struct {
			Decisions []fraudreport.Decision `json:"decisions"`
			Next      *struct {
				Since string `json:"since"`
				After string `json:"after"`
			} `json:"next"`
		}
		if err := get(ctx, client, antifraudURL+"/v1/rule-hits?"+query.Encode(), &page); err != nil {
			return err
		}
		all = append(all, page.Decisions...)
		if page.Next == nil {
			break
		}
		query = url.Values{"since": {page.Next.Since}, "after": {page.Next.After}}
	}
	rows, totals := fraudreport.Compute(all, labels.Labels)
	return fraudreport.Write(os.Stdout, rows, totals)
}

func get(ctx context.Context, client *http.Client, u string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return fmt.Errorf("request %s: %w", u, err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("get %s: %w", u, err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("get %s: status %d", u, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return fmt.Errorf("decode %s: %w", u, err)
	}
	return nil
}
