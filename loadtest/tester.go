package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

const (
	urlIngest  = "http://localhost:8080/ingest"
	urlAnalyze = "http://localhost:8080/analyze"
)

type AnalyzeResp struct {
	IsAnomaly bool `json:"is_anomaly"`
}

func sendMetric(client *http.Client, cpu, rps float64) int {
	body := fmt.Sprintf(`{"cpu":%.1f,"rps":%.1f}`, cpu, rps)
	resp, err := client.Post(urlIngest, "application/json", bytes.NewBufferString(body))
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	return resp.StatusCode
}

func main() {
	client := &http.Client{Timeout: 2 * time.Second}

	var tp, fp, fn, tn int
	for i := 0; i < 60; i++ {
		isAnomalyGT := i >= 50
		rpsVal := 480 + rand.Float64()*40
		if isAnomalyGT {
			rpsVal = 1500 + rand.Float64()*500
		}
		sendMetric(client, 45.0, rpsVal)
		time.Sleep(15 * time.Millisecond)

		resp, err := client.Get(urlAnalyze)
		if err == nil {
			var res AnalyzeResp
			_ = json.NewDecoder(resp.Body).Decode(&res)
			resp.Body.Close()

			if isAnomalyGT && res.IsAnomaly {
				tp++
			} else if !isAnomalyGT && res.IsAnomaly {
				fp++
			} else if isAnomalyGT && !res.IsAnomaly {
				fn++
			} else {
				tn++
			}
		}
	}

	accuracy := float64(tp+tn) / 60.0 * 100
	fpr := 0.0
	if fp+tn > 0 {
		fpr = float64(fp) / float64(fp+tn) * 100
	}
	fmt.Printf("Точность (Accuracy): %.1f%% | False Positive Rate: %.1f%%\n", accuracy, fpr)

	const totalReqs = 150000
	const workers = 100
	var successCount int64
	var wg sync.WaitGroup

	fastClient := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        100,
			MaxIdleConnsPerHost: 100,
		},
	}

	start := time.Now()
	jobs := make(chan struct{}, totalReqs)
	for i := 0; i < totalReqs; i++ {
		jobs <- struct{}{}
	}
	close(jobs)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				if sendMetric(fastClient, 60.0, 515.0) == http.StatusAccepted {
					atomic.AddInt64(&successCount, 1)
				}
			}
		}()
	}
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	rpsAchieved := float64(totalReqs) / elapsed

	fmt.Printf("Успешно: %d/%d | Время: %.2f с | Производительность: %.0f RPS\n",
		successCount, totalReqs, elapsed, rpsAchieved)
}
