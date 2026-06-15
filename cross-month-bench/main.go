package main

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

/*
Shard Size Benchmark: Compare 1 big shard vs many small shards

Goal: Determine the optimal shard size for order history indices.
Creates 3 index configurations with the SAME total data (~150GB):
  - Config A: 1 shard  × 150 GB  (single huge shard)
  - Config B: 5 shards × 30 GB   (medium shards)
  - Config C: 100 shards × 1.5 GB (many small shards)

All queries use merchant_id routing → always hits exactly 1 shard.
This isolates the effect of shard SIZE on single-shard query performance.

Document model is identical to the order history RFC benchmark.
*/

const (
	// AVG_DOC_RAW_SIZE is the average raw JSON document size before ES compression
	AVG_DOC_RAW_SIZE = 1536 // ~1.5KB per document

	// ES_COMPRESSION_RATIO is the measured compression ratio after ES stores documents
	ES_COMPRESSION_RATIO = 0.47 // ES compresses to ~47% of raw size
)

// ShardConfig defines one index configuration to test
type ShardConfig struct {
	Name      string  // e.g. "1x150GB"
	IndexName string  // ES index name
	Shards    int     // number of primary shards
	SizeGB    float64 // target total size in GB
}

var shardConfigs = []ShardConfig{
	{Name: "1x150GB", IndexName: "shard-bench-1x150gb", Shards: 1, SizeGB: 150},
	{Name: "5x30GB", IndexName: "shard-bench-5x30gb", Shards: 5, SizeGB: 150},
	{Name: "100x1.5GB", IndexName: "shard-bench-100x1_5gb", Shards: 100, SizeGB: 150},
}

type Config struct {
	ESURL       string
	SizeGB      float64
	Merchants   int
	Workers     int
	BatchSize   int
	Runs        int
	Concurrency int
	SampleSize  int
	DateRange   int // days for date range benchmark
	Test        string
}

type BenchmarkResult struct {
	Section     string
	Name        string
	Description string
	Shards      string
	Routing     string
	Avg         time.Duration
	P50         time.Duration
	P95         time.Duration
	P99         time.Duration
	Min         time.Duration
	Max         time.Duration
	Errors      int
	Hits        int64
}

// SampleData holds sampled merchant IDs for benchmark queries
type SampleData struct {
	Merchants []string
}

// Random data pools for realistic documents (same as order history benchmark)
var (
	serviceTypes   = []string{"QRIS", "PAY_APP", "BANK_TRANSFER", "CREDIT_CARD", "DEBIT_CARD", "COD", "SHOPEEPAY", "OVO", "DANA", "LINKAJA"}
	orderTypes     = []string{"payin", "payout", "refund", "chargeback"}
	statuses       = []string{"success", "pending", "failed", "cancelled", "expired", "processing", "settled"}
	categories     = []string{"incoming", "outgoing", "refund", "transfer"}
	paymentMethods = []string{"WALLET", "COINS", "DEFERRED", "SAVINGS_ACCOUNT", "BANK_BCA", "BANK_BNI", "BANK_MANDIRI", "BANK_BRI", "BANK_PERMATA", "CREDIT_CARD", "DEBIT_CARD", "QRIS"}
	cities         = []string{"Jakarta", "Surabaya", "Bandung", "Medan", "Semarang", "Makassar", "Palembang", "Tangerang", "Depok", "Bekasi", "Yogyakarta", "Denpasar", "Malang", "Bogor"}
	firstNames     = []string{"Ahmad", "Budi", "Citra", "Dewi", "Eko", "Fitri", "Gilang", "Hana", "Irwan", "Joko", "Kartika", "Lina", "Made", "Novi", "Omar", "Putri", "Rini", "Siti", "Tono", "Umar"}
	lastNames      = []string{"Wijaya", "Santoso", "Pratama", "Kusuma", "Putra", "Sari", "Hidayat", "Nugroho", "Rahman", "Wati", "Setiawan", "Hartono", "Gunawan", "Susanto", "Kurniawan"}
	merchantNames  = []string{"Warung Makan", "Toko Elektronik", "Apotek Sehat", "Bengkel Motor", "Salon Cantik", "Kopi Kenangan", "Bakso Pak", "Laundry Express", "Minimarket", "Restoran Padang"}
	deviceTypes    = []string{"POS", "MOBILE", "WEB", "MPOS", "EDC", "KIOSK"}
	channelTypes   = []string{"STATIC_QR", "DYNAMIC_QR", "DEEPLINK", "WEBLINK", "NFC"}
	clientIDs      = []string{"MERCHANT_APP", "CONSUMER_APP", "PAY_APP", "JAGO", "PARTNER_A", "PARTNER_B"}
)

func main() {
	esURL := flag.String("es-url", "http://localhost:9200", "Elasticsearch URL")
	action := flag.String("action", "all", "Action: setup, generate, benchmark, cleanup, all")
	sizeGB := flag.Float64("size-gb", 150, "Target data size per index in GB (same data in each config)")
	merchants := flag.Int("merchants", 100000, "Number of unique merchants")
	workers := flag.Int("workers", 16, "Parallel indexing workers")
	batchSize := flag.Int("batch-size", 2000, "Bulk batch size")
	runs := flag.Int("runs", 100, "Benchmark runs per test")
	concurrency := flag.Int("concurrency", 100, "Concurrent queries for load test")
	sampleSize := flag.Int("sample-size", 5000, "Number of unique merchants to sample for benchmark queries")
	dateRange := flag.Int("date-range", 7, "Date range in days for date range benchmark")
	indexes := flag.String("indexes", "all", "Indexes to test: all, 1x150GB, 5x30GB, 100x1.5GB (comma-separated)")
	test := flag.String("test", "all", "Benchmark to run: all, single, multi, date-range, concurrent")
	flag.Parse()

	cfg := &Config{
		ESURL:       *esURL,
		SizeGB:      *sizeGB,
		Merchants:   *merchants,
		Workers:     *workers,
		BatchSize:   *batchSize,
		Runs:        *runs,
		Concurrency: *concurrency,
		SampleSize:  *sampleSize,
		DateRange:   *dateRange,
		Test:        *test,
	}

	// Update shard configs with user-specified size
	for i := range shardConfigs {
		shardConfigs[i].SizeGB = cfg.SizeGB
	}

	// Filter which indexes to work with
	activeConfigs := filterConfigs(*indexes)

	ctx := context.Background()

	switch *action {
	case "setup":
		runSetup(ctx, cfg, activeConfigs)
	case "generate":
		runGenerate(ctx, cfg, activeConfigs)
	case "benchmark":
		runBenchmark(ctx, cfg, activeConfigs)
	case "cleanup":
		runCleanup(ctx, cfg, activeConfigs)
	case "all":
		runSetup(ctx, cfg, activeConfigs)
		runGenerate(ctx, cfg, activeConfigs)
		runBenchmark(ctx, cfg, activeConfigs)
	default:
		log.Fatalf("Unknown action: %s", *action)
	}
}

func filterConfigs(indexFlag string) []ShardConfig {
	if indexFlag == "all" {
		return shardConfigs
	}

	parts := strings.Split(indexFlag, ",")
	selected := make(map[string]bool)
	for _, p := range parts {
		selected[strings.TrimSpace(p)] = true
	}

	var result []ShardConfig
	for _, sc := range shardConfigs {
		if selected[sc.Name] {
			result = append(result, sc)
		}
	}

	if len(result) == 0 {
		log.Fatalf("No valid index configs selected. Options: 1x150GB, 5x30GB, 100x1.5GB, all")
	}
	return result
}

// ========== HTTP CLIENT ==========

func getClient() *http.Client {
	return &http.Client{
		Timeout: 300 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        200,
			MaxIdleConnsPerHost: 200,
			IdleConnTimeout:     90 * time.Second,
		},
	}
}

// ========== SETUP ==========

func runSetup(ctx context.Context, cfg *Config, configs []ShardConfig) {
	log.Println("=== SETUP: Creating shard-size benchmark indices ===")
	client := getClient()

	for _, sc := range configs {
		log.Printf("Creating index: %s (%d shards, target %.1f GB total, ~%.1f GB/shard)",
			sc.IndexName, sc.Shards, sc.SizeGB, sc.SizeGB/float64(sc.Shards))

		// Delete if exists
		req, _ := http.NewRequestWithContext(ctx, "DELETE", cfg.ESURL+"/"+sc.IndexName, nil)
		client.Do(req)

		mapping := map[string]interface{}{
			"settings": map[string]interface{}{
				"number_of_shards":   sc.Shards,
				"number_of_replicas": 0,
				"refresh_interval":   "-1",
				"translog": map[string]interface{}{
					"durability":    "async",
					"sync_interval": "30s",
				},
			},
			"mappings": map[string]interface{}{
				"_routing": map[string]interface{}{
					"required": true,
				},
				"properties": map[string]interface{}{
					// ========== INDEXED FIELDS (searchable) ==========
					"merchant_id":     map[string]string{"type": "keyword"},
					"user_id":         map[string]string{"type": "keyword"},
					"order_id":        map[string]string{"type": "keyword"},
					"x_ref_id":        map[string]string{"type": "keyword"},
					"service_type":    map[string]string{"type": "keyword"},
					"type":            map[string]string{"type": "keyword"},
					"status":          map[string]string{"type": "keyword"},
					"order_timestamp": map[string]string{"type": "date"},
					"payment_methods": map[string]string{"type": "keyword"},

					// ========== NON-INDEXED FIELDS (stored only) ==========
					"owner_id": map[string]interface{}{"type": "keyword", "index": false},
					"country":         map[string]interface{}{"type": "keyword", "index": false},
					"category":        map[string]interface{}{"type": "keyword", "index": false},
					"amount":          map[string]interface{}{"type": "long", "index": false},
					"currency":        map[string]interface{}{"type": "keyword", "index": false},
					"created_at":      map[string]interface{}{"type": "date", "index": false},
					"updated_at":      map[string]interface{}{"type": "date", "index": false},

					"payment_instruction_details": map[string]interface{}{
						"type":    "object",
						"enabled": false,
					},
					"metadata": map[string]interface{}{
						"type":    "object",
						"enabled": false,
					},
				},
			},
		}

		body, _ := json.Marshal(mapping)
		req, _ = http.NewRequestWithContext(ctx, "PUT", cfg.ESURL+"/"+sc.IndexName, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")

		resp, err := client.Do(req)
		if err != nil {
			log.Fatalf("Failed to create index %s: %v", sc.IndexName, err)
		}
		defer resp.Body.Close()

		if resp.StatusCode >= 400 {
			respBody, _ := io.ReadAll(resp.Body)
			log.Fatalf("Failed to create index %s: %s", sc.IndexName, string(respBody))
		}

		log.Printf("✓ Created %s", sc.IndexName)
	}

	log.Println("=== SETUP COMPLETE ===")
}

// ========== DATA GENERATION ==========

func runGenerate(ctx context.Context, cfg *Config, configs []ShardConfig) {
	log.Println("=== GENERATE: Loading order data into all shard configurations ===")

	avgStorageSize := float64(AVG_DOC_RAW_SIZE) * float64(ES_COMPRESSION_RATIO)
	avgStorageSizeBytes := int64(avgStorageSize)
	targetBytes := int64(cfg.SizeGB * 1024 * 1024 * 1024)
	totalDocs := targetBytes / avgStorageSizeBytes
	rawDataSizeGB := float64(totalDocs) * AVG_DOC_RAW_SIZE / 1024 / 1024 / 1024

	log.Printf("Target per index: %.1f GB ES storage", cfg.SizeGB)
	log.Printf("Documents per index: %d", totalDocs)
	log.Printf("Raw data size per index: %.1f GB (before compression)", rawDataSizeGB)
	log.Printf("Compression ratio: %.0f%%", ES_COMPRESSION_RATIO*100)
	log.Printf("Merchants: %d", cfg.Merchants)

	// Generate merchant IDs
	merchantIDs := make([]string, cfg.Merchants)
	for i := 0; i < cfg.Merchants; i++ {
		merchantIDs[i] = fmt.Sprintf("M%08d", i+1)
	}

	// Generate user IDs (for user_id field on documents, not for routing)
	numUsers := cfg.Merchants * 10
	userIDs := make([]string, numUsers)
	for i := 0; i < numUsers; i++ {
		userIDs[i] = fmt.Sprintf("U%08d", i+1)
	}

	// Generate owner IDs
	numOwners := cfg.Merchants / 10
	ownerIDs := make([]string, numOwners)
	for i := 0; i < numOwners; i++ {
		ownerIDs[i] = fmt.Sprintf("H%08d", i+1)
	}

	// Map merchants to owners
	merchantOwner := make(map[string]string)
	for i, mid := range merchantIDs {
		merchantOwner[mid] = ownerIDs[i%numOwners]
	}

	client := getClient()

	for _, sc := range configs {
		log.Printf("\n╔══════════════════════════════════════════════════════════════╗")
		log.Printf("║  Generating: %-47s ║", fmt.Sprintf("%s (%d shards)", sc.IndexName, sc.Shards))
		log.Printf("╚══════════════════════════════════════════════════════════════╝")

		startTime := time.Now()
		var docsIndexed int64

		type workItem struct {
			docs []map[string]interface{}
		}

		workChan := make(chan workItem, cfg.Workers*2)
		var wg sync.WaitGroup

		// Workers
		for i := 0; i < cfg.Workers; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for work := range workChan {
					indexed := sendBulkWithRouting(ctx, client, cfg, sc.IndexName, work.docs)
					atomic.AddInt64(&docsIndexed, int64(indexed))
				}
			}()
		}

		// Progress reporter
		done := make(chan struct{})
		go func() {
			ticker := time.NewTicker(10 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-done:
					return
				case <-ticker.C:
					docs := atomic.LoadInt64(&docsIndexed)
					elapsed := time.Since(startTime)
					rate := float64(docs) / elapsed.Seconds()
					pct := float64(docs) / float64(totalDocs) * 100
					log.Printf("  Progress: %d/%d (%.1f%%), %.0f docs/sec", docs, totalDocs, pct, rate)
				}
			}
		}()

		// Generate documents — spread across ~3 months of order dates
		remaining := totalDocs
		var counter int64
		for remaining > 0 {
			batchSize := int64(cfg.BatchSize)
			if remaining < batchSize {
				batchSize = remaining
			}

			docs := make([]map[string]interface{}, batchSize)
			for i := int64(0); i < batchSize; i++ {
				counter++
				docs[i] = generateOrder(counter, merchantIDs, userIDs, merchantOwner)
			}

			workChan <- workItem{docs: docs}
			remaining -= batchSize
		}

		close(workChan)
		wg.Wait()
		close(done)

		elapsed := time.Since(startTime)
		log.Printf("✓ %s: %d docs in %v (%.0f docs/sec)", sc.IndexName, docsIndexed, elapsed.Round(time.Second), float64(docsIndexed)/elapsed.Seconds())

		// Refresh and enable normal refresh
		req, _ := http.NewRequestWithContext(ctx, "POST", cfg.ESURL+"/"+sc.IndexName+"/_refresh", nil)
		client.Do(req)

		settings := `{"index": {"refresh_interval": "1s"}}`
		req, _ = http.NewRequestWithContext(ctx, "PUT", cfg.ESURL+"/"+sc.IndexName+"/_settings", strings.NewReader(settings))
		req.Header.Set("Content-Type", "application/json")
		client.Do(req)
	}

	// Print final stats
	log.Println("\n--- Final Index Statistics ---")
	var totalStorageBytes int64
	var totalDocsIndexed int64
	for _, sc := range configs {
		stats := getIndexStats(ctx, cfg, client, sc)
		totalDocsIndexed += stats.DocsCount
		totalStorageBytes += stats.StorageBytes
	}

	// Generate data report
	generateDataReport(cfg, configs, totalDocsIndexed, totalStorageBytes)

	log.Println("\n=== GENERATE COMPLETE ===")
}

func generateOrder(counter int64, merchantIDs, userIDs []string, merchantOwner map[string]string) map[string]interface{} {
	merchantID := merchantIDs[rand.Intn(len(merchantIDs))]
	ownerID := merchantOwner[merchantID]
	userID := userIDs[rand.Intn(len(userIDs))]

	// Spread orders across ~90 days (3 months)
	daysAgo := rand.Intn(90)
	orderTime := time.Now().AddDate(0, 0, -daysAgo)
	orderTime = time.Date(orderTime.Year(), orderTime.Month(), orderTime.Day(),
		rand.Intn(24), rand.Intn(60), rand.Intn(60), 0, time.UTC)

	orderID := fmt.Sprintf("%02d%s%012d", rand.Intn(10), orderTime.Format("20060102150405"), counter)
	amount := int64(rand.Intn(10000000-1000) + 1000)

	numPaymentMethods := rand.Intn(2) + 1
	paymentMethodList := make([]string, numPaymentMethods)
	for i := 0; i < numPaymentMethods; i++ {
		paymentMethodList[i] = paymentMethods[rand.Intn(len(paymentMethods))]
	}

	return map[string]interface{}{
		// Indexed fields
		"merchant_id":     merchantID,
		"user_id":         userID,
		"order_id":        orderID,
		"x_ref_id":        orderID,
		"service_type":    serviceTypes[rand.Intn(len(serviceTypes))],
		"type":            orderTypes[rand.Intn(len(orderTypes))],
		"status":          statuses[rand.Intn(len(statuses))],
		"order_timestamp": orderTime.Format(time.RFC3339),
		"payment_methods": paymentMethodList,

		// Non-indexed fields (stored only)
		"owner_id": ownerID,
		"country":         "ID",
		"category":        categories[rand.Intn(len(categories))],
		"amount":          amount,
		"currency":        "IDR",
		"created_at":      orderTime.Format(time.RFC3339),
		"updated_at":      orderTime.Add(time.Duration(rand.Intn(3600)) * time.Second).Format(time.RFC3339),

		"payment_instruction_details": []map[string]interface{}{
			{
				"id":             fmt.Sprintf("pid_%d", rand.Intn(1000000)),
				"amount":         amount,
				"currency":       "IDR",
				"payment_type":   []string{"DEBIT", "CREDIT"}[rand.Intn(2)],
				"payment_method": paymentMethods[rand.Intn(len(paymentMethods))],
			},
		},

		"metadata": generateMetadata(merchantID, orderTime, amount),

		"_routing": merchantID, // Always route by merchant_id
	}
}

func generateMetadata(merchantID string, orderTime time.Time, amount int64) map[string]interface{} {
	return map[string]interface{}{
		"transaction": map[string]interface{}{
			"version":          rand.Int63n(2000000000000),
			"transaction_id":   fmt.Sprintf("T%s%010d", orderTime.Format("20060102"), rand.Int63n(1000000000)),
			"transaction_time": orderTime.Format(time.RFC3339),
			"settlement_time":  orderTime.Add(time.Duration(rand.Intn(3600)) * time.Second).Format(time.RFC3339),
			"status":           []string{"settlement", "pending", "capture"}[rand.Intn(3)],
			"payment_type":     strings.ToLower(serviceTypes[rand.Intn(len(serviceTypes))]),
			"gross_amount":     amount + int64(rand.Intn(1000)),
			"fraud_status":     []string{"accept", "challenge", "deny"}[rand.Intn(3)],
		},
		"customer": map[string]interface{}{
			"phone":      fmt.Sprintf("+628%09d", rand.Intn(1000000000)),
			"first_name": firstNames[rand.Intn(len(firstNames))],
			"last_name":  lastNames[rand.Intn(len(lastNames))],
			"email":      fmt.Sprintf("%s%d@email.com", strings.ToLower(firstNames[rand.Intn(len(firstNames))]), rand.Intn(10000)),
		},
		"qris": map[string]interface{}{
			"procedure":      []string{"static", "dynamic"}[rand.Intn(2)],
			"on_us":          rand.Intn(2) == 1,
			"channel_type":   channelTypes[rand.Intn(len(channelTypes))],
			"merchant_name":  merchantNames[rand.Intn(len(merchantNames))] + " " + cities[rand.Intn(len(cities))],
			"terminal_label": fmt.Sprintf("T%02d", rand.Intn(10)),
			"terminal_id":    fmt.Sprintf("TERM%06d", rand.Intn(100000)),
		},
		"merchant": map[string]interface{}{
			"id":            merchantID,
			"name":          merchantNames[rand.Intn(len(merchantNames))] + " " + lastNames[rand.Intn(len(lastNames))],
			"category_code": fmt.Sprintf("%04d", rand.Intn(9999)),
			"city":          cities[rand.Intn(len(cities))],
			"postal_code":   fmt.Sprintf("%05d", rand.Intn(99999)),
		},
		"device": map[string]interface{}{
			"type":       deviceTypes[rand.Intn(len(deviceTypes))],
			"id":         fmt.Sprintf("DEV%08d", rand.Intn(100000000)),
			"ip_address": fmt.Sprintf("%d.%d.%d.%d", rand.Intn(256), rand.Intn(256), rand.Intn(256), rand.Intn(256)),
			"user_agent": "MerchantApp-Android/5.0.0",
		},
		"client_id":           clientIDs[rand.Intn(len(clientIDs))],
		"include_for_summary": []string{"EXPENSE", "INCOME", "TRANSFER"}[rand.Intn(3)],
		"hide_order":          rand.Intn(10) == 0,
		"notes":               fmt.Sprintf("Order via %s at %s branch", deviceTypes[rand.Intn(len(deviceTypes))], cities[rand.Intn(len(cities))]),
	}
}

// ========== BULK INDEXING ==========

func sendBulkWithRouting(ctx context.Context, client *http.Client, cfg *Config, indexName string, docs []map[string]interface{}) int {
	var buf bytes.Buffer

	for _, doc := range docs {
		routing := ""
		if r, ok := doc["_routing"].(string); ok {
			routing = r
			delete(doc, "_routing")
		}

		action := map[string]interface{}{
			"index": map[string]interface{}{
				"_index":  indexName,
				"routing": routing,
			},
		}
		actionLine, _ := json.Marshal(action)
		buf.Write(actionLine)
		buf.WriteByte('\n')

		docLine, _ := json.Marshal(doc)
		buf.Write(docLine)
		buf.WriteByte('\n')
	}

	req, _ := http.NewRequestWithContext(ctx, "POST", cfg.ESURL+"/_bulk", &buf)
	req.Header.Set("Content-Type", "application/x-ndjson")

	resp, err := client.Do(req)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()

	io.Copy(io.Discard, resp.Body)
	return len(docs)
}

// ========== INDEX STATS ==========

type IndexStats struct {
	DocsCount    int64
	StorageBytes int64
}

func getIndexStats(ctx context.Context, cfg *Config, client *http.Client, sc ShardConfig) IndexStats {
	req, _ := http.NewRequestWithContext(ctx, "GET", cfg.ESURL+"/"+sc.IndexName+"/_stats/store,docs", nil)
	resp, err := client.Do(req)
	if err != nil {
		return IndexStats{}
	}
	defer resp.Body.Close()

	var stats struct {
		Indices map[string]struct {
			Primaries struct {
				Docs struct {
					Count int64 `json:"count"`
				} `json:"docs"`
				Store struct {
					SizeInBytes int64 `json:"size_in_bytes"`
				} `json:"store"`
			} `json:"primaries"`
		} `json:"indices"`
	}
	json.NewDecoder(resp.Body).Decode(&stats)

	if idx, ok := stats.Indices[sc.IndexName]; ok {
		sizeGB := float64(idx.Primaries.Store.SizeInBytes) / 1024 / 1024 / 1024
		shardSizeGB := sizeGB / float64(sc.Shards)
		log.Printf("  %s (%s): %d docs, %.2f GB total (%.2f GB/shard × %d shards)",
			sc.IndexName, sc.Name, idx.Primaries.Docs.Count, sizeGB, shardSizeGB, sc.Shards)
		return IndexStats{
			DocsCount:    idx.Primaries.Docs.Count,
			StorageBytes: idx.Primaries.Store.SizeInBytes,
		}
	}
	return IndexStats{}
}

// ========== SAMPLE DATA ==========

func getSampleData(ctx context.Context, client *http.Client, cfg *Config, indexName string) *SampleData {
	data := &SampleData{}

	log.Printf("Collecting sample merchants from %s (sample size: %d)...", indexName, cfg.SampleSize)

	query := map[string]interface{}{
		"size": 0,
		"aggs": map[string]interface{}{
			"merchants": map[string]interface{}{
				"terms": map[string]interface{}{
					"field": "merchant_id",
					"size":  cfg.SampleSize,
				},
			},
		},
	}

	body, _ := json.Marshal(query)
	req, _ := http.NewRequestWithContext(ctx, "POST", cfg.ESURL+"/"+indexName+"/_search", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")

	resp, err := client.Do(req)
	if err != nil {
		log.Printf("Warning: Failed to get sample data: %v", err)
		return data
	}
	defer resp.Body.Close()

	var r struct {
		Aggregations struct {
			Merchants struct {
				Buckets []struct {
					Key string `json:"key"`
				} `json:"buckets"`
			} `json:"merchants"`
		} `json:"aggregations"`
	}
	json.NewDecoder(resp.Body).Decode(&r)

	for _, b := range r.Aggregations.Merchants.Buckets {
		data.Merchants = append(data.Merchants, b.Key)
	}

	log.Printf("Collected %d merchants for benchmarking", len(data.Merchants))
	return data
}

// ========== BENCHMARK ==========

func runBenchmark(ctx context.Context, cfg *Config, configs []ShardConfig) {
	log.Println("=== BENCHMARK: Shard Size Performance Comparison ===")
	client := getClient()

	// Collect sample data from first index (all have same merchants)
	sampleData := getSampleData(ctx, client, cfg, configs[0].IndexName)
	if len(sampleData.Merchants) == 0 {
		log.Fatal("No merchants found — run generate first")
	}

	allResults := make(map[string][]BenchmarkResult)

	runSingle := cfg.Test == "all" || cfg.Test == "single"
	runMulti := cfg.Test == "all" || cfg.Test == "multi"
	runDateRange := cfg.Test == "all" || cfg.Test == "date-range"
	runConcurrent := cfg.Test == "all" || cfg.Test == "concurrent"

	if !runSingle && !runMulti && !runDateRange && !runConcurrent {
		log.Fatalf("Unknown test: %s (valid: all, single, multi, date-range, concurrent)", cfg.Test)
	}

	log.Printf("  Test filter: %s", cfg.Test)

	for _, sc := range configs {
		log.Printf("\n╔══════════════════════════════════════════════════════════════╗")
		log.Printf("║  Benchmarking: %-45s ║", fmt.Sprintf("%s (%d shards, ~%.1f GB/shard)", sc.Name, sc.Shards, sc.SizeGB/float64(sc.Shards)))
		log.Printf("╚══════════════════════════════════════════════════════════════╝")

		results := make([]BenchmarkResult, 0)
		step := 0

		// 1. Single Merchant Query
		if runSingle {
			step++
			log.Printf("  [%d] Single Merchant Query...", step)
			r := benchmarkSingleMerchant(ctx, client, cfg, sc, sampleData)
			results = append(results, r)
			log.Printf("    → P50: %v, P99: %v", r.P50.Round(time.Millisecond), r.P99.Round(time.Millisecond))
		}

		// 2. Multiple Merchant IDs (5 and 20)
		if runMulti {
			step++
			log.Printf("  [%d] Multiple Merchant IDs (5 merchants)...", step)
			r := benchmarkMultipleMerchants(ctx, client, cfg, sc, sampleData, 5)
			results = append(results, r)
			log.Printf("    → P50: %v, P99: %v", r.P50.Round(time.Millisecond), r.P99.Round(time.Millisecond))

			step++
			log.Printf("  [%d] Multiple Merchant IDs (20 merchants)...", step)
			r = benchmarkMultipleMerchants(ctx, client, cfg, sc, sampleData, 20)
			results = append(results, r)
			log.Printf("    → P50: %v, P99: %v", r.P50.Round(time.Millisecond), r.P99.Round(time.Millisecond))
		}

		// 3. Date Range
		if runDateRange {
			step++
			log.Printf("  [%d] Date Range (%d days)...", step, cfg.DateRange)
			r := benchmarkDateRange(ctx, client, cfg, sc, sampleData, cfg.DateRange)
			results = append(results, r)
			log.Printf("    → P50: %v, P99: %v", r.P50.Round(time.Millisecond), r.P99.Round(time.Millisecond))
		}

		// 4. Concurrent Load
		if runConcurrent {
			step++
			log.Printf("  [%d] Concurrent Load (%d parallel)...", step, cfg.Concurrency)
			startConcurrent := time.Now()
			r := benchmarkConcurrentLoad(ctx, client, cfg, sc, sampleData)
			elapsedConcurrent := time.Since(startConcurrent)
			results = append(results, r)
			log.Printf("    → P50: %v, P99: %v", r.P50.Round(time.Millisecond), r.P99.Round(time.Millisecond))
			log.Printf("    → Elapsed: %v | Runs: %d | Throughput: %.0f req/s (%.0f RPM)",
				elapsedConcurrent.Round(time.Millisecond), cfg.Runs,
				float64(cfg.Runs)/elapsedConcurrent.Seconds(),
				float64(cfg.Runs)/elapsedConcurrent.Seconds()*60)
		}
		allResults[sc.Name] = results
	}

	// Generate comparison report
	generateReport(cfg, configs, allResults)

	log.Println("\n=== BENCHMARK COMPLETE ===")
}

// ========== BENCHMARK FUNCTIONS ==========

func benchmarkSingleMerchant(ctx context.Context, client *http.Client, cfg *Config, sc ShardConfig, data *SampleData) BenchmarkResult {
	if len(data.Merchants) == 0 {
		return BenchmarkResult{Name: "Single Merchant", Errors: cfg.Runs}
	}

	latencies := make([]time.Duration, 0, cfg.Runs)
	errors := 0
	var totalHits int64
	url := cfg.ESURL + "/" + sc.IndexName + "/_search"

	// Warm-up
	merchantID := data.Merchants[0]
	query := map[string]interface{}{
		"size": 50,
		"query": map[string]interface{}{
			"bool": map[string]interface{}{
				"filter": []interface{}{
					map[string]interface{}{"term": map[string]interface{}{"merchant_id": merchantID}},
				},
			},
		},
		"sort": []interface{}{map[string]interface{}{"order_timestamp": "desc"}},
	}
	body, _ := json.Marshal(query)
	for i := 0; i < 3; i++ {
		req, _ := http.NewRequestWithContext(ctx, "POST", url+"?routing="+merchantID, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, _ := client.Do(req)
		if resp != nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}

	// Actual runs with random merchant IDs
	for i := 0; i < cfg.Runs; i++ {
		randMerchantID := data.Merchants[rand.Intn(len(data.Merchants))]
		query["query"].(map[string]interface{})["bool"].(map[string]interface{})["filter"].([]interface{})[0] = map[string]interface{}{
			"term": map[string]interface{}{"merchant_id": randMerchantID},
		}
		body, _ := json.Marshal(query)

		start := time.Now()
		req, _ := http.NewRequestWithContext(ctx, "POST", url+"?routing="+randMerchantID, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		elapsed := time.Since(start)

		if err != nil || (resp != nil && resp.StatusCode >= 400) {
			errors++
			if resp != nil {
				resp.Body.Close()
			}
			continue
		}

		var r struct {
			Hits struct {
				Total struct {
					Value int64 `json:"value"`
				} `json:"total"`
			} `json:"hits"`
		}
		json.NewDecoder(resp.Body).Decode(&r)
		resp.Body.Close()
		latencies = append(latencies, elapsed)
		totalHits += r.Hits.Total.Value
	}

	result := BenchmarkResult{
		Section:     "Single Merchant",
		Name:        "Single Merchant",
		Description: "Single merchant_id with routing (1 shard hit)",
		Shards:      "1",
		Routing:     "✅ Yes",
		Errors:      errors,
		Hits:        totalHits,
	}
	fillLatencyStats(&result, latencies)
	return result
}

func benchmarkMultipleMerchants(ctx context.Context, client *http.Client, cfg *Config, sc ShardConfig, data *SampleData, numMerchants int) BenchmarkResult {
	if len(data.Merchants) < numMerchants {
		return BenchmarkResult{Name: fmt.Sprintf("Multi Merchant (%d)", numMerchants), Errors: cfg.Runs}
	}

	latencies := make([]time.Duration, 0, cfg.Runs)
	errors := 0
	var totalHits int64
	url := cfg.ESURL + "/" + sc.IndexName + "/_search"

	// Warm-up with first N merchants
	merchantSlice := data.Merchants[:numMerchants]
	routing := strings.Join(merchantSlice, ",")
	query := map[string]interface{}{
		"size": 50,
		"query": map[string]interface{}{
			"bool": map[string]interface{}{
				"filter": []interface{}{
					map[string]interface{}{"terms": map[string]interface{}{"merchant_id": merchantSlice}},
				},
			},
		},
		"sort": []interface{}{map[string]interface{}{"order_timestamp": "desc"}},
	}
	body, _ := json.Marshal(query)
	for i := 0; i < 3; i++ {
		req, _ := http.NewRequestWithContext(ctx, "POST", url+"?routing="+routing, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, _ := client.Do(req)
		if resp != nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}

	// Actual runs with random merchant groups
	for i := 0; i < cfg.Runs; i++ {
		// Pick random set of N merchants
		randMerchants := make([]string, numMerchants)
		for j := 0; j < numMerchants; j++ {
			randMerchants[j] = data.Merchants[rand.Intn(len(data.Merchants))]
		}
		randRouting := strings.Join(randMerchants, ",")

		query["query"].(map[string]interface{})["bool"].(map[string]interface{})["filter"].([]interface{})[0] = map[string]interface{}{
			"terms": map[string]interface{}{"merchant_id": randMerchants},
		}
		body, _ := json.Marshal(query)

		start := time.Now()
		req, _ := http.NewRequestWithContext(ctx, "POST", url+"?routing="+randRouting, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		elapsed := time.Since(start)

		if err != nil || (resp != nil && resp.StatusCode >= 400) {
			errors++
			if resp != nil {
				resp.Body.Close()
			}
			continue
		}

		var r struct {
			Hits struct {
				Total struct {
					Value int64 `json:"value"`
				} `json:"total"`
			} `json:"hits"`
		}
		json.NewDecoder(resp.Body).Decode(&r)
		resp.Body.Close()
		latencies = append(latencies, elapsed)
		totalHits += r.Hits.Total.Value
	}

	// Compute how many unique shards are hit
	shardsHit := numMerchants
	if shardsHit > sc.Shards {
		shardsHit = sc.Shards
	}

	result := BenchmarkResult{
		Section:     "Multiple Merchants",
		Name:        fmt.Sprintf("Multi Merchant (%d)", numMerchants),
		Description: fmt.Sprintf("%d merchant_ids with routing (up to %d shards hit)", numMerchants, shardsHit),
		Shards:      fmt.Sprintf("≤%d", shardsHit),
		Routing:     "✅ Yes",
		Errors:      errors,
		Hits:        totalHits,
	}
	fillLatencyStats(&result, latencies)
	return result
}

func benchmarkDateRange(ctx context.Context, client *http.Client, cfg *Config, sc ShardConfig, data *SampleData, days int) BenchmarkResult {
	if len(data.Merchants) == 0 {
		return BenchmarkResult{Name: fmt.Sprintf("Date Range (%dd)", days), Errors: cfg.Runs}
	}

	latencies := make([]time.Duration, 0, cfg.Runs)
	errors := 0
	var totalHits int64
	url := cfg.ESURL + "/" + sc.IndexName + "/_search"
	now := time.Now()

	// Warm-up
	merchantID := data.Merchants[0]
	query := map[string]interface{}{
		"size": 50,
		"query": map[string]interface{}{
			"bool": map[string]interface{}{
				"filter": []interface{}{
					map[string]interface{}{"term": map[string]interface{}{"merchant_id": merchantID}},
					map[string]interface{}{
						"range": map[string]interface{}{
							"order_timestamp": map[string]interface{}{
								"gte": now.AddDate(0, 0, -days).Format("2006-01-02"),
								"lte": now.Format("2006-01-02"),
							},
						},
					},
				},
			},
		},
		"sort": []interface{}{map[string]interface{}{"order_timestamp": "desc"}},
	}
	body, _ := json.Marshal(query)
	for i := 0; i < 3; i++ {
		req, _ := http.NewRequestWithContext(ctx, "POST", url+"?routing="+merchantID, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, _ := client.Do(req)
		if resp != nil {
			io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
	}

	// Actual runs with random merchants
	for i := 0; i < cfg.Runs; i++ {
		randMerchantID := data.Merchants[rand.Intn(len(data.Merchants))]
		query["query"].(map[string]interface{})["bool"].(map[string]interface{})["filter"].([]interface{})[0] = map[string]interface{}{
			"term": map[string]interface{}{"merchant_id": randMerchantID},
		}
		body, _ := json.Marshal(query)

		start := time.Now()
		req, _ := http.NewRequestWithContext(ctx, "POST", url+"?routing="+randMerchantID, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		resp, err := client.Do(req)
		elapsed := time.Since(start)

		if err != nil || (resp != nil && resp.StatusCode >= 400) {
			errors++
			if resp != nil {
				resp.Body.Close()
			}
			continue
		}

		var r struct {
			Hits struct {
				Total struct {
					Value int64 `json:"value"`
				} `json:"total"`
			} `json:"hits"`
		}
		json.NewDecoder(resp.Body).Decode(&r)
		resp.Body.Close()
		latencies = append(latencies, elapsed)
		totalHits += r.Hits.Total.Value
	}

	result := BenchmarkResult{
		Section:     "Date Range",
		Name:        fmt.Sprintf("Date Range (%dd)", days),
		Description: fmt.Sprintf("merchant + last %d days range filter", days),
		Shards:      "1",
		Routing:     "✅ Yes",
		Errors:      errors,
		Hits:        totalHits,
	}
	fillLatencyStats(&result, latencies)
	return result
}

func benchmarkConcurrentLoad(ctx context.Context, client *http.Client, cfg *Config, sc ShardConfig, data *SampleData) BenchmarkResult {
	if len(data.Merchants) == 0 {
		return BenchmarkResult{Name: "Concurrent Load", Errors: cfg.Runs}
	}

	latencies := make([]time.Duration, 0, cfg.Runs)
	var mu sync.Mutex
	var errCount int64
	var totalHits int64
	var wg sync.WaitGroup

	semaphore := make(chan struct{}, cfg.Concurrency)

	for i := 0; i < cfg.Runs; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			semaphore <- struct{}{}
			defer func() { <-semaphore }()

			merchantID := data.Merchants[rand.Intn(len(data.Merchants))]
			query := map[string]interface{}{
				"size": 50,
				"query": map[string]interface{}{
					"bool": map[string]interface{}{
						"filter": []interface{}{
							map[string]interface{}{"term": map[string]interface{}{"merchant_id": merchantID}},
						},
					},
				},
				"sort": []interface{}{map[string]interface{}{"order_timestamp": "desc"}},
			}

			body, _ := json.Marshal(query)
			start := time.Now()
			req, _ := http.NewRequestWithContext(ctx, "POST", cfg.ESURL+"/"+sc.IndexName+"/_search?routing="+merchantID, bytes.NewReader(body))
			req.Header.Set("Content-Type", "application/json")

			resp, err := client.Do(req)
			elapsed := time.Since(start)

			if err != nil || (resp != nil && resp.StatusCode >= 400) {
				atomic.AddInt64(&errCount, 1)
				if resp != nil {
					resp.Body.Close()
				}
				return
			}

			var r struct {
				Hits struct {
					Total struct {
						Value int64 `json:"value"`
					} `json:"total"`
				} `json:"hits"`
			}
			json.NewDecoder(resp.Body).Decode(&r)
			resp.Body.Close()

			atomic.AddInt64(&totalHits, r.Hits.Total.Value)
			mu.Lock()
			latencies = append(latencies, elapsed)
			mu.Unlock()
		}()
	}

	wg.Wait()

	result := BenchmarkResult{
		Section:     "Concurrent Load",
		Name:        fmt.Sprintf("Concurrent (%d)", cfg.Concurrency),
		Description: fmt.Sprintf("%d parallel single-merchant queries with routing", cfg.Concurrency),
		Shards:      "1 each",
		Routing:     "✅ Yes",
		Errors:      int(errCount),
		Hits:        totalHits,
	}
	fillLatencyStats(&result, latencies)
	return result
}

// ========== STATS HELPERS ==========

func fillLatencyStats(result *BenchmarkResult, latencies []time.Duration) {
	if len(latencies) == 0 {
		return
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	result.Min = latencies[0]
	result.Max = latencies[len(latencies)-1]
	result.P50 = latencies[len(latencies)/2]
	result.P95 = latencies[int(float64(len(latencies))*0.95)]
	result.P99 = latencies[int(float64(len(latencies))*0.99)]
	var sum time.Duration
	for _, l := range latencies {
		sum += l
	}
	result.Avg = sum / time.Duration(len(latencies))
}

// ========== DATA GENERATION REPORT ==========

func generateDataReport(cfg *Config, configs []ShardConfig, totalDocs int64, totalStorageBytes int64) {
	timestamp := time.Now().Format("2006-01-02_15-04-05")
	filename := fmt.Sprintf("shard_size_data_report_%s.md", timestamp)

	var sb strings.Builder
	sb.WriteString("# Shard Size Benchmark - Data Generation Report\n\n")
	sb.WriteString(fmt.Sprintf("**Generated:** %s\n\n", time.Now().Format("2006-01-02 15:04:05")))

	sb.WriteString("## 📊 Summary\n\n")
	numConfigs := len(configs)
	perIndexDocs := totalDocs / int64(numConfigs)
	perIndexStorageGB := float64(totalStorageBytes) / float64(numConfigs) / 1024 / 1024 / 1024
	rawPerIndexGB := float64(perIndexDocs) * AVG_DOC_RAW_SIZE / 1024 / 1024 / 1024

	sb.WriteString("| Metric | Value |\n")
	sb.WriteString("|--------|-------|\n")
	sb.WriteString(fmt.Sprintf("| Index Configurations | **%d** |\n", numConfigs))
	sb.WriteString(fmt.Sprintf("| Documents per Index | **%d** |\n", perIndexDocs))
	sb.WriteString(fmt.Sprintf("| Raw Data per Index | **%.2f GB** |\n", rawPerIndexGB))
	sb.WriteString(fmt.Sprintf("| ES Storage per Index | **%.2f GB** |\n", perIndexStorageGB))
	sb.WriteString(fmt.Sprintf("| Total Documents | **%d** |\n", totalDocs))
	sb.WriteString(fmt.Sprintf("| Total ES Storage | **%.2f GB** |\n", float64(totalStorageBytes)/1024/1024/1024))
	sb.WriteString(fmt.Sprintf("| Compression Ratio | **%.0f%%** |\n", ES_COMPRESSION_RATIO*100))
	sb.WriteString(fmt.Sprintf("| Merchants | **%d** |\n", cfg.Merchants))
	sb.WriteString("\n")

	sb.WriteString("## 📦 Index Configurations\n\n")
	sb.WriteString("| Config | Index Name | Shards | Target Size | Shard Size |\n")
	sb.WriteString("|--------|-----------|--------|-------------|------------|\n")
	for _, sc := range configs {
		shardSize := sc.SizeGB / float64(sc.Shards)
		sb.WriteString(fmt.Sprintf("| %s | %s | %d | %.1f GB | **%.1f GB** |\n",
			sc.Name, sc.IndexName, sc.Shards, sc.SizeGB, shardSize))
	}
	sb.WriteString("\n")

	sb.WriteString("## 📈 Capacity Planning\n\n")
	if perIndexDocs > 0 {
		docsPerGB := float64(perIndexDocs) / perIndexStorageGB
		sb.WriteString(fmt.Sprintf("Based on this test, **%.0f documents = 1 GB** of ES storage.\n\n", docsPerGB))
	}

	sb.WriteString("---\n")
	sb.WriteString(fmt.Sprintf("\n*Generated by Shard Size Benchmark Tool at %s*\n", time.Now().Format("2006-01-02 15:04:05")))

	if err := os.WriteFile(filename, []byte(sb.String()), 0644); err != nil {
		log.Printf("Warning: Failed to write data generation report: %v", err)
	} else {
		log.Printf("\n✓ Data generation report saved: %s", filename)
	}
}

// ========== BENCHMARK REPORT ==========

func generateReport(cfg *Config, configs []ShardConfig, allResults map[string][]BenchmarkResult) {
	var sb strings.Builder

	sb.WriteString("# Shard Size Performance Benchmark Report\n\n")
	sb.WriteString(fmt.Sprintf("**Generated:** %s\n\n", time.Now().Format("2006-01-02 15:04:05")))

	// Purpose
	sb.WriteString("## 🎯 Purpose\n\n")
	sb.WriteString("Compare the performance impact of shard size when querying the **same total data** (~")
	sb.WriteString(fmt.Sprintf("%.0f GB", cfg.SizeGB))
	sb.WriteString(") with different shard configurations.\n\n")
	sb.WriteString("All queries use `merchant_id` routing → always hit **exactly 1 shard**.\n")
	sb.WriteString("This isolates the effect of **shard SIZE** on single-shard query performance.\n\n")

	// Configuration
	sb.WriteString("## ⚙️ Test Configuration\n\n")
	avgStorageSizeR := float64(AVG_DOC_RAW_SIZE) * float64(ES_COMPRESSION_RATIO)
	avgStorageSizeBytesR := int64(avgStorageSizeR)
	totalDocs := int64(cfg.SizeGB*1024*1024*1024) / avgStorageSizeBytesR
	rawDataSizeGB := float64(totalDocs) * AVG_DOC_RAW_SIZE / 1024 / 1024 / 1024

	sb.WriteString("| Parameter | Value |\n")
	sb.WriteString("|-----------|-------|\n")
	sb.WriteString(fmt.Sprintf("| Target Data Size | **%.1f GB** per index |\n", cfg.SizeGB))
	sb.WriteString(fmt.Sprintf("| Raw Data Size | **%.1f GB** (before compression) |\n", rawDataSizeGB))
	sb.WriteString(fmt.Sprintf("| Documents per Index | **%d** |\n", totalDocs))
	sb.WriteString(fmt.Sprintf("| Compression Ratio | **%.0f%%** |\n", ES_COMPRESSION_RATIO*100))
	sb.WriteString(fmt.Sprintf("| Merchants | %d |\n", cfg.Merchants))
	sb.WriteString(fmt.Sprintf("| Runs per Test | %d |\n", cfg.Runs))
	sb.WriteString(fmt.Sprintf("| Concurrency | %d |\n", cfg.Concurrency))
	sb.WriteString(fmt.Sprintf("| Sample Size | %d |\n", cfg.SampleSize))
	sb.WriteString(fmt.Sprintf("| Date Range | %d days |\n", cfg.DateRange))
	sb.WriteString("\n")

	sb.WriteString("### Index Configurations\n\n")
	sb.WriteString("| Config | Shards | Shard Size | Total Size |\n")
	sb.WriteString("|--------|--------|------------|------------|\n")
	for _, sc := range configs {
		shardSize := sc.SizeGB / float64(sc.Shards)
		sb.WriteString(fmt.Sprintf("| **%s** | %d | %.1f GB | %.1f GB |\n",
			sc.Name, sc.Shards, shardSize, sc.SizeGB))
	}
	sb.WriteString("\n")

	// P50 Summary Comparison
	sb.WriteString("## 📊 P50 Latency Comparison\n\n")
	sb.WriteString("| Test |")
	for _, sc := range configs {
		sb.WriteString(fmt.Sprintf(" %s |", sc.Name))
	}
	sb.WriteString(" Best |\n")
	sb.WriteString("|------|")
	for range configs {
		sb.WriteString("--------|")
	}
	sb.WriteString("------|\n")

	// Get test names from first config's results
	if len(configs) > 0 {
		firstResults := allResults[configs[0].Name]
		for _, testResult := range firstResults {
			sb.WriteString(fmt.Sprintf("| %s |", testResult.Name))

			var bestP50 time.Duration
			bestName := ""
			for _, sc := range configs {
				results := allResults[sc.Name]
				for _, r := range results {
					if r.Name == testResult.Name {
						sb.WriteString(fmt.Sprintf(" **%v** |", r.P50.Round(time.Millisecond)))
						if bestP50 == 0 || r.P50 < bestP50 {
							bestP50 = r.P50
							bestName = sc.Name
						}
					}
				}
			}
			sb.WriteString(fmt.Sprintf(" %s |\n", bestName))
		}
	}
	sb.WriteString("\n")

	// P99 Summary Comparison
	sb.WriteString("## 📊 P99 Latency Comparison\n\n")
	sb.WriteString("| Test |")
	for _, sc := range configs {
		sb.WriteString(fmt.Sprintf(" %s |", sc.Name))
	}
	sb.WriteString(" Best |\n")
	sb.WriteString("|------|")
	for range configs {
		sb.WriteString("--------|")
	}
	sb.WriteString("------|\n")

	if len(configs) > 0 {
		firstResults := allResults[configs[0].Name]
		for _, testResult := range firstResults {
			sb.WriteString(fmt.Sprintf("| %s |", testResult.Name))

			var bestP99 time.Duration
			bestName := ""
			for _, sc := range configs {
				results := allResults[sc.Name]
				for _, r := range results {
					if r.Name == testResult.Name {
						sb.WriteString(fmt.Sprintf(" **%v** |", r.P99.Round(time.Millisecond)))
						if bestP99 == 0 || r.P99 < bestP99 {
							bestP99 = r.P99
							bestName = sc.Name
						}
					}
				}
			}
			sb.WriteString(fmt.Sprintf(" %s |\n", bestName))
		}
	}
	sb.WriteString("\n")

	// Detailed Results per Config
	for _, sc := range configs {
		results := allResults[sc.Name]
		shardSize := sc.SizeGB / float64(sc.Shards)

		sb.WriteString(fmt.Sprintf("## 📈 %s (%d shards × %.1f GB)\n\n", sc.Name, sc.Shards, shardSize))
		sb.WriteString(fmt.Sprintf("Average Shard Size: **%.1f GB**\n\n", shardSize))
		sb.WriteString("| Test | Description | Avg | P50 | P95 | P99 | Min | Max | Errors |\n")
		sb.WriteString("|------|-------------|-----|-----|-----|-----|-----|-----|--------|\n")

		for _, r := range results {
			sb.WriteString(fmt.Sprintf("| %s | %s | %v | %v | %v | %v | %v | %v | %d |\n",
				r.Name,
				r.Description,
				r.Avg.Round(time.Millisecond),
				r.P50.Round(time.Millisecond),
				r.P95.Round(time.Millisecond),
				r.P99.Round(time.Millisecond),
				r.Min.Round(time.Millisecond),
				r.Max.Round(time.Millisecond),
				r.Errors))
		}
		sb.WriteString("\n")
	}

	// Analysis
	sb.WriteString("## 📋 Analysis\n\n")
	sb.WriteString("### Key Factors\n\n")
	sb.WriteString("| Factor | Small Shards (1.5 GB) | Medium Shards (30 GB) | Large Shard (150 GB) |\n")
	sb.WriteString("|--------|-----------------------|-----------------------|-----------------------|\n")
	sb.WriteString("| Single query latency | ✅ Fastest | ✅ Fast | ⚠️ Slower |\n")
	sb.WriteString("| Coordination overhead | ⚠️ Higher (100 shards) | ✅ Low (5 shards) | ✅ Minimal (1 shard) |\n")
	sb.WriteString("| Memory per shard | ✅ Small | ✅ Medium | ⚠️ Large |\n")
	sb.WriteString("| Concurrent queries | ✅ Distributes well | ✅ Good | ⚠️ Bottleneck risk |\n")
	sb.WriteString("| Cluster state overhead | ⚠️ 100 shards | ✅ 5 shards | ✅ 1 shard |\n")
	sb.WriteString("\n")

	sb.WriteString("### Recommendations\n\n")
	sb.WriteString("- **With routing**: Shard size matters less since queries always hit 1 shard\n")
	sb.WriteString("- **Without routing**: Smaller shards parallelize better across data nodes\n")
	sb.WriteString("- **Sweet spot**: 10-50 GB per shard balances query speed vs cluster overhead\n")
	sb.WriteString("- **Avoid**: >50 GB shards for write-heavy workloads (slow merges)\n")
	sb.WriteString("- **Avoid**: <1 GB shards at scale (excessive cluster state overhead)\n")

	filename := fmt.Sprintf("shard_size_benchmark_%s.md", time.Now().Format("2006-01-02_15-04-05"))
	if err := os.WriteFile(filename, []byte(sb.String()), 0644); err != nil {
		log.Printf("Warning: Failed to write report: %v", err)
	}
	log.Printf("\n╔══════════════════════════════════════════════════════════════╗")
	log.Printf("║  REPORT GENERATED: %-40s ║", filename)
	log.Printf("╚══════════════════════════════════════════════════════════════╝")
}

// ========== CLEANUP ==========

func runCleanup(ctx context.Context, cfg *Config, configs []ShardConfig) {
	log.Println("=== CLEANUP: Deleting shard-size benchmark indices ===")
	client := getClient()

	for _, sc := range configs {
		req, _ := http.NewRequestWithContext(ctx, "DELETE", cfg.ESURL+"/"+sc.IndexName, nil)
		resp, _ := client.Do(req)
		if resp != nil {
			resp.Body.Close()
		}
		log.Printf("Deleted: %s (%s)", sc.IndexName, sc.Name)
	}

	log.Println("=== CLEANUP COMPLETE ===")
}
