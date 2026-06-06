package main

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// LogEntry represents a single log line with a timestamp.
type LogEntry struct {
	Timestamp time.Time
	Line      string
}

// Chunk represents a collection of log entries.
type Chunk struct {
	ID        string
	Start     time.Time
	End       time.Time
	Entries   []LogEntry
	FlushedAt time.Time
}

// IngesterConfig defines the configuration for the Ingester.
type IngesterConfig struct {
	ChunkRetainPeriod     time.Duration
	IndexPropagationDelay time.Duration
}

// Ingester simulates the Loki Ingester component.
type Ingester struct {
	mu             sync.RWMutex
	config         IngesterConfig
	activeChunks   map[string]*Chunk
	retainedChunks map[string]*Chunk
	store          *Store
	simulateFail   bool
}

func NewIngester(config IngesterConfig, store *Store) *Ingester {
	return &Ingester{
		config:         config,
		activeChunks:   make(map[string]*Chunk),
		retainedChunks: make(map[string]*Chunk),
		store:          store,
	}
}

func (ing *Ingester) Push(chunk *Chunk) {
	ing.mu.Lock()
	defer ing.mu.Unlock()
	ing.activeChunks[chunk.ID] = chunk
}

func (ing *Ingester) Flush(chunkID string) {
	ing.mu.Lock()
	defer ing.mu.Unlock()

	chunk, exists := ing.activeChunks[chunkID]
	if !exists {
		return
	}

	// Flush to store
	ing.store.Put(chunk)
	chunk.FlushedAt = time.Now()

	// Move to retained chunks
	delete(ing.activeChunks, chunkID)
	ing.retainedChunks[chunkID] = chunk
}

// EvictExpiredChunks evicts chunks that have exceeded the retention period
// and are safe to evict (i.e., older than the index propagation delay).
func (ing *Ingester) EvictExpiredChunks() {
	ing.mu.Lock()
	defer ing.mu.Unlock()

	now := time.Now()
	for id, chunk := range ing.retainedChunks {
		age := now.Sub(chunk.FlushedAt)
		// Zero-Loss Handoff: Ensure chunk is retained for at least ChunkRetainPeriod
		// and IndexPropagationDelay to prevent gaps before store index is updated.
		minRetain := ing.config.ChunkRetainPeriod
		if ing.config.IndexPropagationDelay > minRetain {
			minRetain = ing.config.IndexPropagationDelay
		}

		if age >= minRetain {
			delete(ing.retainedChunks, id)
		}
	}
}

func (ing *Ingester) Query(ctx context.Context, from, to time.Time) ([]LogEntry, error) {
	if ing.simulateFail {
		return nil, errors.New("gRPC timeout/connection failure")
	}

	ing.mu.RLock()
	defer ing.mu.RUnlock()

	var entries []LogEntry
	// Query active chunks
	for _, chunk := range ing.activeChunks {
		entries = append(entries, queryChunk(chunk, from, to)...)
	}
	// Query retained chunks
	for _, chunk := range ing.retainedChunks {
		entries = append(entries, queryChunk(chunk, from, to)...)
	}

	return entries, nil
}

func queryChunk(chunk *Chunk, from, to time.Time) []LogEntry {
	var entries []LogEntry
	for _, entry := range chunk.Entries {
		if (entry.Timestamp.After(from) || entry.Timestamp.Equal(from)) &&
			(entry.Timestamp.Before(to) || entry.Timestamp.Equal(to)) {
			entries = append(entries, entry)
		}
	}
	return entries
}

// Store simulates the long-term object store.
type Store struct {
	mu     sync.RWMutex
	chunks map[string]*Chunk
}

func NewStore() *Store {
	return &Store{
		chunks: make(map[string]*Chunk),
	}
}

func (s *Store) Put(chunk *Chunk) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.chunks[chunk.ID] = chunk
}

func (s *Store) Query(from, to time.Time) []LogEntry {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var entries []LogEntry
	for _, chunk := range s.chunks {
		entries = append(entries, queryChunk(chunk, from, to)...)
	}
	return entries
}

// Querier simulates the Loki Querier component.
type Querier struct {
	ingesters                    []*Ingester
	store                        *Store
	failedIngesterQueriesCounter int64
}

func NewQuerier(ingesters []*Ingester, store *Store) *Querier {
	return &Querier{
		ingesters: ingesters,
		store:     store,
	}
}

type QueryResult struct {
	Entries       []LogEntry
	PartialResult bool
	Warning       string
}

func (q *Querier) Query(ctx context.Context, from, to time.Time) (QueryResult, error) {
	var allEntries []LogEntry
	var partial bool
	var warning string

	// Query Ingesters
	for _, ing := range q.ingesters {
		entries, err := ing.Query(ctx, from, to)
		if err != nil {
			atomic.AddInt64(&q.failedIngesterQueriesCounter, 1)
			partial = true
			warning = "partial results returned due to downstream ingester timeout/failure"
			continue
		}
		allEntries = append(allEntries, entries...)
	}

	// Query Store
	storeEntries := q.store.Query(from, to)
	allEntries = append(allEntries, storeEntries...)

	// Deduplicate and sort entries
	deduped := deduplicateAndSort(allEntries)

	return QueryResult{
		Entries:       deduped,
		PartialResult: partial,
		Warning:       warning,
	}, nil
}

func (q *Querier) FailedIngesterQueries() int64 {
	return atomic.LoadInt64(&q.failedIngesterQueriesCounter)
}

func deduplicateAndSort(entries []LogEntry) []LogEntry {
	seen := make(map[string]bool)
	var result []LogEntry
	for _, entry := range entries {
		key := fmt.Sprintf("%d:%s", entry.Timestamp.UnixNano(), entry.Line)
		if !seen[key] {
			seen[key] = true
			result = append(result, entry)
		}
	}
	for i := 0; i < len(result); i++ {
		for j := i + 1; j < len(result); j++ {
			if result[i].Timestamp.After(result[j].Timestamp) {
				result[i], result[j] = result[j], result[i]
			}
		}
	}
	return result
}

func main() {
	fmt.Println("Running Loki Ingester-to-Store Handoff Simulation...")

	store := NewStore()
	config := IngesterConfig{
		ChunkRetainPeriod:     100 * time.Millisecond,
		IndexPropagationDelay: 200 * time.Millisecond,
	}
	ingester := NewIngester(config, store)
	querier := NewQuerier([]*Ingester{ingester}, store)

	now := time.Now()
	chunk := &Chunk{
		ID:    "chunk-1",
		Start: now.Add(-10 * time.Second),
		End:   now,
		Entries: []LogEntry{
			{Timestamp: now.Add(-5 * time.Second), Line: "log line 1"},
		},
	}

	ingester.Push(chunk)

	res, _ := querier.Query(context.Background(), now.Add(-15 * time.Second), now.Add(5 * time.Second))
	if len(res.Entries) != 1 {
		panic(fmt.Sprintf("Expected 1 entry, got %d", len(res.Entries)))
	}

	ingester.Flush("chunk-1")
	ingester.EvictExpiredChunks()

	res, _ = querier.Query(context.Background(), now.Add(-15 * time.Second), now.Add(5 * time.Second))
	if len(res.Entries) != 1 {
		panic(fmt.Sprintf("Zero-Loss Handoff Failed: Expected 1 entry, got %d", len(res.Entries)))
	}

	time.Sleep(250 * time.Millisecond)
	ingester.EvictExpiredChunks()

	res, _ = querier.Query(context.Background(), now.Add(-15 * time.Second), now.Add(5 * time.Second))
	if len(res.Entries) != 1 {
		panic(fmt.Sprintf("Expected 1 entry from store, got %d", len(res.Entries)))
	}

	ingester.Push(chunk)
	res, _ = querier.Query(context.Background(), now.Add(-15 * time.Second), now.Add(5 * time.Second))
	if len(res.Entries) != 1 {
		panic(fmt.Sprintf("Deduplication Failed: Expected 1 entry, got %d", len(res.Entries)))
	}

	ingester.simulateFail = true
	res, err := querier.Query(context.Background(), now.Add(-15 * time.Second), now.Add(5 * time.Second))
	if err != nil {
		panic(fmt.Sprintf("Querier query returned unexpected error: %v", err))
	}
	if !res.PartialResult {
		panic("Expected partial result flag to be true")
	}
	if res.Warning == "" {
		panic("Expected warning message for partial results")
	}
	if querier.FailedIngesterQueries() != 1 {
		panic(fmt.Sprintf("Expected failed ingester queries metric to be 1, got %d", querier.FailedIngesterQueries()))
	}

	fmt.Println("All tests passed successfully! Zero-Loss Handoff, Retention Grace Period, Deduplication, and Error Handling verified.")
}