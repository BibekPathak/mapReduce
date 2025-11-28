package main

import (
	"fmt"
	"log"
	"mapReduceGoPro/internal/master"
	"mapReduceGoPro/internal/worker"
	"mapReduceGoPro/pkg/mapreduce"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

// Map function for word count example
// Splits text into words and emits each word with count "1"
func Map(filename string, contents string) []mapreduce.KeyValue {
	words := strings.Fields(contents)
	var kvs []mapreduce.KeyValue

	for _, word := range words {
		// Convert to lowercase for case-insensitive counting
		word = strings.ToLower(word)
		// Remove punctuation (simple approach)
		word = strings.Trim(word, ".,!?;:\"()[]{}")
		if word != "" {
			kvs = append(kvs, mapreduce.KeyValue{
				Key:   word,
				Value: "1",
			})
		}
	}

	return kvs
}

// Reduce function for word count example
// Counts the number of values (occurrences) for each key
func Reduce(key string, values []string) string {
	return fmt.Sprintf("%d", len(values))
}

func main() {
	// Create input and output directories if they don't exist
	if err := os.MkdirAll("input", 0755); err != nil {
		log.Fatalf("Failed to create input directory: %v", err)
	}
	if err := os.MkdirAll("output", 0755); err != nil {
		log.Fatalf("Failed to create output directory: %v", err)
	}

	// Get input files from input directory
	inputDir := "input"
	entries, err := os.ReadDir(inputDir)
	if err != nil {
		log.Fatalf("Failed to read input directory: %v", err)
	}

	var inputFiles []string
	for _, entry := range entries {
		if !entry.IsDir() {
			inputFiles = append(inputFiles, filepath.Join(inputDir, entry.Name()))
		}
	}

	if len(inputFiles) == 0 {
		log.Fatal("No input files found in ./input directory")
	}

	log.Printf("Found %d input files", len(inputFiles))

	// Run MapReduce job
	// Using 3 reducers for this example
	nReduce := 3
	runMapReduce(inputFiles, nReduce, Map, Reduce)

	// Clean up intermediate files
	intermediateFiles, err := filepath.Glob("mr-*.json")
	if err == nil {
		for _, file := range intermediateFiles {
			if err := os.Remove(file); err != nil {
				log.Printf("Warning: Failed to remove intermediate file %s: %v", file, err)
			}
		}
	}

	log.Printf("MapReduce job completed. Check ./output directory for results.")
}

// runMapReduce executes a MapReduce job
// It creates a master, starts worker goroutines, and waits for completion
func runMapReduce(inputFiles []string, nReduce int, mapFn mapreduce.MapFunc, reduceFn mapreduce.ReduceFunc) {
	log.Printf("Starting MapReduce job with %d input files and %d reducers", len(inputFiles), nReduce)

	// Create master
	m := master.NewMaster(inputFiles, nReduce)

	// Start workers (using goroutines for concurrency)
	nWorkers := 5
	var wg sync.WaitGroup

	for i := 0; i < nWorkers; i++ {
		wg.Add(1)
		w := worker.NewWorker(i, m, mapFn, reduceFn)
		go func(w *worker.Worker) {
			defer wg.Done()
			w.Run()
		}(w)
	}

	// Wait for all workers to complete
	wg.Wait()

	log.Printf("MapReduce job completed successfully")
}

