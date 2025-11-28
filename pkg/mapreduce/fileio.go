package mapreduce

import (
	"encoding/json"
	"fmt"
	"os"
	"sort"
)

// WriteIntermediateFile writes key-value pairs to an intermediate file
// Format: mr-mapTaskID-reduceID.json
func WriteIntermediateFile(mapTaskID, reduceID int, kvs []KeyValue) error {
	filename := fmt.Sprintf("mr-%d-%d.json", mapTaskID, reduceID)
	
	file, err := os.Create(filename)
	if err != nil {
		return fmt.Errorf("failed to create intermediate file %s: %w", filename, err)
	}
	defer file.Close()

	encoder := json.NewEncoder(file)
	if err := encoder.Encode(kvs); err != nil {
		return fmt.Errorf("failed to encode intermediate data: %w", err)
	}

	return nil
}

// ReadIntermediateFile reads key-value pairs from an intermediate file
func ReadIntermediateFile(filename string) ([]KeyValue, error) {
	file, err := os.Open(filename)
	if err != nil {
		return nil, fmt.Errorf("failed to open intermediate file %s: %w", filename, err)
	}
	defer file.Close()

	var kvs []KeyValue
	decoder := json.NewDecoder(file)
	if err := decoder.Decode(&kvs); err != nil {
		return nil, fmt.Errorf("failed to decode intermediate data: %w", err)
	}

	return kvs, nil
}

// ReadAllIntermediateFilesForReducer reads all intermediate files for a specific reducer
// Returns a map of key -> list of values
func ReadAllIntermediateFilesForReducer(reduceID, nMap int) (map[string][]string, error) {
	keyValues := make(map[string][]string)

	for mapTaskID := 0; mapTaskID < nMap; mapTaskID++ {
		filename := fmt.Sprintf("mr-%d-%d.json", mapTaskID, reduceID)
		
		kvs, err := ReadIntermediateFile(filename)
		if err != nil {
			// File might not exist if no keys were partitioned to this reducer
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}

		// Group values by key
		for _, kv := range kvs {
			keyValues[kv.Key] = append(keyValues[kv.Key], kv.Value)
		}
	}

	return keyValues, nil
}

// WriteOutputFile writes the final output for a reducer
// Format: mr-out-reduceID.txt
// Keys are sorted for deterministic output
func WriteOutputFile(reduceID int, results map[string]string) error {
	// Ensure output directory exists
	if err := os.MkdirAll("output", 0755); err != nil {
		return fmt.Errorf("failed to create output directory: %w", err)
	}

	filename := fmt.Sprintf("output/mr-out-%d.txt", reduceID)
	
	file, err := os.Create(filename)
	if err != nil {
		return fmt.Errorf("failed to create output file %s: %w", filename, err)
	}
	defer file.Close()

	// Sort keys for deterministic output
	keys := make([]string, 0, len(results))
	for k := range results {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	// Write sorted results
	for _, key := range keys {
		_, err := fmt.Fprintf(file, "%s %s\n", key, results[key])
		if err != nil {
			return fmt.Errorf("failed to write output: %w", err)
		}
	}

	return nil
}

// ReadFile reads a file and returns its contents as a string
// UTF-8 safe reading
func ReadFile(filename string) (string, error) {
	data, err := os.ReadFile(filename)
	if err != nil {
		return "", fmt.Errorf("failed to read file %s: %w", filename, err)
	}
	return string(data), nil
}

