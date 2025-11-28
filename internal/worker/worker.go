package worker

import (
	"fmt"
	"log"
	"mapReduceGoPro/internal/master"
	"mapReduceGoPro/pkg/mapreduce"
	"time"
)

// Worker executes map and reduce tasks assigned by the master
type Worker struct {
	ID       int
	Master   *master.Master
	MapFn    mapreduce.MapFunc
	ReduceFn mapreduce.ReduceFunc
}

// NewWorker creates a new worker instance
func NewWorker(id int, m *master.Master, mapFn mapreduce.MapFunc, reduceFn mapreduce.ReduceFunc) *Worker {
	return &Worker{
		ID:       id,
		Master:   m,
		MapFn:    mapFn,
		ReduceFn: reduceFn,
	}
}

// Run starts the worker's main loop
// The worker continuously requests tasks from the master and executes them
func (w *Worker) Run() {
	log.Printf("Worker %d started", w.ID)

	for {
		task := w.Master.RequestTask()

		switch task.Type {
		case master.NoTask:
			// No task available, wait a bit before asking again
			time.Sleep(100 * time.Millisecond)
			continue

		case master.DoneTask:
			log.Printf("Worker %d: All tasks completed, shutting down", w.ID)
			return

		case master.MapTask:
			if err := w.executeMapTask(task); err != nil {
				log.Printf("Worker %d: Map task %d failed: %v", w.ID, task.TaskID, err)
				// Don't report completion on error, let timeout handle it
				continue
			}
			if err := w.Master.ReportCompletion(task); err != nil {
				log.Printf("Worker %d: Failed to report map task completion: %v", w.ID, err)
			}

		case master.ReduceTask:
			if err := w.executeReduceTask(task); err != nil {
				log.Printf("Worker %d: Reduce task %d failed: %v", w.ID, task.TaskID, err)
				// Don't report completion on error, let timeout handle it
				continue
			}
			if err := w.Master.ReportCompletion(task); err != nil {
				log.Printf("Worker %d: Failed to report reduce task completion: %v", w.ID, err)
			}
		}
	}
}

// executeMapTask executes a map task
// It reads the input file, calls the map function, partitions the results,
// and writes intermediate files
func (w *Worker) executeMapTask(task master.Task) error {
	log.Printf("Worker %d: Executing map task %d on file %s", w.ID, task.TaskID, task.Data)

	// Read input file
	contents, err := mapreduce.ReadFile(task.Data)
	if err != nil {
		return fmt.Errorf("failed to read input file: %w", err)
	}

	// Call user's map function
	kvs := w.MapFn(task.Data, contents)

	// Partition key-value pairs by reducer
	nReduce := w.Master.GetNReduce()
	partitions := make(map[int][]mapreduce.KeyValue)

	for _, kv := range kvs {
		reducerID := mapreduce.PartitionKey(kv.Key, nReduce)
		partitions[reducerID] = append(partitions[reducerID], kv)
	}

	// Write intermediate files for each partition
	for reduceID, kvs := range partitions {
		if err := mapreduce.WriteIntermediateFile(task.TaskID, reduceID, kvs); err != nil {
			return fmt.Errorf("failed to write intermediate file: %w", err)
		}
	}

	// If no keys were emitted for some reducers, that's fine - they'll just have empty partitions
	log.Printf("Worker %d: Map task %d completed, wrote %d partitions", w.ID, task.TaskID, len(partitions))
	return nil
}

// executeReduceTask executes a reduce task
// It reads all intermediate files for this reducer, groups values by key,
// calls the reduce function, and writes the output file
func (w *Worker) executeReduceTask(task master.Task) error {
	log.Printf("Worker %d: Executing reduce task %d", w.ID, task.TaskID)

	// Read all intermediate files for this reducer
	nMap := w.Master.GetNMap()
	keyValues, err := mapreduce.ReadAllIntermediateFilesForReducer(task.TaskID, nMap)
	if err != nil {
		return fmt.Errorf("failed to read intermediate files: %w", err)
	}

	// Apply reduce function to each key
	results := make(map[string]string)
	for key, values := range keyValues {
		result := w.ReduceFn(key, values)
		results[key] = result
	}

	// Write output file
	if err := mapreduce.WriteOutputFile(task.TaskID, results); err != nil {
		return fmt.Errorf("failed to write output file: %w", err)
	}

	log.Printf("Worker %d: Reduce task %d completed, processed %d keys", w.ID, task.TaskID, len(results))
	return nil
}

