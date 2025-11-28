package master

import (
	"fmt"
	"log"
	"sync"
	"time"
)

// Master coordinates the MapReduce job execution
// It tracks map and reduce tasks, assigns them to workers, and handles timeouts
type Master struct {
	mu sync.Mutex

	// Input files to process
	inputFiles []string
	nReduce    int

	// Map task tracking
	mapTasks    []TaskStatus
	nMap        int
	mapCompleted int

	// Reduce task tracking
	reduceTasks    []TaskStatus
	reduceCompleted int

	// Job completion
	done bool
}

// NewMaster creates a new Master instance
func NewMaster(inputFiles []string, nReduce int) *Master {
	nMap := len(inputFiles)
	
	m := &Master{
		inputFiles:   inputFiles,
		nReduce:      nReduce,
		nMap:         nMap,
		mapTasks:     make([]TaskStatus, nMap),
		reduceTasks:  make([]TaskStatus, nReduce),
		mapCompleted: 0,
		reduceCompleted: 0,
		done:         false,
	}

	// Initialize all map tasks as idle
	for i := range m.mapTasks {
		m.mapTasks[i] = TaskStatus{State: Idle}
	}

	// Initialize all reduce tasks as idle
	for i := range m.reduceTasks {
		m.reduceTasks[i] = TaskStatus{State: Idle}
	}

	// Start timeout detection goroutine
	go m.detectTimeouts()

	return m
}

// RequestTask assigns a task to a requesting worker
// Returns a task or DoneTask if all work is complete
func (m *Master) RequestTask() Task {
	m.mu.Lock()
	defer m.mu.Unlock()

	// First, try to assign map tasks
	for i := 0; i < m.nMap; i++ {
		if m.mapTasks[i].State == Idle {
			m.mapTasks[i].State = InProgress
			m.mapTasks[i].AssignedAt = time.Now()
			return Task{
				Type:   MapTask,
				TaskID: i,
				Data:   m.inputFiles[i],
			}
		}
	}

	// Check if all map tasks are completed
	if m.mapCompleted < m.nMap {
		// Some map tasks are still in progress, wait
		return Task{Type: NoTask}
	}

	// All map tasks done, now assign reduce tasks
	for i := 0; i < m.nReduce; i++ {
		if m.reduceTasks[i].State == Idle {
			m.reduceTasks[i].State = InProgress
			m.reduceTasks[i].AssignedAt = time.Now()
			return Task{
				Type:   ReduceTask,
				TaskID: i,
				Data:   "", // Reduce tasks don't need input data
			}
		}
	}

	// Check if all reduce tasks are completed
	if m.reduceCompleted < m.nReduce {
		// Some reduce tasks are still in progress, wait
		return Task{Type: NoTask}
	}

	// All work is done
	m.done = true
	return Task{Type: DoneTask}
}

// ReportCompletion is called by a worker when it finishes a task
func (m *Master) ReportCompletion(task Task) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	switch task.Type {
	case MapTask:
		if task.TaskID < 0 || task.TaskID >= m.nMap {
			return fmt.Errorf("invalid map task ID: %d", task.TaskID)
		}
		if m.mapTasks[task.TaskID].State == InProgress {
			m.mapTasks[task.TaskID].State = Completed
			m.mapCompleted++
			log.Printf("Map task %d completed. Progress: %d/%d", task.TaskID, m.mapCompleted, m.nMap)
		}
	case ReduceTask:
		if task.TaskID < 0 || task.TaskID >= m.nReduce {
			return fmt.Errorf("invalid reduce task ID: %d", task.TaskID)
		}
		if m.reduceTasks[task.TaskID].State == InProgress {
			m.reduceTasks[task.TaskID].State = Completed
			m.reduceCompleted++
			log.Printf("Reduce task %d completed. Progress: %d/%d", task.TaskID, m.reduceCompleted, m.nReduce)
		}
	}

	return nil
}

// detectTimeouts runs in a goroutine and checks for tasks stuck in progress
// If a task has been in progress for more than 10 seconds, it's reset to idle
func (m *Master) detectTimeouts() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			m.mu.Lock()
			
			if m.done {
				m.mu.Unlock()
				return
			}

			timeout := 10 * time.Second
			now := time.Now()

			// Check map tasks
			for i := range m.mapTasks {
				if m.mapTasks[i].State == InProgress {
					if now.Sub(m.mapTasks[i].AssignedAt) > timeout {
						log.Printf("Map task %d timed out, reassigning...", i)
						m.mapTasks[i].State = Idle
					}
				}
			}

			// Check reduce tasks
			for i := range m.reduceTasks {
				if m.reduceTasks[i].State == InProgress {
					if now.Sub(m.reduceTasks[i].AssignedAt) > timeout {
						log.Printf("Reduce task %d timed out, reassigning...", i)
						m.reduceTasks[i].State = Idle
					}
				}
			}

			m.mu.Unlock()
		}
	}
}

// IsDone returns true if all tasks are completed
func (m *Master) IsDone() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.done
}

// GetNReduce returns the number of reducers
func (m *Master) GetNReduce() int {
	return m.nReduce
}

// GetNMap returns the number of map tasks
func (m *Master) GetNMap() int {
	return m.nMap
}

