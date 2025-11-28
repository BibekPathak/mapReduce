package master

import "time"

// TaskType represents the type of task
type TaskType int

const (
	NoTask TaskType = iota
	MapTask
	ReduceTask
	DoneTask
)

// TaskState represents the state of a task
type TaskState string

const (
	Idle       TaskState = "idle"
	InProgress TaskState = "in-progress"
	Completed TaskState = "completed"
)

// Task represents a work item that can be assigned to a worker
type Task struct {
	Type   TaskType
	TaskID int
	Data   string // For map tasks: filename, For reduce tasks: empty
}

// TaskStatus tracks the status of a task
type TaskStatus struct {
	State      TaskState
	AssignedAt time.Time
}

