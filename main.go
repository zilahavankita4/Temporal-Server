package main

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

type TaskState string

const (
	TaskStateScheduled TaskState = "Scheduled"
	TaskStateStarted   TaskState = "Started"
	TaskStateCompleted TaskState = "Completed"
	TaskStateTimedOut  TaskState = "TimedOut"
)

type WorkflowTask struct {
	ID           string
	State        TaskState
	Token        string
	Sticky       bool
	LastDispatch time.Time
	WorkerID     string
}

type HistoryEngine struct {
	mu       sync.Mutex
	tasks    map[string]*WorkflowTask
	tokenGen int
}

func NewHistoryEngine() *HistoryEngine {
	return &HistoryEngine{
		tasks: make(map[string]*WorkflowTask),
	}
}

func (h *HistoryEngine) CreateTask(id string, sticky bool) *WorkflowTask {
	h.mu.Lock()
	defer h.mu.Unlock()
	task := &WorkflowTask{
		ID:     id,
		State:  TaskStateScheduled,
		Sticky: sticky,
	}
	h.tasks[id] = task
	return task
}

func (h *HistoryEngine) DispatchTask(id string, workerID string) (string, error) {
	h.mu.Lock()
	defer h.mu.Unlock()

	task, exists := h.tasks[id]
	if !exists {
		return "", errors.New("task not found")
	}

	if task.State == TaskStateStarted {
		return "", fmt.Errorf("task already started by worker %s", task.WorkerID)
	}

	h.tokenGen++
	token := fmt.Sprintf("token-%d", h.tokenGen)
	task.State = TaskStateStarted
	task.Token = token
	task.WorkerID = workerID
	task.LastDispatch = time.Now()

	return token, nil
}

func (h *HistoryEngine) CompleteTask(id string, token string, workerID string) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	task, exists := h.tasks[id]
	if !exists {
		return errors.New("task not found")
	}

	if task.Token != token {
		return fmt.Errorf("invalid task token: expected %s, got %s (lease expired or reassigned)", task.Token, token)
	}

	if task.State != TaskStateStarted {
		return fmt.Errorf("task in invalid state for completion: %s", task.State)
	}

	task.State = TaskStateCompleted
	fmt.Printf("Task %s successfully completed by worker %s\n", id, workerID)
	return nil
}

func (h *HistoryEngine) FailoverStickyTask(id string) error {
	h.mu.Lock()
	defer h.mu.Unlock()

	task, exists := h.tasks[id]
	if !exists {
		return errors.New("task not found")
	}

	if !task.Sticky {
		return errors.New("task is not sticky")
	}

	task.State = TaskStateScheduled
	task.Sticky = false
	task.Token = ""
	task.WorkerID = ""
	fmt.Printf("Task %s failed over from sticky queue to normal queue\n", id)
	return nil
}

func main() {
	fmt.Println("Simulating Sticky Queue Failover and Worker Reconnection...")

	engine := NewHistoryEngine()
	taskID := "workflow-task-1"
	engine.CreateTask(taskID, true)

	token1, err := engine.DispatchTask(taskID, "worker-1")
	if err != nil {
		fmt.Printf("Error dispatching to worker-1: %v\n", err)
		return
	}
	fmt.Printf("Dispatched task %s to worker-1 with token %s\n", taskID, token1)

	err = engine.FailoverStickyTask(taskID)
	if err != nil {
		fmt.Printf("Error during failover: %v\n", err)
		return
	}

	token2, err := engine.DispatchTask(taskID, "worker-2")
	if err != nil {
		fmt.Printf("Error dispatching to worker-2: %v\n", err)
		return
	}
	fmt.Printf("Dispatched task %s to worker-2 with token %s\n", taskID, token2)

	err = engine.CompleteTask(taskID, token1, "worker-1")
	if err != nil {
		fmt.Printf("Worker-1 completion rejected (expected): %v\n", err)
	} else {
		fmt.Println("ERROR: Worker-1 completed the task successfully (duplicate execution!)")
	}

	err = engine.CompleteTask(taskID, token2, "worker-2")
	if err != nil {
		fmt.Printf("Worker-2 completion failed: %v\n", err)
	} else {
		fmt.Println("Worker-2 completed the task successfully.")
	}
}
