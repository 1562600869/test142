package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"
)

type Task struct {
	ID                string                 `json:"id"`
	Status            string                 `json:"status"`
	Type              string                 `json:"type"`
	Input             map[string]interface{} `json:"input"`
	Output            map[string]interface{} `json:"output"`
	AssignedWorkerID  string                 `json:"assigned_worker_id"`
	WorkerID          string                 `json:"worker_id"`
	Progress          int                    `json:"progress"`
	CreatedAt         time.Time              `json:"created_at"`
	AssignedAt        time.Time              `json:"assigned_at"`
}

type Worker struct {
	ID          string    `json:"id"`
	Hostname    string    `json:"hostname"`
	Threads     int       `json:"threads"`
	Status      string    `json:"status"`
	LastHeartbeat time.Time `json:"last_heartbeat"`
}

var (
	tasks      = make(map[string]*Task)
	tasksMutex sync.RWMutex

	workers      = make(map[string]*Worker)
	workersMutex sync.RWMutex

	workerIndex = 0
)

func main() {
	http.HandleFunc("/tasks", tasksHandler)
	http.HandleFunc("/tasks/", taskHandler)
	http.HandleFunc("/workers", workersHandler)
	http.HandleFunc("/workers/register", registerHandler)
	http.HandleFunc("/workers/next-task", nextTaskHandler)
	http.HandleFunc("/workers/heartbeat", heartbeatHandler)
	http.HandleFunc("/", indexHandler)

	go monitorWorkers()

	fmt.Println("Scheduler running on :8080")
	http.ListenAndServe(":8080", nil)
}

func workersHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	workersMutex.RLock()
	list := make([]*Worker, 0, len(workers))
	for _, w := range workers {
		list = append(list, w)
	}
	workersMutex.RUnlock()
	json.NewEncoder(w).Encode(list)
}

func indexHandler(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/" {
		data, _ := os.ReadFile("index.html")
		w.Header().Set("Content-Type", "text/html")
		w.Write(data)
		return
	}
	http.NotFound(w, r)
}

func tasksHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	if r.Method == "POST" {
		var task Task
		json.NewDecoder(r.Body).Decode(&task)
		task.ID = fmt.Sprintf("task_%d", time.Now().UnixNano())
		task.Status = "pending"
		task.CreatedAt = time.Now()
		task.Progress = 0

		tasksMutex.Lock()
		tasks[task.ID] = &task
		tasksMutex.Unlock()

		json.NewEncoder(w).Encode(task)
	} else {
		tasksMutex.RLock()
		list := make([]*Task, 0, len(tasks))
		for _, t := range tasks {
			list = append(list, t)
		}
		tasksMutex.RUnlock()
		json.NewEncoder(w).Encode(list)
	}
}

func taskHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	id := r.URL.Path[len("/tasks/"):]
	
	if r.URL.Path == "/tasks/"+id+"/result" && r.Method == "POST" {
		var data struct {
			WorkerID string                 `json:"worker_id"`
			Result   map[string]interface{} `json:"result"`
		}
		json.NewDecoder(r.Body).Decode(&data)

		tasksMutex.Lock()
		defer tasksMutex.Unlock()
		
		task, ok := tasks[id]
		if !ok {
			w.WriteHeader(404)
			return
		}
		
		if task.AssignedWorkerID != data.WorkerID {
			w.WriteHeader(409)
			json.NewEncoder(w).Encode(map[string]string{
				"error": "Worker ID mismatch: task was reassigned",
			})
			return
		}
		
		task.Status = "completed"
		task.Output = data.Result
		task.Progress = 100
		w.WriteHeader(200)
		return
	}

	tasksMutex.RLock()
	task, ok := tasks[id]
	tasksMutex.RUnlock()

	if !ok {
		w.WriteHeader(404)
		return
	}
	json.NewEncoder(w).Encode(task)
}

func registerHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	var worker Worker
	json.NewDecoder(r.Body).Decode(&worker)
	worker.ID = fmt.Sprintf("worker_%d", time.Now().UnixNano())
	worker.Status = "online"
	worker.LastHeartbeat = time.Now()

	workersMutex.Lock()
	workers[worker.ID] = &worker
	workersMutex.Unlock()

	json.NewEncoder(w).Encode(worker)
}

func nextTaskHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	workerID := r.URL.Query().Get("worker_id")

	tasksMutex.Lock()
	defer tasksMutex.Unlock()

	var pendingTasks []*Task
	for _, t := range tasks {
		if t.Status == "pending" {
			pendingTasks = append(pendingTasks, t)
		}
	}

	var selectedTask *Task
	if len(pendingTasks) > 0 {
		workerIndex++
		selectedTask = pendingTasks[workerIndex%len(pendingTasks)]
		selectedTask.Status = "running"
		selectedTask.WorkerID = workerID
		selectedTask.AssignedWorkerID = workerID
		selectedTask.AssignedAt = time.Now()
	}

	if selectedTask != nil {
		json.NewEncoder(w).Encode(selectedTask)
	} else {
		json.NewEncoder(w).Encode(map[string]interface{}{})
	}
}

func heartbeatHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Access-Control-Allow-Origin", "*")

	var data map[string]string
	json.NewDecoder(r.Body).Decode(&data)
	workerID := data["id"]

	workersMutex.Lock()
	if worker, ok := workers[workerID]; ok {
		worker.LastHeartbeat = time.Now()
		worker.Status = "online"
	}
	workersMutex.Unlock()

	w.WriteHeader(200)
}

func monitorWorkers() {
	for {
		time.Sleep(5 * time.Second)
		
		now := time.Now()
		workersMutex.Lock()
		tasksMutex.Lock()

		for id, worker := range workers {
			if now.Sub(worker.LastHeartbeat) > 30*time.Second {
				worker.Status = "offline"
				
				for _, task := range tasks {
					if task.WorkerID == id && task.Status == "running" {
						task.Status = "pending"
						task.WorkerID = ""
						task.AssignedWorkerID = ""
					}
				}
			}
		}

		tasksMutex.Unlock()
		workersMutex.Unlock()
	}
}
