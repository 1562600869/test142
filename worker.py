#!/usr/bin/env python3
import json
import time
import socket
import threading
import argparse
import math
import queue
from urllib import request, parse

SCHEDULER_URL = "http://localhost:8080"
worker_id = None
running = True
result_queue = queue.Queue()

def register_worker(threads):
    hostname = socket.gethostname()
    data = json.dumps({
        "hostname": hostname,
        "threads": threads
    }).encode()
    req = request.Request(f"{SCHEDULER_URL}/workers/register", data=data, headers={"Content-Type": "application/json"})
    with request.urlopen(req) as resp:
        result = json.loads(resp.read())
        return result["id"]

def heartbeat():
    global worker_id, running
    while running:
        try:
            data = json.dumps({"id": worker_id}).encode()
            req = request.Request(f"{SCHEDULER_URL}/workers/heartbeat", data=data, headers={"Content-Type": "application/json"})
            request.urlopen(req)
        except:
            pass
        time.sleep(10)

def is_prime(n):
    if n < 2:
        return False
    if n == 2:
        return True
    if n % 2 == 0:
        return False
    for i in range(3, int(math.sqrt(n)) + 1, 2):
        if n % i == 0:
            return False
    return True

def execute_task(task):
    task_type = task["type"]
    task_input = task["input"]
    
    if task_type == "prime":
        number = int(task_input["number"])
        result = is_prime(number)
        return {"number": number, "is_prime": result}
    
    elif task_type == "string":
        text = task_input["text"]
        operation = task_input.get("operation", "reverse")
        if operation == "reverse":
            return {"original": text, "result": text[::-1]}
        elif operation == "uppercase":
            return {"original": text, "result": text.upper()}
        elif operation == "length":
            return {"original": text, "length": len(text)}
    
    return {"error": "unknown task type"}

def result_submitter():
    global worker_id, running
    while running:
        try:
            task_id, result = result_queue.get(timeout=1)
            
            data = json.dumps({
                "worker_id": worker_id,
                "result": result
            }).encode()
            
            req = request.Request(
                f"{SCHEDULER_URL}/tasks/{task_id}/result", 
                data=data, 
                headers={"Content-Type": "application/json"}
            )
            
            with request.urlopen(req) as resp:
                if resp.status == 200:
                    print(f"Result submitted for task {task_id}")
                elif resp.status == 409:
                    print(f"Result rejected for task {task_id}: worker mismatch")
            
            result_queue.task_done()
            
        except queue.Empty:
            continue
        except Exception as e:
            print(f"Error submitting result: {e}")
            time.sleep(1)

def worker_thread(thread_id):
    global worker_id, running
    while running:
        try:
            req = request.Request(f"{SCHEDULER_URL}/workers/next-task?worker_id={worker_id}")
            with request.urlopen(req) as resp:
                task = json.loads(resp.read())
            
            if not task.get("id"):
                time.sleep(1)
                continue
            
            print(f"Thread {thread_id}: Executing task {task['id']}")
            
            result = execute_task(task)
            
            result_queue.put((task["id"], result))
            
            print(f"Thread {thread_id}: Completed task {task['id']}")
            
        except Exception as e:
            time.sleep(1)

def main():
    global worker_id, running
    
    parser = argparse.ArgumentParser()
    parser.add_argument("--threads", type=int, default=2, help="Number of worker threads")
    args = parser.parse_args()
    
    worker_id = register_worker(args.threads)
    print(f"Registered as worker: {worker_id}")
    
    heartbeat_thread = threading.Thread(target=heartbeat, daemon=True)
    heartbeat_thread.start()
    
    submitter_thread = threading.Thread(target=result_submitter, daemon=True)
    submitter_thread.start()
    
    threads = []
    for i in range(args.threads):
        t = threading.Thread(target=worker_thread, args=(i,), daemon=True)
        t.start()
        threads.append(t)
    
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        running = False
        print("Shutting down...")

if __name__ == "__main__":
    main()