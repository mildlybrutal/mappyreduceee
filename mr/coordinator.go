package mr

import (
	"log"
	"net"
	"net/http"
	"net/rpc"
	"sync"
	"time"
)

type TaskEntry struct {
	task      Task
	status    TaskStatus
	startTime time.Time
}

type Coordinator struct {
	mu          sync.Mutex
	mapTasks    []TaskEntry
	reduceTasks []TaskEntry
	nMap        int
	nReduce     int
	mapDone     bool
	reduceDone  bool
}

func (c *Coordinator) RequestTask(args *RequestTaskArgs, reply *RequestTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Phase 1 : Map tasks
	if !c.mapDone {
		for i := range c.mapTasks {
			if c.mapTasks[i].status == Idle {
				// assigning the task to the "requesting" worker
				c.mapTasks[i].status = InProgress
				c.mapTasks[i].startTime = time.Now()
				reply.Task = c.mapTasks[i].task
				return nil
			}
		}
		reply.Task = Task{
			Type: WaitTask,
		}
		return nil
	}
	//Phase 2 : All mapping tasks done, handing out Reduce tasks
	if !c.reduceDone {
		for i := range c.reduceTasks {
			if c.reduceTasks[i].status == Idle {
				c.reduceTasks[i].status = InProgress
				c.reduceTasks[i].startTime = time.Now()
				reply.Task = c.reduceTasks[i].task
				return nil
			}
		}
		// all reduce tasks assigned but not completed
		reply.Task = Task{Type: WaitTask}
		return nil
	}
	// Phase 3: everything done, tell worker to exit
	reply.Task = Task{Type: ExitTask}

	return nil
}

func (c *Coordinator) ReportTask(args *ReportTaskArgs, reply *ReportTaskReply) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if !args.Success {
		// worker failed — reset task to Idle so it gets reassigned
		if args.Type == MapTask {
			c.mapTasks[args.ID].status = Idle
		} else {
			c.reduceTasks[args.ID].status = Idle
		}
		return nil
	}

	// mark the task completed
	if args.Type == MapTask {
		c.mapTasks[args.ID].status = Completed
	} else {
		c.reduceTasks[args.ID].status = Completed
	}

	// check if the current phase is fully done
	c.checkPhaseTransition()
	return nil
}

func (c *Coordinator) checkPhaseTransition() {
	if !c.mapDone {
		for _, t := range c.mapTasks {
			if t.status != Completed {
				return
			}
		}

		c.mapDone = true
		log.Println("coordinator: all map tasks done, starting reduce phase")
		return
	}
	if !c.reduceDone {
		for _, t := range c.reduceTasks {
			if t.status != Completed {
				return
			}
		}
		c.reduceDone = true
		log.Println("coordinator: all reduce tasks done, job complete")
	}
}

// watchdog runs in the background for the entire job duration.
// Every 5 seconds it scans all tasks and resets any InProgress task that has been running for more than 10 seconds.

// Fault Tolerance
func (c *Coordinator) watchdog() {
	for {
		time.Sleep(5 * time.Second)

		c.mu.Lock()

		// job already done — stop watching
		if c.reduceDone {
			c.mu.Unlock()
			return
		}

		now := time.Now()

		// scan map tasks
		for i := range c.mapTasks {
			if c.mapTasks[i].status == InProgress {
				elapsed := now.Sub(c.mapTasks[i].startTime)
				if elapsed > 10*time.Second {
					log.Printf("watchdog: map task %d timed out after %v, reassigning\n",
						c.mapTasks[i].task.ID, elapsed)
					c.mapTasks[i].status = Idle
					c.mapTasks[i].startTime = time.Time{} // zero out the time
				}
			}
		}

		// scan reduce tasks
		for i := range c.reduceTasks {
			if c.reduceTasks[i].status == InProgress {
				elapsed := now.Sub(c.reduceTasks[i].startTime)
				if elapsed > 10*time.Second {
					log.Printf("watchdog: reduce task %d timed out after %v, reassigning\n",
						c.reduceTasks[i].task.ID, elapsed)
					c.reduceTasks[i].status = Idle
					c.reduceTasks[i].startTime = time.Time{}
				}
			}
		}

		c.mu.Unlock()
	}
}

func (c *Coordinator) Done() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reduceDone
}

//// This creates and initializes the coordinator,
// then starts the RPC server so workers can connect.
// files: input files (one map task per file)
// nReduce: number of reduce buckets/tasks

func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{
		nMap:        len(files),
		nReduce:     nReduce,
		mapTasks:    make([]TaskEntry, len(files)),
		reduceTasks: make([]TaskEntry, nReduce),
	}

	for i, file := range files {
		c.mapTasks[i] = TaskEntry{
			task: Task{
				Type:      MapTask,
				ID:        i,
				InputFile: file,
				NReduce:   nReduce,
				NMap:      len(files),
			},
			status: Idle,
		}
	}
	for i := 0; i < nReduce; i++ {
		c.reduceTasks[i] = TaskEntry{
			task: Task{
				Type:    ReduceTask,
				ID:      i,
				NReduce: nReduce,
				NMap:    len(files),
			},
			status: Idle,
		}
	}
	go c.watchdog()
	c.startRPCServer()
	return &c
}

func (c *Coordinator) startRPCServer() {
	rpc.Register(c)
	rpc.HandleHTTP()

	sock := coordinatorSock()
	l, err := net.Listen("unix", sock)
	if err != nil {
		log.Fatal("coordinator: listen error:", err)
	}

	go http.Serve(l, nil)
	log.Println("coordinator: RPC server started on", sock)
}
