package mr

type KeyValue struct {
	Key   string
	Value string
}

type TaskType int

const (
	MapTask    TaskType = iota // 0 — process an input file
	ReduceTask                 // 1 — aggregate intermediate results
	WaitTask                   // 2 — no task ready yet, worker should sleep
	ExitTask                   // 3 — all work done, worker should shut down
)

type TaskStatus int

const (
	Idle       TaskStatus = iota // 0 — not yet assigned
	InProgress                   // 1 — assigned to a worker
	Completed                    // 2 — worker reported success
)

type Task struct {
	Type      TaskType
	ID        int
	InputFile string
	NReduce   int
	NMap      int
}
