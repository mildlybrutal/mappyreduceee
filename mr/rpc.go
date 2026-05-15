package mr

type RequestTaskArgs struct{} //worker sends when asking for work

// coordinator sends this back
type RequestTaskReply struct {
	Task Task
}

//worker sends when it finishes a task.

type ReportTaskArgs struct {
	Type    TaskType
	ID      int
	Success bool
}

type ReportTaskReply struct{} //coordinator's acknowledgement

func coordinatorSock() string {
	return "/var/tmp/mapreduce-coordinator"
}
