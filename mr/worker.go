package mr

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"net/rpc"
	"os"
	"sort"
	"time"
)

type MapFunc func(filename string, contents string) []KeyValue
type ReduceFunc func(key string, values []string) string

// returns which reduce bucket a key belongs to.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

func Worker(mapf MapFunc, reducef ReduceFunc) {
	for {
		task := requestTask()

		switch task.Type {
		case MapTask:
			err := doMap(task, mapf)
			reportTask(task, err == nil)

		case ReduceTask:
			err := doReduce(task, reducef)
			reportTask(task, err == nil)

		case WaitTask:
			// coordinator has no work ready yet — sleep and retry
			time.Sleep(time.Second)

		case ExitTask:
			// job is done, shut down cleanly
			return
		}
	}
}
func requestTask() Task {
	args := RequestTaskArgs{}
	reply := RequestTaskReply{}

	ok := call("Coordinator.RequestTask", &args, &reply)
	if !ok {
		os.Exit(0)
	}
	return reply.Task
}

// Tells the coordinator whether we succeeded or failed.
func reportTask(task Task, success bool) {
	args := ReportTaskArgs{
		Type:    task.Type,
		ID:      task.ID,
		Success: success,
	}
	reply := ReportTaskReply{}
	call("Coordinator.ReportTask", &args, &reply)
}

func doMap(task Task, mapf MapFunc) error {
	//read input file
	file, err := os.Open(task.InputFile)

	if err != nil {
		return fmt.Errorf("doMap: open %v: %w", task.InputFile, err)
	}
	defer file.Close()

	content, err := io.ReadAll(file)
	if err != nil {
		return fmt.Errorf("doMap: read %v: %w", task.InputFile, err)
	}

	// call user's map function
	kvs := mapf(task.InputFile, string(content)) // Key Value, Key is the input file, value is the content

	//sort key-value pairs into NReduce buckets
	buckets := make([][]KeyValue, task.NReduce)
	for _, kv := range kvs {
		bucket := ihash(kv.Key) % task.NReduce
		buckets[bucket] = append(buckets[bucket], kv)
	}

	// write each bucket to its intermediate file
	for reduceID, bucket := range buckets {
		filename := fmt.Sprintf("mr-%d-%d", task.ID, reduceID)
		f, err := os.Create(filename)
		if err != nil {
			return fmt.Errorf("doMap: create %v: %w", filename, err)
		}
		enc := json.NewEncoder(f)
		for _, kv := range bucket {
			if err := enc.Encode(kv); err != nil {
				f.Close()
				return fmt.Errorf("doMap: encode %v: %w", filename, err)
			}
		}
		f.Close()
	}
	return nil
}

func doReduce(task Task, reducef ReduceFunc) error {
	// read all intermediate files for this bucket
	var kvs []KeyValue
	for mapID := 0; mapID < task.NMap; mapID++ {
		filename := fmt.Sprintf("mr-%d-%d", mapID, task.ID)
		f, err := os.Open(filename)
		if err != nil {
			return fmt.Errorf("doReduce: open %v: %w", filename, err)
		}

		dec := json.NewDecoder(f)
		for {
			var kv KeyValue
			if err := dec.Decode(&kv); err != nil {
				break //EOF
			}
			kvs = append(kvs, kv)
		}
		f.Close()
	}

	// sort by key so identical keys are adjacent
	sort.Slice(kvs, func(i, j int) bool {
		return kvs[i].Key < kvs[j].Key
	})

	// group by key, call reducef for each group
	outFile, err := os.Create(fmt.Sprintf("mr-out-%d", task.ID))
	if err != nil {
		return fmt.Errorf("doReduce: create output: %w", err)
	}
	defer outFile.Close()

	i := 0
	for i < len(kvs) {
		// find the range of identical keys
		j := i + 1
		for j < len(kvs) && kvs[j].Key == kvs[i].Key {
			j++
		}

		// collect all values for this key
		var values []string
		for k := i; k < j; k++ {
			values = append(values, kvs[k].Value)
		}

		// call user's reduce function
		output := reducef(kvs[i].Key, values)
		fmt.Fprintf(outFile, "%v %v\n", kvs[i].Key, output)

		i = j
	}

	return nil
}

func call(rpcname string, args interface{}, reply interface{}) bool {
	sock := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sock)
	if err != nil {
		return false
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	return err == nil
}
