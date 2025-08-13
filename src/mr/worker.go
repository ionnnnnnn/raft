package mr

import (
	"fmt"
	"io/ioutil"
	"os"
	"strconv"
	"strings"
	"time"
)
import "log"
import "net/rpc"
import "hash/fnv"

// Map functions return a slice of KeyValue.
type KeyValue struct {
	Key   string
	Value string
}

// use ihash(key) % NReduce to choose the reduce
// task number for each KeyValue emitted by Map.
func ihash(key string) int {
	h := fnv.New32a()
	h.Write([]byte(key))
	return int(h.Sum32() & 0x7fffffff)
}

// main/mrworker.go calls this function.
func Worker(mapf func(string, string) []KeyValue,
	reducef func(string, []string) string) {

	// Your worker implementation here.
	id := -1
	for {
		// call AskForTask
		args := MRArgs{}
		args.WorkerId = id
		reply := MRReply{}
		call("Coordinator.AskForTask", &args, &reply)
		id = reply.WorkerId
		//fmt.Printf("worker %d get %s task %d\n", id, reply.TaskType, reply.TaskId)
		switch reply.TaskType {
		case "finish":
			return
		case "wait":
			time.Sleep(1 * time.Second)
			break
		// do task, send FinishTask
		case "map":
			DoMapTask(&reply, mapf, id)
			break
		case "reduce":
			DoReduceTask(&reply, reducef, id)
		}
	}
}

func DoMapTask(reply *MRReply, mapf func(string, string) []KeyValue, id int) {
	// get file content
	f, err := os.Open(reply.Filename)
	if err != nil {
		fmt.Printf("打开文件出错: %v\n", err)
		return
	}
	content, err := ioutil.ReadAll(f)

	// map, save result to file mr-X-Y
	mapResult := mapf(reply.Filename, string(content))
	//fmt.Printf("map result key %v  val %v\n", mapResult[0].Key, mapResult[0].Value)
	files := make([]*os.File, reply.NReduce)
	for i := 0; i < reply.NReduce; i++ {
		files[i], _ = os.Create("mr-" + strconv.Itoa(reply.TaskId) + "-" + strconv.Itoa(i))
	}
	for i := 0; i < len(mapResult); i++ {
		index := ihash(mapResult[i].Key) % reply.NReduce
		fmt.Fprintf(files[index], "%v %v\n", mapResult[i].Key, mapResult[i].Value)
	}
	for _, file := range files {
		file.Close()
	}

	args := MRArgs{}
	args.WorkerId = id

	call("Coordinator.FinishTask", &args, &MRReply{})
}

func DoReduceTask(reply *MRReply, reducef func(string, []string) string, id int) {
	intermeidate := make(map[string][]string)
	for i := 0; i < reply.NMap; i++ {
		filename := "mr-" + strconv.Itoa(i) + "-" + strconv.Itoa(reply.TaskId)
		// read mr file content
		file, err := os.Open(filename)
		if err != nil {
			fmt.Printf("error\n")
		}
		content, ioerr := ioutil.ReadAll(file)
		if ioerr != nil {
			fmt.Printf("error\n")
		}

		// get line
		lines := strings.Split(string(content), "\n")
		for _, pair := range lines {
			kv := strings.Split(pair, " ")
			// k v pair
			if len(kv) == 2 {
				key := kv[0]
				value := kv[1]
				if val, ok := intermeidate[key]; ok {
					intermeidate[key] = append(val, value)
				} else {
					intermeidate[key] = append(make([]string, 0), value)
				}
			}
		}
	}

	// create and write mr out file
	file, err := os.Create("mr-out-" + strconv.Itoa(reply.TaskId))
	if err == nil {
		for k, v := range intermeidate {
			result := reducef(k, v)
			fmt.Fprintf(file, "%v %v\n", k, result)
		}
	}
	file.Close()

	args := MRArgs{}
	args.WorkerId = id
	call("Coordinator.FinishTask", &args, &MRReply{})
}

// example function to show how to make an RPC call to the coordinator.
//
// the RPC argument and reply types are defined in rpc.go.
func CallExample() {

	// declare an argument structure.
	args := ExampleArgs{}

	// fill in the argument(s).
	args.X = 99

	// declare a reply structure.
	reply := ExampleReply{}

	// send the RPC request, wait for the reply.
	// the "Coordinator.Example" tells the
	// receiving server that we'd like to call
	// the Example() method of struct Coordinator.
	ok := call("Coordinator.Example", &args, &reply)
	if ok {
		// reply.Y should be 100.
		fmt.Printf("reply.Y %v\n", reply.Y)
	} else {
		fmt.Printf("call failed!\n")
	}
}

// send an RPC request to the coordinator, wait for the response.
// usually returns true.
// returns false if something goes wrong.
func call(rpcname string, args interface{}, reply interface{}) bool {
	// c, err := rpc.DialHTTP("tcp", "127.0.0.1"+":1234")
	sockname := coordinatorSock()
	c, err := rpc.DialHTTP("unix", sockname)
	if err != nil {
		log.Fatal("dialing:", err)
	}
	defer c.Close()

	err = c.Call(rpcname, args, reply)
	if err == nil {
		return true
	}

	fmt.Println(err)
	return false
}
