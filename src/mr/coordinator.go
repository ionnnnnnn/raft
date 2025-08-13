package mr

import (
	"log"
	"sync"
	"time"
)
import "net"
import "os"
import "net/rpc"
import "net/http"

//ion@LAPTOP-LLD1AKEK:/$ cd mnt/d/code/intern/ds/src/main
//ion@LAPTOP-LLD1AKEK:/mnt/d/code/intern/ds/src/main$ export GOROOT=/usr/local/go
//ion@LAPTOP-LLD1AKEK:/mnt/d/code/intern/ds/src/main$ export GOPATH=$HOME/go
//ion@LAPTOP-LLD1AKEK:/mnt/d/code/intern/ds/src/main$ export PATH=$PATH:/usr/local/go/bin
//ion@LAPTOP-LLD1AKEK:/mnt/d/code/intern/ds/src/main$ source ~/.bashrc

type Coordinator struct {
	// Your definitions here.
	coordinatorLock sync.Mutex
	inputFiles      []string

	nextMapId    int
	nextReduceId int

	mapFinish    map[int]bool
	reduceFinish map[int]bool
	mapNum       int
	reduceNum    int

	nextWorkerId int
	workerInfo   map[int]WorkerInfo
}

type WorkerInfo struct {
	taskId    int
	state     string // map reduce finish wait
	startTime time.Time
}

// Your code here -- RPC handlers for the worker to call.
func (c *Coordinator) AskForTask(args *MRArgs, reply *MRReply) error {
	// if new, set worker id
	if args.WorkerId == -1 {
		c.coordinatorLock.Lock()
		args.WorkerId = c.nextWorkerId
		c.nextWorkerId++
		c.coordinatorLock.Unlock()
	}
	reply.WorkerId = args.WorkerId
	reply.NReduce = c.reduceNum
	reply.NMap = c.mapNum

	// create worker info
	c.coordinatorLock.Lock()
	currWorkerInfo := c.workerInfo[reply.WorkerId]

	// send task
	if c.Done() {
		// send finish
		currWorkerInfo.state = "finish"
		reply.TaskType = "finish"
	} else {
		if c.MapDone() {
			currWorkerInfo.taskId = c.GetNextReduceId()
			if currWorkerInfo.taskId != -1 {
				// send reduce task
				currWorkerInfo.state = "reduce"
				reply.TaskId = currWorkerInfo.taskId
				reply.TaskType = "reduce"
			} else {
				// send wait
				currWorkerInfo.state = "wait"
				reply.TaskType = "wait"
			}
		} else {
			currWorkerInfo.taskId = c.GetNextMapId()
			//fmt.Printf("next map id is %d\n", currWorkerInfo.taskId)
			if currWorkerInfo.taskId != -1 {
				// send map task
				currWorkerInfo.state = "map"
				reply.TaskId = currWorkerInfo.taskId
				reply.TaskType = "map"
				reply.Filename = c.inputFiles[currWorkerInfo.taskId]
			} else {
				// send wait
				currWorkerInfo.state = "wait"
				reply.TaskType = "wait"
			}
		}
	}

	// save worker info
	currWorkerInfo.startTime = time.Now()
	c.workerInfo[reply.WorkerId] = currWorkerInfo
	c.coordinatorLock.Unlock()

	return nil
}

func (c *Coordinator) FinishTask(args *MRArgs, reply *MRReply) error {
	// get worker info
	workerId := args.WorkerId
	c.coordinatorLock.Lock()
	currWorker := c.workerInfo[workerId]
	// worker info state -> wait
	taskType := currWorker.state
	currWorker.state = "wait"
	c.workerInfo[workerId] = currWorker

	// finish task count +1
	if taskType == "map" {
		c.mapFinish[currWorker.taskId] = true
		//fmt.Printf("map finish num %d\n", len(c.mapFinish))
	} else if taskType == "reduce" {
		c.reduceFinish[currWorker.taskId] = true
		//fmt.Printf("reduce finish num %d\n", len(c.reduceFinish))
	}
	c.coordinatorLock.Unlock()

	return nil
}

func (c *Coordinator) GetNextMapId() int {
	// map task 还没分发完
	if c.nextMapId < c.mapNum {
		c.nextMapId++
		return c.nextMapId - 1
	}
	// 超过10s未完成的 map task
	for _, info := range c.workerInfo {
		if time.Now().Sub(info.startTime) > 10*time.Second && info.state == "map" {
			info.state = "none"
			return info.taskId
		}
	}
	// map task 都在正常执行
	return -1
}

func (c *Coordinator) GetNextReduceId() int {
	// reduce task 还没分发完
	if c.nextReduceId < c.reduceNum {
		c.nextReduceId++
		return c.nextReduceId - 1
	}
	// 超过10s未完成的 reduce task
	for _, info := range c.workerInfo {
		if time.Now().Sub(info.startTime) > 10*time.Second && info.state == "reduce" {
			info.state = "none"
			return info.taskId
		}
	}
	// reduce task 都在正常执行
	return -1
}

// an example RPC handler.
//
// the RPC argument and reply types are defined in rpc.go.
func (c *Coordinator) Example(args *ExampleArgs, reply *ExampleReply) error {
	reply.Y = args.X + 1
	return nil
}

// start a thread that listens for RPCs from worker.go
func (c *Coordinator) server() {
	rpc.Register(c)
	rpc.HandleHTTP()
	//l, e := net.Listen("tcp", ":1234")
	sockname := coordinatorSock()
	os.Remove(sockname)
	l, e := net.Listen("unix", sockname)
	if e != nil {
		log.Fatal("listen error:", e)
	}
	go http.Serve(l, nil)
}

// main/mrcoordinator.go calls Done() periodically to find out
// if the entire job has finished.
func (c *Coordinator) Done() bool {
	// Your code here.
	//if c.reduceNum == len(c.reduceFinish) {
	//	fmt.Printf("all done\n")
	//}
	return c.reduceNum == len(c.reduceFinish)
}

func (c *Coordinator) MapDone() bool {
	return c.mapNum == len(c.mapFinish)
}

// create a Coordinator.
// main/mrcoordinator.go calls this function.
// nReduce is the number of reduce tasks to use.
func MakeCoordinator(files []string, nReduce int) *Coordinator {
	c := Coordinator{}

	// Your code here.
	c.inputFiles = files
	c.workerInfo = make(map[int]WorkerInfo)
	c.coordinatorLock = sync.Mutex{}
	c.nextWorkerId = 0
	c.nextMapId = 0
	c.nextReduceId = 0
	c.reduceNum = nReduce
	c.mapNum = len(files)
	c.mapFinish = make(map[int]bool)
	c.reduceFinish = make(map[int]bool)
	//fmt.Printf("map n %d\n", c.mapNum)

	c.server()
	return &c
}
