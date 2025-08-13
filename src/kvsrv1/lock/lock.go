package lock

import (
	"6.5840/kvsrv1/rpc"
	"6.5840/kvtest1"
	"fmt"
	"time"
)

type Lock struct {
	// IKVClerk is a go interface for k/v clerks: the interface hides
	// the specific Clerk type of ck but promises that ck supports
	// Put and Get.  The tester passes the clerk in when calling
	// MakeLock().
	ck kvtest.IKVClerk
	// You may add code here
	key     string
	id      string
	version rpc.Tversion
	locked  bool
}

// The tester calls MakeLock() and passes in a k/v clerk; your code can
// perform a Put or Get by calling lk.ck.Put() or lk.ck.Get().
//
// Use l as the key to store the "lock state" (you would have to decide
// precisely what the lock state is).
func MakeLock(ck kvtest.IKVClerk, l string) *Lock {
	lk := &Lock{ck: ck}
	// You may add code here
	lk.key = l
	lk.id = kvtest.RandValue(8)
	lk.locked = false
	lk.version = 0
	return lk
}

// 获取不到锁则等待和重试，直到获取到锁函数才返回，
func (lk *Lock) Acquire() {
	// Your code here
	if lk.locked {
		return
	}
	lk.locked = true

	for {
		// 锁占用则一直循环 get 和 wait
		for {
			lockID, lockVersion, err := lk.ck.Get(lk.key)
			if lockID == "" || err == rpc.ErrNoKey {
				// 获取并更新 version
				lk.version = lockVersion
				if err == rpc.ErrNoKey {
					lockVersion = 0
				}
				break
			}
			time.Sleep(10 * time.Millisecond)
		}

		// 锁空闲则尝试 put
		putErr := lk.ck.Put(lk.key, lk.id, lk.version)
		switch putErr {
		case rpc.ErrNoKey:
			// 理论上不会出现
			fmt.Printf("release lock error : errNoKey\n")
			break
		case rpc.ErrVersion:
			// 锁被占用，重新走流程
			break
		case rpc.ErrMaybe:
			clientID, curVer, _ := lk.ck.Get(lk.key)
			if curVer == lk.version+1 && clientID == lk.id {
				// put 成功过，获取锁成功
				return
			}
			// 锁被占用，重新走流程
			break
		default:
			// put 成功，获取锁成功
			return
		}
	}

}

// 直到成功释放锁函数才返回
func (lk *Lock) Release() {
	// Your code here
	if !lk.locked {
		return
	}
	lk.locked = false

	for {
		putErr := lk.ck.Put(lk.key, "", lk.version+1)
		//fmt.Printf("%s", putErr)
		switch putErr {
		case rpc.ErrVersion:
			// 理论上不会出现
			fmt.Printf("release lock error : errVersion\n")
			break
		case rpc.ErrNoKey:
			// 理论上不会出现
			fmt.Printf("release lock error : errNoKey\n")
			break
		case rpc.ErrMaybe:
			_, lockVersion, _ := lk.ck.Get(lk.key)
			if lockVersion >= lk.version+2 {
				// put 成功过，释放
				return
			}
			// 否则重新 put
			time.Sleep(10 * time.Millisecond)
			break
		default:
			// put 成功，释放
			return
		}
	}
}
