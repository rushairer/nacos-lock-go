package nacoslockgo

import (
	"context"
	"sync"
	"time"
)

// LocalLockClient 是一个进程内/本地模拟的 LockClient 实现，便于本地测试/验证 API。
// 注意：该实现不分布式，仅用于开发与单机测试或作为 gRPC 实现的本地替代。
type LocalLockClient struct {
	locks         sync.Map // map[string]*localLock，key 为 compositeKey = lockType + ":" + key
	defaultExpire int64    // ms
	maxExpire     int64    // ms
}

type localLock struct {
	mu       sync.Mutex
	owner    string
	endTime  int64 // ms 时间戳（到期时间）
	lockType string
}

// NewLocalLockClient 创建本地客户端
func NewLocalLockClient(defaultExpireMs, maxExpireMs int64) *LocalLockClient {
	return &LocalLockClient{
		defaultExpire: defaultExpireMs,
		maxExpire:     maxExpireMs,
	}
}

// computeEndTime 计算绝对到期时间（ms）
func (c *LocalLockClient) computeEndTime(expireMs int64) int64 {
	now := time.Now().UnixMilli()
	if expireMs < 0 {
		return now + c.defaultExpire
	}
	if expireMs > c.maxExpire {
		expireMs = c.maxExpire
	}
	return now + expireMs
}

func compositeKey(lockType, key string) string {
	return lockType + ":" + key
}

func (c *LocalLockClient) getOrCreateLockWithType(lockType, key string) *localLock {
	ck := compositeKey(lockType, key)
	v, ok := c.locks.Load(ck)
	if ok {
		return v.(*localLock)
	}
	ll := &localLock{lockType: lockType}
	actual, _ := c.locks.LoadOrStore(ck, ll)
	return actual.(*localLock)
}

// RemoteTryLock 直接尝试加锁（模拟服务端的 ACQUIRE 操作的语义）
// 行为区分：
// - 如果 lockType == "CLIENT_LOCK_TYPE"，则必须提供 nacosClientId（owner），并按 owner 重入规则处理。
// - 否则按互斥（mutex）逻辑处理：空 owner 也能加锁；释放也可在无 owner 时进行。
func (c *LocalLockClient) RemoteTryLock(ctx context.Context, inst *LockInstance) (bool, error) {
	if inst == nil {
		return false, nil
	}
	lockType := inst.LockType
	key := inst.Key
	endTime := c.computeEndTime(inst.ExpireMs)
	owner := ""
	if inst.Params != nil {
		owner = inst.Params["nacosClientId"]
	}

	ll := c.getOrCreateLockWithType(lockType, key)
	ll.mu.Lock()
	defer ll.mu.Unlock()

	now := time.Now().UnixMilli()
	// 如果空闲或超时，则可获取（适用于 mutex 或 client）
	if ll.owner == "" || now >= ll.endTime {
		// 如果是 client 类型但没有 owner，则不允许获取
		if lockType == "CLIENT_LOCK_TYPE" && owner == "" {
			return false, nil
		}
		ll.owner = owner
		ll.endTime = endTime
		return true, nil
	}
	// 如果已经是同一 owner（重入），允许续期（主要用于 client 类型）
	if owner != "" && ll.owner == owner {
		ll.endTime = endTime
		return true, nil
	}
	// 否则获取失败
	return false, nil
}

// RemoteReleaseLock 直接释放锁（模拟 RELEASE）
// 对 client 类型，需要 owner 匹配才释放；对非 client 类型，允许无 owner 情况下释放（模拟 MutexAtomicLock）
func (c *LocalLockClient) RemoteReleaseLock(ctx context.Context, inst *LockInstance) (bool, error) {
	if inst == nil {
		return false, nil
	}
	lockType := inst.LockType
	key := inst.Key
	owner := ""
	if inst.Params != nil {
		owner = inst.Params["nacosClientId"]
	}
	ck := compositeKey(lockType, key)
	v, ok := c.locks.Load(ck)
	if !ok {
		// 没有锁，返回 false
		return false, nil
	}
	ll := v.(*localLock)
	ll.mu.Lock()
	defer ll.mu.Unlock()

	// client 类型必须 owner 匹配才释放
	if lockType == "CLIENT_LOCK_TYPE" {
		if ll.owner == "" {
			return false, nil
		}
		if owner != "" && ll.owner == owner {
			ll.owner = ""
			ll.endTime = 0
			return true, nil
		}
		return false, nil
	}

	// 非 client 类型（mutex）：允许释放（无 owner 时也可）
	ll.owner = ""
	ll.endTime = 0
	return true, nil
}

func (c *LocalLockClient) Shutdown() error {
	// nothing to do for local client
	return nil
}
