package nacoslockgo

import "time"

// LockInstance 表示客户端要加的锁
type LockInstance struct {
	LockType string            // 锁类型（例如 NACOS_LOCK_TYPE）
	Key      string            // 锁键
	Params   map[string]string // 附加参数（例如 nacosClientId）
	ExpireMs int64             // 期望的过期时长（毫秒），-1 表示使用默认
	Created  time.Time
}

// NewLockInstance 创建实例
func NewLockInstance(lockType, key string, expireMs int64, params map[string]string) *LockInstance {
	return &LockInstance{
		LockType: lockType,
		Key:      key,
		Params:   params,
		ExpireMs: expireMs,
		Created:  time.Now(),
	}
}
