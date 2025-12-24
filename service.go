package nacoslockgo

import (
	"context"
)

// LockService 对外接口
type LockService interface {
	// Lock: 阻塞式（或带重试）加锁（通过 ctx 控制超时/取消）
	Lock(ctx context.Context, inst *LockInstance) (bool, error)
	UnLock(ctx context.Context, inst *LockInstance) (bool, error)
	// RemoteTryLock / RemoteReleaseLock：直接调用远程 RPC（不重试）
	RemoteTryLock(ctx context.Context, inst *LockInstance) (bool, error)
	RemoteReleaseLock(ctx context.Context, inst *LockInstance) (bool, error)
	Shutdown() error
}
