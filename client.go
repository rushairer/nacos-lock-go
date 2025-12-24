package nacoslockgo

import (
	"context"
)

// LockClient 是底层远程客户端接口（可用 Local 实现或 gRPC 实现）
type LockClient interface {
	RemoteTryLock(ctx context.Context, inst *LockInstance) (bool, error)
	RemoteReleaseLock(ctx context.Context, inst *LockInstance) (bool, error)
	Shutdown() error
}
