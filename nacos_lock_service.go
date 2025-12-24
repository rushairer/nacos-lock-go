package nacoslockgo

import (
	"context"
	"errors"
	"log"
	"time"
)

// NacosLockService 是对外的高层服务，内部用 LockClient 与远端交互。
// 它实现 LockService 接口，Lock 方法会循环尝试 RemoteTryLock 直至成功或 ctx 结束。
type NacosLockService struct {
	client         LockClient
	defaultBackoff time.Duration
}

// NewNacosLockService 创建服务，传入底层 LockClient（Local 或 Grpc）
func NewNacosLockService(client LockClient) *NacosLockService {
	return &NacosLockService{
		client:         client,
		defaultBackoff: 100 * time.Millisecond,
	}
}

func (s *NacosLockService) Lock(ctx context.Context, inst *LockInstance) (bool, error) {
	// 尝试循环直到获得锁或 context 结束；每次失败 sleep 一段 backoff。
	if inst == nil {
		return false, errors.New("lock instance is nil")
	}
	for {
		select {
		case <-ctx.Done():
			return false, ctx.Err()
		default:
			ok, err := s.client.RemoteTryLock(ctx, inst)
			if err != nil {
				// 如果是 transient 错误，可以继续重试，或者根据需要直接返回
				// 这里我们继续重试，直到 ctx 结束
				log.Println("Failed to acquire lock:", err)
			}
			if ok && err == nil {
				return true, nil
			}
			// backoff
			select {
			case <-ctx.Done():
				return false, ctx.Err()
			case <-time.After(s.defaultBackoff):
				// retry
			}
		}
	}
}

func (s *NacosLockService) UnLock(ctx context.Context, inst *LockInstance) (bool, error) {
	if inst == nil {
		return false, errors.New("lock instance is nil")
	}
	return s.client.RemoteReleaseLock(ctx, inst)
}

func (s *NacosLockService) RemoteTryLock(ctx context.Context, inst *LockInstance) (bool, error) {
	return s.client.RemoteTryLock(ctx, inst)
}

func (s *NacosLockService) RemoteReleaseLock(ctx context.Context, inst *LockInstance) (bool, error) {
	return s.client.RemoteReleaseLock(ctx, inst)
}

func (s *NacosLockService) Shutdown() error {
	return s.client.Shutdown()
}
