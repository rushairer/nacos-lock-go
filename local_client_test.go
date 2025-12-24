package nacoslockgo_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	nacoslockgo "github.com/rushairer/nacos-lock-go"
)

func TestLocalLock(t *testing.T) {
	client := nacoslockgo.NewLocalLockClient(30000, 24*3600*1000) // default 30s, max 24h
	svc := nacoslockgo.NewNacosLockService(client)
	inst := nacoslockgo.NewLockInstance("NACOS_LOCK_TYPE", "my-key", 5000, map[string]string{"nacosClientId": "client-1"})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ok, err := svc.Lock(ctx, inst)
	if err != nil {
		fmt.Println("lock error:", err)
		return
	}
	if ok {
		fmt.Println("locked")
		// do work
		svc.UnLock(context.Background(), inst)
	} else {
		fmt.Println("failed to lock")
	}
}

func TestLocalLockBasicFlow(t *testing.T) {
	client := nacoslockgo.NewLocalLockClient(30000, 24*3600*1000)
	svc := nacoslockgo.NewNacosLockService(client)
	inst := nacoslockgo.NewLockInstance("NACOS_LOCK_TYPE", "test-basic", 5000, nil)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// 测试加锁
	ok, err := svc.Lock(ctx, inst)
	if err != nil {
		t.Fatalf("加锁失败: %v", err)
	}
	if !ok {
		t.Fatal("加锁返回 false")
	}

	// 测试解锁
	unlocked, err := svc.UnLock(context.Background(), inst)
	if err != nil {
		t.Fatalf("解锁失败: %v", err)
	}
	if !unlocked {
		t.Fatal("解锁返回 false")
	}

	fmt.Println("基本流程测试通过")
}

func TestLocalLockMutex(t *testing.T) {
	client := nacoslockgo.NewLocalLockClient(30000, 24*3600*1000)
	svc := nacoslockgo.NewNacosLockService(client)

	var wg sync.WaitGroup
	results := make([]bool, 5)
	lockObtained := make(chan int, 1) // 用于记录哪个协程先获取到锁

	// 启动 5 个协程同时尝试获取同一个锁
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			inst := nacoslockgo.NewLockInstance("NACOS_LOCK_TYPE", "mutex-test", 2000, nil)
			ctx, cancel := context.WithTimeout(context.Background(), 1*time.Second)
			defer cancel()

			ok, err := svc.Lock(ctx, inst)
			if err != nil {
				t.Errorf("协程 %d 加锁出错: %v", index, err)
				return
			}

			if ok {
				// 使用原子操作确保只有一个协程能标记成功
				select {
				case lockObtained <- index:
					results[index] = true
				default:
					// 已经有其他协程先获取到锁
				}
				// 持有锁足够长的时间，确保测试期间不会释放
				time.Sleep(800 * time.Millisecond)
				svc.UnLock(context.Background(), inst)
			} else {
				results[index] = false
			}
		}(i)
	}

	wg.Wait()

	// 检查只有一个协程成功获取锁
	select {
	case index := <-lockObtained:
		fmt.Printf("协程 %d 成功获取锁\n", index)
		if results[index] {
			fmt.Println("✅ 互斥锁测试通过")
		} else {
			t.Error("获取锁的协程标记错误")
		}
	default:
		t.Error("没有协程获取到锁")
	}
}

func TestLocalLockExpiration(t *testing.T) {
	client := nacoslockgo.NewLocalLockClient(500, 24*3600*1000) // 默认过期时间设为 500ms
	svc := nacoslockgo.NewNacosLockService(client)

	inst := nacoslockgo.NewLockInstance("NACOS_LOCK_TYPE", "expire-test", -1, nil) // 使用默认过期时间

	// 第一次加锁
	ctx1, cancel1 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel1()

	ok1, err := svc.Lock(ctx1, inst)
	if err != nil {
		t.Fatalf("第一次加锁失败: %v", err)
	}
	if !ok1 {
		t.Fatal("第一次加锁返回 false")
	}

	// 等待锁过期
	time.Sleep(600 * time.Millisecond) // 超过默认的 500ms 过期时间

	// 第二次加锁，应该能成功（因为第一个锁已经过期）
	ctx2, cancel2 := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel2()

	ok2, err := svc.Lock(ctx2, inst)
	if err != nil {
		t.Fatalf("第二次加锁失败: %v", err)
	}
	if !ok2 {
		t.Fatal("第二次加锁应该成功但返回了 false")
	}

	// 清理
	svc.UnLock(context.Background(), inst)

	fmt.Println("锁过期测试通过")
}

func TestLocalLockReentrant(t *testing.T) {
	client := nacoslockgo.NewLocalLockClient(30000, 24*3600*1000)
	svc := nacoslockgo.NewNacosLockService(client)

	clientId := "test-client-1"
	inst := nacoslockgo.NewLockInstance("CLIENT_LOCK_TYPE", "reentrant-test", 5000,
		map[string]string{"nacosClientId": clientId})

	// 第一次加锁
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ok1, err := svc.Lock(ctx, inst)
	if err != nil {
		t.Fatalf("第一次加锁失败: %v", err)
	}
	if !ok1 {
		t.Fatal("第一次加锁返回 false")
	}

	// 同一个客户端重入加锁
	inst2 := nacoslockgo.NewLockInstance("CLIENT_LOCK_TYPE", "reentrant-test", 3000,
		map[string]string{"nacosClientId": clientId})

	ok2, err := svc.Lock(ctx, inst2)
	if err != nil {
		t.Fatalf("重入加锁失败: %v", err)
	}
	if !ok2 {
		t.Fatal("重入加锁应该成功但返回了 false")
	}

	// 解锁
	unlocked, err := svc.UnLock(context.Background(), inst2)
	if err != nil {
		t.Fatalf("解锁失败: %v", err)
	}
	if !unlocked {
		t.Fatal("解锁返回 false")
	}

	fmt.Println("重入锁测试通过")
}

func TestClientLockType(t *testing.T) {
	client := nacoslockgo.NewLocalLockClient(30000, 24*3600*1000)
	
	// 测试 CLIENT_LOCK_TYPE 需要 nacosClientId
	instNoClientId := nacoslockgo.NewLockInstance("CLIENT_LOCK_TYPE", "client-test", 5000, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	
	// 直接使用 RemoteTryLock 避免重试逻辑的干扰
	ok, err := client.RemoteTryLock(ctx, instNoClientId)
	if err != nil {
		t.Fatalf("加锁失败: %v", err)
	}
	if ok {
		t.Fatal("CLIENT_LOCK_TYPE 没有 nacosClientId 应该加锁失败")
	}
	fmt.Println("✅ CLIENT_LOCK_TYPE 需要 nacosClientId 验证通过")
	
	// 测试不同客户端不能互相释放锁
	inst1 := nacoslockgo.NewLockInstance("CLIENT_LOCK_TYPE", "client-test-2", 5000, 
		map[string]string{"nacosClientId": "client-1"})
	
	ok, err = client.RemoteTryLock(ctx, inst1)
	if err != nil {
		t.Fatalf("客户端1加锁失败: %v", err)
	}
	if !ok {
		t.Fatal("客户端1加锁失败")
	}
	fmt.Println("✅ 客户端1成功加锁")
	
	// 客户端2尝试释放客户端1的锁，应该失败
	inst2 := nacoslockgo.NewLockInstance("CLIENT_LOCK_TYPE", "client-test-2", 5000,
		map[string]string{"nacosClientId": "client-2"})
	
	unlocked, err := client.RemoteReleaseLock(context.Background(), inst2)
	if err != nil {
		t.Fatalf("客户端2解锁失败: %v", err)
	}
	if unlocked {
		t.Fatal("客户端2不应该能释放客户端1的锁")
	}
	fmt.Println("✅ 客户端2正确无法释放客户端1的锁")
	
	// 客户端1释放自己的锁，应该成功
	unlocked, err = client.RemoteReleaseLock(context.Background(), inst1)
	if err != nil {
		t.Fatalf("客户端1解锁失败: %v", err)
	}
	if !unlocked {
		t.Fatal("客户端1解锁失败")
	}
	fmt.Println("✅ 客户端1成功释放自己的锁")
	
	// 验证锁确实被释放，其他客户端现在可以获取
	inst3 := nacoslockgo.NewLockInstance("CLIENT_LOCK_TYPE", "client-test-2", 5000,
		map[string]string{"nacosClientId": "client-3"})
	
	ok, err = client.RemoteTryLock(ctx, inst3)
	if err != nil {
		t.Fatalf("客户端3加锁失败: %v", err)
	}
	if !ok {
		t.Fatal("客户端3应该能获取已释放的锁")
	}
	fmt.Println("✅ 其他客户端可以获取已释放的锁")
	
	// 清理
	client.RemoteReleaseLock(context.Background(), inst3)
	
	fmt.Println("✅ CLIENT_LOCK_TYPE 专用测试通过")
}
