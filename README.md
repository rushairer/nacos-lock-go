# nacos-sdk-go lock 模块（本地版本与扩展说明）

说明
- 本目录提供一个 LockService 接口与 NacosLockService 的实现，NacosLockService 会循环调用底层 LockClient 的 RemoteTryLock 直到成功或 ctx 超时。
- 提供了一个 LocalLockClient 的本地实现（仅作模拟/单机测试用），后续可用真实的 GrpcLockClient 替换以对接 Nacos Server 的 CP/gRPC 接口。

目录结构
- instance.go: LockInstance 结构
- service.go: LockService 接口
- client.go: LockClient 接口
- nacos_lock_service.go: NacosLockService（高层）
- local_client.go: LocalLockClient（本地模拟实现）

如何使用（示例）
```go
import (
    "context"
    "fmt"
    "time"

    nacoslockgo "github.com/rushairer/nacos-lock-go"
)

func example() {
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
```

后续工作：对接真实 Nacos Server（gRPC）
1. 获取服务端的 proto 定义（必须包含 WriteRequest/Response/MutexLockRequest/LockInfo/LockKey/LockOperationEnum 等）。
2. 把 proto 放到 repo 的 proto/ 目录并用 protoc 生成 pb go 代码：
   protoc --go_out=paths=source_relative:. --go-grpc_out=paths=source_relative:. proto/*.proto
3. 在实现 GrpcLockClient 时，构造 MutexLockRequest -> 序列化 -> 包装到 WriteRequest (operation = "ACQUIRE"/"RELEASE") -> 调用 CP 的 Write RPC，解析 Response。
4. 替换 NacosLockService 使用的 client（传入 GrpcLockClient 即可）。
